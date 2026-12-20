//! Primary-first behavior through controlled backend transports.
use super::{
    blockchain::BlockHeader,
    consensus::ConsensusFinder,
    fastest_tests::{fail, http_request, result, succeed, Fleet},
};
use crate::{
    config::AppConfig,
    errors::Web3ProxyError,
    frontend::rpc_proxy_ws::ProxyMode,
    jsonrpc::{JsonRpcRequestEnum, SingleRequest, ValidatedRequest},
};
use alloy::{
    primitives::{B256, U64},
    rpc::types::Header,
};
use serde_json::{json, Value};
use std::sync::{atomic::Ordering, Arc};
use tokio::time::{timeout, Duration, Instant};

fn modes() -> [ProxyMode; 5] {
    [
        ProxyMode::Best,
        ProxyMode::Fastest(1),
        ProxyMode::Fastest(2),
        ProxyMode::Fastest(0),
        ProxyMode::Versus,
    ]
}

async fn request(fleet: &Fleet, mode: ProxyMode) -> Arc<ValidatedRequest> {
    let mut request = fleet.request(1).await;
    Arc::get_mut(&mut request).unwrap().proxy_mode = mode;
    request
}

async fn drained(fleet: &Fleet) {
    fleet.app.frontend_tasks.close();
    timeout(Duration::from_secs(2), fleet.app.frontend_tasks.wait())
        .await
        .unwrap();
    fleet.idle();
}

#[tokio::test]
async fn healthy_primaries_keep_backups_out_of_every_mode() {
    super::test_support::with_cleanup(async {
        for mode in modes() {
            let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
            let task = fleet.start(request(&fleet, mode).await);
            let primary = fleet.nodes[0].next().await;
            fleet.nodes[1].quiet().await;
            assert!(!task.is_finished());
            succeed(primary, json!("primary"));
            assert_eq!(result(task).await["result"], "primary");
            drained(&fleet).await;
            assert_eq!(fleet.counts(), [1, 0]);
        }
    })
    .await;
}

fn mark_rate_limited(rpc: &super::one::Web3Rpc, until: Instant) {
    *rpc.failover_until.lock().unwrap() = Some(until);
    rpc.hard_limit_until.as_ref().unwrap().send_replace(until);
}

#[tokio::test]
async fn rate_limited_or_offline_primaries_use_backups_until_recovery() {
    super::test_support::with_cleanup(async {
        for mode in modes() {
            for rate_limited in [true, false] {
                let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
                if rate_limited {
                    mark_rate_limited(
                        &fleet.nodes[0].rpc,
                        Instant::now() + Duration::from_secs(30),
                    );
                } else {
                    fleet.nodes[0].rpc.healthy.store(false, Ordering::SeqCst);
                }
                let task = fleet.start(request(&fleet, mode).await);
                succeed(fleet.nodes[1].next().await, json!("backup"));
                assert_eq!(result(task).await["result"], "backup");
                assert_eq!(fleet.counts(), [0, 1]);

                fleet.nodes[0].rpc.healthy.store(true, Ordering::SeqCst);
                mark_rate_limited(&fleet.nodes[0].rpc, Instant::now());
                let task = fleet.start(request(&fleet, mode).await);
                succeed(fleet.nodes[0].next().await, json!("recovered"));
                assert_eq!(result(task).await["result"], "recovered");
                drained(&fleet).await;
                assert_eq!(fleet.counts(), [1, 1]);
            }
        }
    })
    .await;
}

#[tokio::test]
async fn primary_only_consensus_keeps_a_backup_available_for_failover() {
    super::test_support::with_cleanup(async {
        for mode in [
            ProxyMode::Best,
            ProxyMode::Fastest(2),
            ProxyMode::Fastest(0),
        ] {
            let mut fleet = Fleet::with_backups(1, 2, AppConfig::default(), &[1]).await;
            let ranking = fleet
                .app
                .balanced_rpcs
                .watch_ranked_rpcs
                .borrow()
                .clone()
                .unwrap();
            assert!(!ranking.backups_needed);
            assert_eq!(ranking.num_synced, 1);
            let task = fleet.start(request(&fleet, mode).await);
            fail(fleet.nodes[0].next().await, -32005, "rate limit exceeded");
            succeed(fleet.nodes[1].next().await, json!("fallback"));
            assert_eq!(result(task).await["result"], "fallback");
            drained(&fleet).await;
            assert_eq!(fleet.counts(), [1, 1]);
        }
    })
    .await;
}

#[tokio::test]
async fn fastest_waits_for_all_active_primaries_before_backup_failover() {
    super::test_support::with_cleanup(async {
        for count in [2, 0] {
            let mut fleet = Fleet::with_backups(3, 3, AppConfig::default(), &[2]).await;
            let task = fleet.start(request(&fleet, ProxyMode::Fastest(count)).await);
            let first = fleet.nodes[0].next().await;
            let second = fleet.nodes[1].next().await;
            fail(first, -32005, "rate limit exceeded");
            fleet.nodes[2].quiet().await;
            assert!(!task.is_finished());
            fail(second, -32005, "rate limit exceeded");
            succeed(fleet.nodes[2].next().await, json!("fallback"));
            assert_eq!(result(task).await["result"], "fallback");
            fleet.idle();
            assert_eq!(fleet.counts(), [1, 1, 1]);
        }
    })
    .await;
}

#[tokio::test]
async fn versus_does_not_replace_failed_primaries_with_backups() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::with_backups(3, 3, AppConfig::default(), &[2]).await;
        let task = fleet.start(request(&fleet, ProxyMode::Versus).await);
        fail(fleet.nodes[0].next().await, -32603, "Internal error");
        fail(fleet.nodes[1].next().await, -32603, "Internal error");
        assert!(matches!(
            timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap(),
            Err(Web3ProxyError::ExhaustedBackends(_))
        ));
        drained(&fleet).await;
        assert_eq!(fleet.counts(), [1, 1, 0]);
    })
    .await;
}

fn head(number: u64) -> BlockHeader {
    let mut header: Header = Header {
        hash: B256::with_last_byte(number as u8),
        ..Default::default()
    };
    header.inner.number = number;
    header.inner.parent_hash = B256::with_last_byte(number.saturating_sub(1) as u8);
    header.inner.timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    BlockHeader::new(Arc::new(header))
}

async fn rank(fleet: &Fleet, primary: u64, backup: u64, lag: u64) {
    let pool = &fleet.app.balanced_rpcs;
    for number in primary.saturating_sub(lag)..=backup {
        let head = head(number);
        pool.blocks_by_hash.insert(*head.hash(), head).await;
    }
    rank_heads(fleet, [head(primary), head(backup)], lag).await;
}

async fn rank_heads(fleet: &Fleet, heads: [BlockHeader; 2], lag: u64) {
    let pool = &fleet.app.balanced_rpcs;
    let mut finder = ConsensusFinder::new(None, U64::from(lag));
    for (index, head) in heads.into_iter().enumerate() {
        fleet.nodes[index]
            .rpc
            .head_block_sender
            .as_ref()
            .unwrap()
            .send_replace(Some(head.clone()));
        finder
            .update_rpc(
                Some(head),
                fleet.nodes[index].rpc.clone(),
                Instant::now(),
                pool,
            )
            .await
            .unwrap();
    }
    let ranking = finder.rank_rpcs(pool).await.unwrap().unwrap();
    pool.watch_head_block
        .as_ref()
        .unwrap()
        .send_replace(ranking.head_block.clone());
    pool.watch_ranked_rpcs.send_replace(Some(Arc::new(ranking)));
}

fn fork_head(number: u64) -> BlockHeader {
    let mut header = head(number).0.as_ref().clone();
    header.hash = B256::repeat_byte(0xff);
    BlockHeader::new(Arc::new(header))
}

async fn latest_code_request(fleet: &Fleet, mode: ProxyMode) -> Arc<ValidatedRequest> {
    let call = SingleRequest::new(
        9u64.into(),
        "eth_getCode".into(),
        sonic_rs::json!(["0x0000000000000000000000000000000000000000", "latest"]),
    )
    .unwrap();
    ValidatedRequest::new_with_app(
        &fleet.app,
        mode,
        None,
        call.into(),
        fleet.app.balanced_rpcs.head_block(),
        None,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn allowed_lag_keeps_local_heads_and_lagged_archive_capacity() {
    super::test_support::with_cleanup(async {
        for (lag, ahead) in [(5, 1), (5, 5), (5, 6), (2, 2), (2, 3)] {
            for mode in modes() {
                let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
                rank(&fleet, 100, 100 + ahead, lag).await;
                let expected = if ahead > lag { 100 + ahead } else { 100 };
                assert_eq!(
                    fleet.app.balanced_rpcs.head_block_num(),
                    Some(U64::from(expected))
                );
                let task = fleet.start(request(&fleet, mode).await);
                let index = usize::from(ahead > lag);
                succeed(fleet.nodes[index].next().await, json!(expected));
                assert_eq!(result(task).await["result"], expected);
                assert_eq!(fleet.counts(), if ahead > lag { [0, 1] } else { [1, 0] });

                let call = SingleRequest::new(
                    9u64.into(),
                    "eth_getCode".into(),
                    sonic_rs::json!(["0x0000000000000000000000000000000000000000", "0x5a"]),
                )
                .unwrap();
                let request = ValidatedRequest::new_with_app(
                    &fleet.app,
                    mode,
                    None,
                    call.into(),
                    fleet.app.balanced_rpcs.head_block(),
                    None,
                )
                .await
                .unwrap();
                let task = fleet.start(request);
                succeed(fleet.nodes[0].next().await, json!("0xbeef"));
                let response = result(task).await;
                assert_eq!(response["id"], 9);
                assert_eq!(response["result"], "0xbeef");
                drained(&fleet).await;
                assert_eq!(fleet.counts(), if ahead > lag { [1, 1] } else { [2, 0] });
            }
        }
    })
    .await;
}

#[tokio::test]
async fn missing_primary_history_uses_backup_without_relaxing_data_limits() {
    super::test_support::with_cleanup(async {
        for mode in modes() {
            let mut fleet = Fleet::with_backups(1, 2, AppConfig::default(), &[1]).await;
            rank(&fleet, 100, 100, 5).await;
            fleet.nodes[0]
                .rpc
                .block_data_limit
                .store(5, Ordering::SeqCst);
            let call = SingleRequest::new(
                9u64.into(),
                "eth_getCode".into(),
                sonic_rs::json!(["0x0000000000000000000000000000000000000000", "0x5a"]),
            )
            .unwrap();
            let request = ValidatedRequest::new_with_app(
                &fleet.app,
                mode,
                None,
                call.into(),
                fleet.app.balanced_rpcs.head_block(),
                None,
            )
            .await
            .unwrap();
            let task = fleet.start(request);
            succeed(fleet.nodes[1].next().await, json!("0xbeef"));
            assert_eq!(result(task).await["result"], "0xbeef");
            drained(&fleet).await;
            assert_eq!(fleet.counts(), [0, 1]);
        }
    })
    .await;
}

async fn cached(fleet: &Fleet, number: u64) -> Value {
    let cache = &fleet.app.balanced_rpcs.block_responses;
    timeout(Duration::from_secs(2), async {
        loop {
            if let Some(block) = cache
                .get(&super::blockchain::BlockResponseCacheKey::new(
                    *head(number).hash(),
                    true,
                ))
                .await
            {
                return serde_json::from_str(&sonic_rs::to_string(&block.result()).unwrap())
                    .unwrap();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap()
}

fn full_block(number: u64) -> Value {
    json!({"hash":head(number).hash(), "number":format!("0x{number:x}"), "transactions":[], "uncles":[]})
}

#[tokio::test]
async fn backup_headers_do_not_prefetch_ahead_of_local_consensus() {
    super::test_support::with_cleanup(async {
        for ahead in [1, 5, 6] {
            let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
            rank(&fleet, 100, 100 + ahead, 5).await;
            let coordinator = fleet.app.balanced_rpcs.block_hydration.clone();
            coordinator
                .announce(fleet.nodes[1].rpc.clone(), *head(100 + ahead).hash())
                .await;
            coordinator.announce_backups().await;
            if ahead <= 5 {
                fleet.nodes[1].quiet().await;
                coordinator
                    .announce(fleet.nodes[0].rpc.clone(), *head(100).hash())
                    .await;
                succeed(fleet.nodes[0].next().await, full_block(100));
                assert_eq!(cached(&fleet, 100).await["number"], "0x64");
                assert_eq!(fleet.counts(), [1, 0]);
            } else {
                succeed(fleet.nodes[1].next().await, full_block(106));
                assert_eq!(cached(&fleet, 106).await["number"], "0x6a");
                assert_eq!(fleet.counts(), [0, 1]);
            }
            fleet.idle();
        }
    })
    .await;
}

#[tokio::test]
async fn cache_fetch_uses_backup_only_after_primary_failure() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::with_backups(1, 2, AppConfig::default(), &[1]).await;
        rank(&fleet, 100, 100, 5).await;
        let coordinator = fleet.app.balanced_rpcs.block_hydration.clone();
        coordinator
            .announce(fleet.nodes[1].rpc.clone(), *head(100).hash())
            .await;
        fleet.nodes[1].quiet().await;
        coordinator
            .announce(fleet.nodes[0].rpc.clone(), *head(100).hash())
            .await;
        let primary = fleet.nodes[0].next().await;
        coordinator.announce_backups().await;
        fleet.nodes[1].quiet().await;
        // A valid RPC envelope with the wrong block hash must not fill the cache.
        succeed(primary, full_block(99));
        succeed(fleet.nodes[1].next().await, full_block(100));
        assert_eq!(cached(&fleet, 100).await["number"], "0x64");
        fleet.idle();
        assert_eq!(fleet.counts(), [1, 1]);
    })
    .await;
}

fn batch_task(fleet: &Fleet, count: usize) -> tokio::task::JoinHandle<Value> {
    let app = fleet.app.clone();
    super::test_support::spawn(async move {
        let requests = (0..count).map(|id| SingleRequest::new((id as u64).into(), "eth_call".into(), sonic_rs::json!([{"to":"0x0000000000000000000000000000000000000000", "data":"0x00"}, "latest"])).unwrap()).collect();
        let (_, response, _) = app
            .proxy_web3_rpc(ProxyMode::Best, JsonRpcRequestEnum::Batch(requests), None)
            .await
            .unwrap();
        serde_json::from_str(&response.to_json_string().await.unwrap()).unwrap()
    })
}

fn answer_packet(packet: super::batch_tests::Incoming) {
    let calls = packet.body.as_array().unwrap();
    let response = Value::Array(
        calls
            .iter()
            .map(|call| json!({"jsonrpc":"2.0", "id":call["id"], "result":"0x00"}))
            .collect(),
    );
    packet.respond(response);
}

#[tokio::test]
async fn batches_use_primary_capacity_before_backups() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
        let task = batch_task(&fleet, 2);
        answer_packet(fleet.nodes[0].next().await);
        let response = timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.as_array().unwrap().len(), 2);
        // Backend accounting counts logical calls, not HTTP packets.
        assert_eq!(fleet.counts(), [2, 0]);

        // Four primary slots, each with a 64-item packet, leave two calls
        // queued until a primary permit is released.
        let task = batch_task(&fleet, 258);
        let mut primary = Vec::new();
        for _ in 0..4 {
            let packet = fleet.nodes[0].next().await;
            assert_eq!(packet.body.as_array().unwrap().len(), 64);
            primary.push(packet);
        }
        fleet.nodes[1].quiet().await;
        assert_eq!(fleet.counts(), [258, 0]);
        for packet in primary {
            answer_packet(packet);
        }
        let remainder = fleet.nodes[0].next().await;
        assert_eq!(remainder.body.as_array().unwrap().len(), 2);
        answer_packet(remainder);
        let response = timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        for (id, response) in response.as_array().unwrap().iter().enumerate() {
            assert_eq!(
                response,
                &json!({"jsonrpc":"2.0", "id":id, "result":"0x00"})
            );
        }
        fleet.idle();
    })
    .await;
}

#[tokio::test]
async fn full_primaries_wait_even_with_ready_backups() {
    super::test_support::with_cleanup(async {
        for mode in modes() {
            let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
            let held: Vec<_> = (0..4)
                .map(|_| fleet.nodes[0].rpc.request_permits.try_acquire().unwrap())
                .collect();
            let task = fleet.start(request(&fleet, mode).await);
            fleet.nodes[1].quiet().await;
            assert!(!task.is_finished());
            drop(held);
            succeed(fleet.nodes[0].next().await, json!("primary"));
            assert_eq!(result(task).await["result"], "primary");
            drained(&fleet).await;
            assert_eq!(fleet.counts(), [1, 0]);
        }
    })
    .await;
}

#[tokio::test]
async fn rate_limited_primary_and_full_primary_do_not_release_backup_admission() {
    super::test_support::with_cleanup(async {
        for mode in [ProxyMode::Best, ProxyMode::Fastest(2)] {
            let mut fleet = Fleet::with_backups(3, 3, AppConfig::default(), &[2]).await;
            mark_rate_limited(
                &fleet.nodes[0].rpc,
                Instant::now() + Duration::from_secs(30),
            );
            let held: Vec<_> = (0..4)
                .map(|_| fleet.nodes[1].rpc.request_permits.try_acquire().unwrap())
                .collect();
            let task = fleet.start(request(&fleet, mode).await);
            fleet.nodes[2].quiet().await;
            assert!(!task.is_finished());
            drop(held);
            succeed(fleet.nodes[1].next().await, json!("primary"));
            assert_eq!(result(task).await["result"], "primary");
            assert_eq!(fleet.counts(), [0, 1, 0]);
            drained(&fleet).await;
        }
    })
    .await;
}

#[tokio::test]
async fn healthy_primary_application_error_does_not_admit_backup() {
    super::test_support::with_cleanup(async {
        for mode in [ProxyMode::Best, ProxyMode::Fastest(2)] {
            let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
            let task = fleet.start(request(&fleet, mode).await);
            fail(fleet.nodes[0].next().await, -32603, "Internal error");
            assert!(timeout(Duration::from_secs(1), task)
                .await
                .unwrap()
                .unwrap()
                .is_err());
            fleet.nodes[1].quiet().await;
            assert_eq!(fleet.counts(), [1, 0]);
            drained(&fleet).await;
        }
    })
    .await;
}

#[tokio::test]
async fn primary_slot_wait_expires_at_original_deadline_without_backups() {
    super::test_support::with_cleanup(async {
        for mode in modes() {
            let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
            let held: Vec<_> = (0..4)
                .map(|_| fleet.nodes[0].rpc.request_permits.try_acquire().unwrap())
                .collect();
            let mut pending = request(&fleet, mode).await;
            Arc::get_mut(&mut pending).unwrap().expire_timeout = Duration::from_millis(120);
            let task = fleet.start(pending);
            fleet.nodes[1].quiet().await;
            let error = timeout(Duration::from_secs(1), task)
                .await
                .unwrap()
                .unwrap()
                .unwrap_err();
            let timed_out = match &error {
                Web3ProxyError::Timeout(_) => true,
                Web3ProxyError::ExhaustedBackends(cause) => {
                    matches!(cause.as_ref(), Web3ProxyError::Timeout(_))
                }
                _ => false,
            };
            assert!(timed_out, "{mode:?} returned {error:?}");
            assert_eq!(fleet.counts(), [0, 0]);
            drop(held);
            drained(&fleet).await;
        }
    })
    .await;
}

#[tokio::test]
async fn backup_failover_keeps_the_original_request_deadline() {
    super::test_support::with_cleanup(async {
        for mode in [ProxyMode::Best, ProxyMode::Fastest(2)] {
            let mut fleet = Fleet::with_backups(1, 2, AppConfig::default(), &[1]).await;
            let mut request = request(&fleet, mode).await;
            Arc::get_mut(&mut request).unwrap().expire_timeout = Duration::from_millis(150);
            let task = fleet.start(request);
            fail(fleet.nodes[0].next().await, -32005, "rate limit exceeded");
            let pending_backup = fleet.nodes[1].next().await;
            assert!(matches!(
                timeout(Duration::from_secs(1), task)
                    .await
                    .unwrap()
                    .unwrap(),
                Err(Web3ProxyError::Timeout(_))
            ));
            drop(pending_backup);
            fleet.idle();
            assert_eq!(fleet.counts(), [1, 1]);
        }
    })
    .await;
}

#[tokio::test]
async fn consensus_refresh_starts_deferred_backup_cache_fetch_on_outage() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
        let pool = fleet.app.balanced_rpcs.clone();
        let mut finder = ConsensusFinder::new(None, U64::from(5));
        finder
            .process_block_from_rpc(
                &pool,
                super::blockchain::HeadObservation {
                    block: Some(head(100)),
                    rpc: fleet.nodes[0].rpc.clone(),
                    observed_at: Instant::now(),
                },
            )
            .await
            .unwrap();
        assert_eq!(pool.head_block_num(), Some(U64::from(100)));
        // The subscription reports its header before consensus processes it.
        pool.block_hydration
            .announce(fleet.nodes[1].rpc.clone(), *head(106).hash())
            .await;
        fleet.nodes[1].quiet().await;
        finder
            .process_block_from_rpc(
                &pool,
                super::blockchain::HeadObservation {
                    block: Some(head(106)),
                    rpc: fleet.nodes[1].rpc.clone(),
                    observed_at: Instant::now(),
                },
            )
            .await
            .unwrap();
        assert_eq!(pool.head_block_num(), Some(U64::from(106)));
        succeed(fleet.nodes[1].next().await, full_block(106));
        assert_eq!(cached(&fleet, 106).await["number"], "0x6a");
        fleet.idle();
        assert_eq!(fleet.counts(), [0, 1]);
    })
    .await;
}

#[tokio::test]
async fn review_divergent_backup_receives_no_head_bound_best_or_batch_calls() {
    super::test_support::with_cleanup(async {
        for batched in [false, true] {
            let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
            rank_heads(&fleet, [head(100), fork_head(100)], 5).await;
            let primary_hash = *head(100).hash();
            assert_eq!(fleet.app.balanced_rpcs.head_block().unwrap().hash(), &primary_hash);
            let held: Vec<_> = (0..4).map(|_| fleet.nodes[0].rpc.request_permits.try_acquire().unwrap()).collect();
            let (port, server) = fleet.frontend().await;
            let body = if batched {
                json!([
                    {"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0x0000000000000000000000000000000000000000","data":"0x00"},"latest"]},
                    {"jsonrpc":"2.0","id":2,"method":"eth_call","params":[{"to":"0x0000000000000000000000000000000000000000","data":"0x00"},"latest"]}
                ])
            } else {
                json!({"jsonrpc":"2.0","id":9,"method":"eth_getCode","params":["0x0000000000000000000000000000000000000000","latest"]})
            };
            let task = http_request(port, "/", body);
            fleet.nodes[1].quiet().await;
            assert!(!task.is_finished());
            drop(held);
            let primary = fleet.nodes[0].next().await;
            if batched {
                answer_packet(primary);
            } else {
                assert_eq!(primary.body["params"][1], "0x64");
                succeed(primary, json!("0xbeef"));
            }
            let response = timeout(Duration::from_secs(2), task).await.unwrap().unwrap();
            if batched {
                assert_eq!(response, json!([
                    {"jsonrpc":"2.0","id":1,"result":"0x00"},
                    {"jsonrpc":"2.0","id":2,"result":"0x00"}
                ]));
            } else {
                assert_eq!(response, json!({"jsonrpc":"2.0","id":9,"result":"0xbeef"}));
            }
            assert_eq!(fleet.counts(), if batched { [2, 0] } else { [1, 0] });
            drained(&fleet).await;
            drop(server);
        }
    }).await;
}

#[tokio::test]
async fn review_divergent_backup_does_not_replace_a_failed_primary() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
        rank_heads(&fleet, [head(100), fork_head(100)], 5).await;
        let task = fleet.start(latest_code_request(&fleet, ProxyMode::Best).await);
        fail(fleet.nodes[0].next().await, -32603, "primary failed");
        fleet.nodes[1].quiet().await;
        assert!(
            matches!(timeout(Duration::from_secs(2), task).await.unwrap().unwrap(),
            Err(Web3ProxyError::JsonRpcErrorData(error)) if error.code == -32603)
        );
        assert_eq!(fleet.counts(), [1, 0]);
        fleet.idle();
    })
    .await;
}

#[tokio::test]
async fn review_pinned_latest_keeps_head_agreement_after_rankings_advance() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
        rank_heads(&fleet, [head(100), fork_head(100)], 5).await;
        let request = latest_code_request(&fleet, ProxyMode::Best).await;
        rank_heads(&fleet, [head(101), fork_head(100)], 5).await;
        let held: Vec<_> = (0..4)
            .map(|_| fleet.nodes[0].rpc.request_permits.try_acquire().unwrap())
            .collect();
        let task = fleet.start(request);
        fleet.nodes[1].quiet().await;
        assert!(!task.is_finished());
        drop(held);
        let primary = fleet.nodes[0].next().await;
        assert_eq!(primary.body["params"][1], "0x64");
        succeed(primary, json!("0xbeef"));
        assert_eq!(
            result(task).await,
            json!({"jsonrpc":"2.0","id":9,"result":"0xbeef"})
        );
        assert_eq!(fleet.counts(), [1, 0]);
        fleet.idle();
    })
    .await;
}

#[tokio::test]
async fn review_descendant_backup_remains_eligible_for_head_bound_fallback() {
    super::test_support::with_cleanup(async {
        for mode in modes() {
            let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
            rank(&fleet, 100, 101, 5).await;
            mark_rate_limited(
                &fleet.nodes[0].rpc,
                Instant::now() + Duration::from_secs(30),
            );
            let task = fleet.start(latest_code_request(&fleet, mode).await);
            let backup = fleet.nodes[1].next().await;
            assert_eq!(backup.body["params"][1], "0x64");
            succeed(backup, json!("0xbeef"));
            assert_eq!(
                result(task).await,
                json!({"jsonrpc":"2.0","id":9,"result":"0xbeef"})
            );
            assert_eq!(fleet.counts(), [0, 1]);
            drained(&fleet).await;
        }
    })
    .await;
}

#[tokio::test]
async fn review_best_rescans_busy_primaries_after_backup_failure() {
    super::test_support::with_cleanup(async {
        for queued_backup in [false, true] {
            for release_before_failure in [true, false] {
                let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
                let held: Vec<_> = (0..4)
                    .map(|_| fleet.nodes[0].rpc.request_permits.try_acquire().unwrap())
                    .collect();
                fleet.nodes[0].rpc.healthy.store(false, Ordering::SeqCst);
                let backup_held = if queued_backup {
                    (0..4)
                        .map(|_| fleet.nodes[1].rpc.request_permits.try_acquire().unwrap())
                        .collect::<Vec<_>>()
                } else {
                    Vec::new()
                };
                let task = fleet.start(request(&fleet, ProxyMode::Best).await);
                if queued_backup {
                    fleet.nodes[1].quiet().await;
                    assert!(!task.is_finished());
                }
                drop(backup_held);
                let backup = fleet.nodes[1].next().await;
                fleet.nodes[0].rpc.healthy.store(true, Ordering::SeqCst);
                let held = if release_before_failure {
                    drop(held);
                    None
                } else {
                    Some(held)
                };
                fail(backup, -32603, "backup failed");
                if !release_before_failure {
                    fleet.nodes[0].quiet().await;
                    assert!(!task.is_finished(), "Best must wait for primary capacity");
                }
                drop(held);
                let primary = fleet.nodes[0].next().await;
                succeed(primary, json!("primary recovered"));
                assert_eq!(
                    result(task).await,
                    json!({"jsonrpc":"2.0", "id":7, "result":"primary recovered"})
                );
                assert_eq!(fleet.counts(), [1, 1]);
                drained(&fleet).await;
            }
        }
    })
    .await;
}

#[tokio::test]
async fn review_best_exhausts_each_class_once_after_backup_failure() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
        let held: Vec<_> = (0..4)
            .map(|_| fleet.nodes[0].rpc.request_permits.try_acquire().unwrap())
            .collect();
        fleet.nodes[0].rpc.healthy.store(false, Ordering::SeqCst);
        let task = fleet.start(request(&fleet, ProxyMode::Best).await);
        let backup = fleet.nodes[1].next().await;
        fleet.nodes[0].rpc.healthy.store(true, Ordering::SeqCst);
        drop(held);
        fail(backup, -32603, "backup failed");
        fail(fleet.nodes[0].next().await, -32603, "primary failed");
        assert!(
            matches!(timeout(Duration::from_secs(2), task).await.unwrap().unwrap(),
            Err(Web3ProxyError::JsonRpcErrorData(error)) if error.code == -32603)
        );
        assert_eq!(fleet.counts(), [1, 1]);
        fleet.nodes[0].quiet().await;
        fleet.nodes[1].quiet().await;
        fleet.idle();
    })
    .await;
}

#[tokio::test]
async fn review_best_primary_capacity_wait_after_backup_failure_keeps_deadline() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[1]).await;
        let held: Vec<_> = (0..4)
            .map(|_| fleet.nodes[0].rpc.request_permits.try_acquire().unwrap())
            .collect();
        let mut request = request(&fleet, ProxyMode::Best).await;
        Arc::get_mut(&mut request).unwrap().expire_timeout = Duration::from_millis(150);
        fleet.nodes[0].rpc.healthy.store(false, Ordering::SeqCst);
        let task = fleet.start(request);
        let backup = fleet.nodes[1].next().await;
        fleet.nodes[0].rpc.healthy.store(true, Ordering::SeqCst);
        fail(backup, -32603, "backup failed");
        assert!(matches!(
            timeout(Duration::from_secs(1), task)
                .await
                .unwrap()
                .unwrap(),
            Err(Web3ProxyError::Timeout(_))
        ));
        assert_eq!(fleet.counts(), [0, 1]);
        drop(held);
        fleet.idle();
    })
    .await;
}

#[tokio::test]
async fn backup_first_batch_and_singles_wait_for_primary_consensus() {
    super::test_support::with_cleanup(async {
        for (path, batched) in [
            ("/", false),
            ("/", true),
            ("/fastest", false),
            ("/versus", false),
        ] {
            let mut fleet = Fleet::with_backups(
                1,
                2,
                AppConfig {
                    max_head_block_lag: Some(U64::from(1)),
                    ..AppConfig::default()
                },
                &[1],
            )
            .await;
            rank(&fleet, 100, 101, 1).await;
            let (port, server) = fleet.frontend().await;
            let call = |id| {
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "eth_call",
                    "params": [{"to": "0x0000000000000000000000000000000000000000"}, "0x65"]
                })
            };
            let task = http_request(
                port,
                path,
                if batched {
                    json!([call(1), call(2)])
                } else {
                    call(1)
                },
            );
            fleet.nodes[0].quiet().await;
            fleet.nodes[1].quiet().await;
            assert!(
                !task.is_finished(),
                "{path} returned before primary catch-up"
            );
            assert_eq!(fleet.counts(), [0, 0]);

            rank(&fleet, 101, 101, 1).await;
            let primary = fleet.nodes[0].next().await;
            if batched {
                assert!(primary.body.is_array());
                answer_packet(primary);
            } else {
                assert_eq!(primary.body["params"][1], "0x65");
                succeed(primary, json!("0x00"));
            }
            let response = timeout(Duration::from_secs(2), task)
                .await
                .unwrap()
                .unwrap();
            if batched {
                assert_eq!(response[0]["result"], "0x00");
                assert_eq!(response[1]["result"], "0x00");
            } else {
                assert_eq!(response["result"], "0x00");
            }
            drained(&fleet).await;
            assert_eq!(fleet.counts(), if batched { [2, 0] } else { [1, 0] });
            drop(server);
        }
    })
    .await;
}

#[tokio::test]
async fn backup_first_log_range_with_omitted_end_waits_and_pins_the_primary_head() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::with_backups(1, 2, AppConfig::default(), &[1]).await;
        rank(&fleet, 100, 101, 1).await;
        let (port, _server) = fleet.frontend().await;
        let task = http_request(
            port,
            "/",
            json!({"jsonrpc":"2.0","id":11,"method":"eth_getLogs","params":[{"fromBlock":"0x65"}]}),
        );
        fleet.nodes[0].quiet().await;
        fleet.nodes[1].quiet().await;
        assert!(!task.is_finished());
        assert_eq!(fleet.counts(), [0, 0]);

        rank(&fleet, 101, 101, 1).await;
        let primary = fleet.nodes[0].next().await;
        assert_eq!(
            primary.body["params"][0],
            json!({"fromBlock":"0x65","toBlock":"0x65"})
        );
        succeed(primary, json!([]));
        let response = timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response, json!({"jsonrpc":"2.0","id":11,"result":[]}));
        assert_eq!(fleet.counts(), [1, 0]);
        drained(&fleet).await;
    })
    .await;
}

#[tokio::test]
async fn backup_first_wait_keeps_the_original_connection_deadline() {
    super::test_support::with_cleanup(async {
        let fleet = Fleet::with_backups(1, 2, AppConfig::default(), &[1]).await;
        rank(&fleet, 100, 101, 1).await;
        let call = SingleRequest::new(
            1u64.into(),
            "eth_getCode".into(),
            sonic_rs::json!(["0x0000000000000000000000000000000000000000", "0x65"]),
        )
        .unwrap();
        let result = timeout(
            Duration::from_secs(1),
            ValidatedRequest::new_batch_item(
                &fleet.app,
                ProxyMode::Best,
                call,
                fleet.app.balanced_rpcs.head_block(),
                None,
                Instant::now() - Duration::from_secs(11),
            ),
        )
        .await
        .unwrap();

        assert!(matches!(result, Err(Web3ProxyError::Timeout(None))));
        assert_eq!(fleet.counts(), [0, 0]);
    })
    .await;
}

#[tokio::test]
async fn backup_first_wait_ends_when_backup_wins_consensus_after_outage() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::with_backups(1, 2, AppConfig::default(), &[1]).await;
        rank(&fleet, 100, 101, 1).await;
        let (port, server) = fleet.frontend().await;
        let task = http_request(
            port,
            "/",
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "eth_getCode",
                "params": ["0x0000000000000000000000000000000000000000", "0x65"]
            }),
        );
        fleet.nodes[0].quiet().await;
        fleet.nodes[1].quiet().await;
        assert!(!task.is_finished());

        fleet.nodes[0].rpc.healthy.store(false, Ordering::SeqCst);
        rank(&fleet, 100, 101, 1).await;
        let backup = fleet.nodes[1].next().await;
        assert_eq!(backup.body["params"][1], "0x65");
        succeed(backup, json!("0xbeef"));
        let response = timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response["result"], "0xbeef");
        assert_eq!(fleet.counts(), [0, 1]);
        drained(&fleet).await;
        drop(server);
    })
    .await;
}

#[tokio::test]
async fn unrelated_backup_and_out_of_window_blocks_do_not_wait() {
    super::test_support::with_cleanup(async {
        let fleet = Fleet::with_backups(
            1,
            2,
            AppConfig {
                max_head_block_lag: Some(U64::from(1)),
                ..AppConfig::default()
            },
            &[1],
        )
        .await;
        let mut unrelated = fork_head(101).0.as_ref().clone();
        unrelated.inner.parent_hash = B256::repeat_byte(0xfe);
        rank_heads(
            &fleet,
            [head(100), BlockHeader::new(Arc::new(unrelated))],
            1,
        )
        .await;

        let pool = &fleet.app.balanced_rpcs;
        let deadline = Instant::now() + Duration::from_secs(1);
        assert!(pool
            .wait_for_backup_first_head(&head(100), U64::from(101), deadline)
            .await
            .unwrap()
            .is_none());

        rank(&fleet, 100, 101, 1).await;
        assert!(pool
            .wait_for_backup_first_head(&head(100), U64::from(102), deadline)
            .await
            .unwrap()
            .is_none());
    })
    .await;
}
