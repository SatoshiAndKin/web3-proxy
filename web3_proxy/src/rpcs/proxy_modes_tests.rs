//! Mode contracts exercised through controlled transports and the application routes.
use super::{
    batch_tests::send_stalled_body,
    blockchain::BlockHeader,
    fastest_tests::{
        fail, http_request, result, succeed, websocket_client_at, websocket_response,
        websocket_send, without_advancing_time, Fleet,
    },
};
use crate::{
    config::AppConfig,
    errors::Web3ProxyError,
    frontend::rpc_proxy_ws::ProxyMode,
    jsonrpc::{SingleRequest, ValidatedRequest},
};
use alloy::rpc::types::Header;
use serde_json::{json, Value};
use std::sync::{atomic::Ordering, Arc};
use tokio::time::{timeout, Duration, Instant};

async fn request(fleet: &Fleet, mode: ProxyMode) -> Arc<ValidatedRequest> {
    let mut request = fleet.request(1).await;
    Arc::get_mut(&mut request).unwrap().proxy_mode = mode;
    request
}

async fn drained(fleet: &Fleet) {
    fleet.app.frontend_tasks.close();
    timeout(Duration::from_secs(2), fleet.app.frontend_tasks.wait())
        .await
        .expect("comparison must finish");
    fleet.idle();
}

async fn measured(fleet: &Fleet, indices: &[usize]) {
    timeout(Duration::from_secs(2), async {
        for &index in indices {
            while fleet.nodes[index]
                .rpc
                .median_latency
                .as_ref()
                .unwrap()
                .seconds()
                == 0.0
            {
                tokio::task::yield_now().await;
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn best_and_fastest_prefer_eligible_primary_over_backup() {
    super::test_support::with_cleanup(async {
        for mode in [ProxyMode::Best, ProxyMode::Fastest(1)] {
            let mut fleet = Fleet::with_backups(2, 2, AppConfig::default(), &[0]).await;
            fleet.nodes[1].rpc.tier.store(1, Ordering::SeqCst);
            let task = fleet.start(request(&fleet, mode).await);
            succeed(fleet.nodes[1].next().await, json!("primary"));
            assert_eq!(result(task).await["result"], "primary");
            assert_eq!(fleet.counts(), [0, 1]);
            fleet.nodes[1].rpc.healthy.store(false, Ordering::SeqCst);
            let task = fleet.start(request(&fleet, mode).await);
            succeed(fleet.nodes[0].next().await, json!("backup"));
            assert_eq!(result(task).await["result"], "backup");
            assert_eq!(fleet.counts(), [1, 1]);
            fleet.idle();
        }
    })
    .await;
}

#[tokio::test]
async fn best_and_fastest_retry_pruned_state_after_head_advance() {
    super::test_support::with_cleanup(async {
        for mode in [ProxyMode::Best, ProxyMode::Fastest(1)] {
            for method in ["eth_call", "eth_estimateGas"] {
                let mut fleet = Fleet::new(2, 2).await;
                fleet.nodes[0].rpc.block_data_limit.store(32, Ordering::SeqCst);
                let params = json!([
                    {"to":"0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2","data":"0x18160ddd"},
                    "0xb", {}, {}
                ]);
                let payload = json!({"jsonrpc":"2.0","id":"prune-race","method":method,"params":params});
                let call: SingleRequest = sonic_rs::from_str(&payload.to_string()).unwrap();
                let request = ValidatedRequest::new_with_app(
                    &fleet.app, mode, None, call.into(),
                    fleet.app.balanced_rpcs.head_block(), None,
                ).await.unwrap();
                let task = fleet.start(request);
                let selected = fleet.nodes[0].next().await;
                assert_eq!(selected.body["params"], params);
                let mut next: Header = Header::default();
                next.inner.number = 43;
                fleet.nodes[0].rpc.head_block_sender.as_ref().unwrap()
                    .send_replace(Some(BlockHeader::new(Arc::new(next))));
                fail(selected, -32000,
                    "state not available: historical state 0x6e5d11f01800eeb8114a2bf55958935a632bc2b4702f0390004ecee3b1949e47");
                let archive = fleet.nodes[1].next().await;
                assert_eq!(archive.body["params"], params);
                succeed(archive, json!("0x42"));
                assert_eq!(result(task).await, json!({"jsonrpc":"2.0","id":"prune-race","result":"0x42"}));
                assert_eq!(fleet.counts(), [1, 1]);
                drained(&fleet).await;
            }
        }
    }).await;
}

#[tokio::test]
async fn best_and_fastest_retry_unavailable_historical_state_on_another_backend() {
    super::test_support::with_cleanup(async {
        for mode in [ProxyMode::Best, ProxyMode::Fastest(1)] {
            let call_params = json!([
                {"to":"0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2","data":"0x18160ddd"},
                "0x1", {}, {}
            ]);
            let unavailable_state = "historical state d6997db457c1dea1a45c5913d6edb6d92dd81851615ae86c410484b28cd0ef51 is not available";
            for (method, params, message) in [
                ("eth_call", call_params.clone(), unavailable_state),
                ("eth_estimateGas", call_params, unavailable_state),
                (
                    "eth_getProof",
                    json!(["0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2", [], "0x1"]),
                    "State proofs at historical block 1 are not supported",
                ),
            ] {
                let mut fleet = Fleet::new(2, 2).await;
                let payload = json!({"jsonrpc":"2.0","id":"archive-id","method":method,"params":params});
                let call: SingleRequest = sonic_rs::from_str(&payload.to_string()).unwrap();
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
                let pruned = fleet.nodes[0].next().await;
                assert_eq!(pruned.body["params"], params);
                fail(pruned, -32000, message);
                let archive = fleet.nodes[1].next().await;
                assert_eq!(archive.body["params"], params);
                succeed(archive, json!("0x42"));
                assert_eq!(result(task).await, json!({"jsonrpc":"2.0","id":"archive-id","result":"0x42"}));
                assert_eq!(fleet.counts(), [1, 1]);
                drained(&fleet).await;
            }
        }
    })
    .await;
}

#[tokio::test]
async fn proof_routing_uses_proof_depth_instead_of_state_depth() {
    super::test_support::with_cleanup(async {
        use super::one::ProofHistory;
        for mode in [ProxyMode::Best, ProxyMode::Fastest(1), ProxyMode::Versus] {
            let mut fleet = Fleet::new(2, 2).await;
            *fleet.nodes[0].rpc.proof_history.write().unwrap() = ProofHistory::Depth(16);
            *fleet.nodes[1].rpc.proof_history.write().unwrap() = ProofHistory::Depth(u64::MAX);
            let call = SingleRequest::new(
                1u64.into(),
                "eth_getProof".into(),
                sonic_rs::json!(["0x0000000000000000000000000000000000000000", [], "0x1"]),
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
            let proof = fleet.nodes[1].next().await;
            assert_eq!(proof.body["params"][2], "0x1");
            succeed(proof, json!({"accountProof":[]}));
            assert_eq!(result(task).await["result"], json!({"accountProof":[]}));
            drained(&fleet).await;
            assert_eq!(fleet.counts(), [0, 1]);
        }
    })
    .await;
}

#[tokio::test]
async fn all_modes_compare_decoded_ids_and_reject_invalid_envelopes_without_samples() {
    super::test_support::with_cleanup(async {
    for mode in [ProxyMode::Best, ProxyMode::Fastest(1), ProxyMode::Versus] {
        for bad in [
            r#"{"jsonrpc":"2.0","id":"other","result":"wrong"}"#,
            r#"{"jsonrpc":"2.0","result":"missing ID"}"#,
            r#"{"jsonrpc":"1.0","id":"client-id","result":"old version"}"#,
            r#"{"jsonrpc":"2.0","id":"client-id","result":null,"error":{"code":3,"message":"execution reverted"}}"#,
            r#"{"jsonrpc":"2.0","id":"client-id","result":null,"result":1}"#,
        ] {
            let mut fleet = Fleet::new(2, 2).await;
            let call: SingleRequest = sonic_rs::from_str(
                r#"{"jsonrpc":"2.0","id":"client\u002did","method":"eth_gasPrice","params":[]}"#,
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
            let first = fleet.nodes[0].next().await;
            first
                .reply
                .send(axum::http::Response::new(axum::body::Body::from(bad)))
                .unwrap();
            // The backend uses an unescaped representation of the same client ID.
            fleet.nodes[1]
                .next()
                .await
                .respond(json!({"jsonrpc":"2.0","id":"client-id","result":null}));
            assert_eq!(
                result(task).await,
                json!({"jsonrpc":"2.0","id":"client-id","result":null})
            );
            drained(&fleet).await;
            measured(&fleet, &[1]).await;
            assert_eq!(
                fleet.nodes[0]
                    .rpc
                    .median_latency
                    .as_ref()
                    .unwrap()
                    .seconds(),
                0.0
            );
            assert_eq!(fleet.counts(), [1, 1]);
        }
    }
    }).await;
}

#[tokio::test]
async fn best_large_late_errors_and_wrong_ids_fail_over_after_complete_read() {
    super::test_support::with_cleanup(async {
        for late in ["internal", "id", "malformed"] {
            let mut fleet = Fleet::new(2, 2).await;
            let task = fleet.start(request(&fleet, ProxyMode::Best).await);
            let first = fleet.nodes[0].next().await;
            let (prefix, suffix) = match late {
                "internal" => (
                    format!(
                        r#"{{"jsonrpc":"2.0","id":7,"error":{{"message":"{}""#,
                        "x".repeat(140_000)
                    ),
                    r#", "code":-32603}}"#,
                ),
                "id" => (
                    format!(r#"{{"jsonrpc":"2.0","result":"{}""#, "x".repeat(140_000)),
                    r#", "id":8}"#,
                ),
                _ => (
                    format!(
                        r#"{{"jsonrpc":"2.0","id":7,"result":"{}""#,
                        "x".repeat(140_000)
                    ),
                    "broken}",
                ),
            };
            let sender = send_stalled_body(first, prefix).await;
            fleet.nodes[1].quiet().await;
            assert!(!task.is_finished());
            assert_eq!(fleet.nodes[0].rpc.active_requests.load(Ordering::SeqCst), 1);
            assert_eq!(
                fleet.nodes[0]
                    .rpc
                    .median_latency
                    .as_ref()
                    .unwrap()
                    .seconds(),
                0.0
            );
            sender
                .send(Ok(axum::body::Bytes::from(suffix)))
                .await
                .unwrap();
            drop(sender);
            succeed(fleet.nodes[1].next().await, json!("valid"));
            assert_eq!(result(task).await["result"], "valid");
            assert_eq!(
                fleet.nodes[0]
                    .rpc
                    .median_latency
                    .as_ref()
                    .unwrap()
                    .seconds(),
                0.0
            );
            fleet.idle();
        }
    })
    .await;
}

#[tokio::test]
async fn best_large_stalled_body_uses_original_deadline_and_releases_permit() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::new(1, 1).await;
        let mut request = request(&fleet, ProxyMode::Best).await;
        Arc::get_mut(&mut request).unwrap().expire_timeout = Duration::from_secs(1);
        let deadline = request.expire_at();
        let task = fleet.start(request);
        let sender = send_stalled_body(
            fleet.nodes[0].next().await,
            format!(
                r#"{{"jsonrpc":"2.0","id":7,"result":"{}"#,
                "x".repeat(140_000)
            ),
        )
        .await;
        super::batch_tests::advance_to(deadline).await;
        assert!(matches!(
            task.await.unwrap(),
            Err(Web3ProxyError::Timeout(_))
        ));
        drop(sender);
        fleet.idle();
        assert_eq!(
            fleet.nodes[0]
                .rpc
                .median_latency
                .as_ref()
                .unwrap()
                .seconds(),
            0.0
        );
    })
    .await;
}

#[tokio::test]
async fn versus_returns_winner_then_finishes_selected_nodes_and_records_successes() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::new(3, 4).await;
        let request = request(&fleet, ProxyMode::Versus).await;
        let task = fleet.start(request.clone());
        let fast = fleet.nodes[0].next().await;
        let slow = fleet.nodes[1].next().await;
        let revert = fleet.nodes[2].next().await;
        succeed(fast, json!("winner"));
        let answer = result(task).await;
        assert_eq!(answer, json!({"jsonrpc":"2.0","id":7,"result":"winner"}));
        request.set_response(answer.to_string().len() as u64);
        let response_millis = request.response.lock().unwrap().response_millis;
        assert_eq!(fleet.app.frontend_tasks.len(), 1);
        assert_eq!(fleet.counts(), [1, 1, 1, 0]);
        fleet.wait_for_active(&[0, 1, 1, 0]).await;
        assert_eq!(
            fleet.nodes[1]
                .rpc
                .median_latency
                .as_ref()
                .unwrap()
                .seconds(),
            0.0
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
        succeed(slow, json!("later"));
        fail(revert, 3, "execution reverted");
        drained(&fleet).await;
        measured(&fleet, &[0, 1]).await;
        assert_eq!(
            fleet.nodes[2]
                .rpc
                .median_latency
                .as_ref()
                .unwrap()
                .seconds(),
            0.0
        );
        assert_eq!(
            request.response.lock().unwrap().response_millis,
            response_millis
        );
        assert_eq!(
            request.response.lock().unwrap().response_bytes,
            answer.to_string().len() as u64
        );
        assert_eq!(fleet.counts(), [1, 1, 1, 0]);
    })
    .await;
}

#[tokio::test]
async fn versus_retains_queued_work_after_winner_and_client_drop() {
    super::test_support::with_cleanup(async {
        for disconnect in [false, true] {
            let mut fleet = Fleet::new(2, 2).await;
            let slots: Vec<_> = (0..4)
                .map(|_| fleet.nodes[1].rpc.request_permits.try_acquire().unwrap())
                .collect();
            let task = fleet.start(request(&fleet, ProxyMode::Versus).await);
            let fast = fleet.nodes[0].next().await;
            if disconnect {
                task.abort();
                assert!(task.await.unwrap_err().is_cancelled());
                succeed(fast, json!("disconnected"));
            } else {
                succeed(fast, Value::Null);
                assert_eq!(result(task).await["result"], Value::Null);
            }
            assert_eq!(fleet.app.frontend_tasks.len(), 1);
            assert_eq!(fleet.counts(), [1, 0]);
            drop(slots);
            let queued = fleet.nodes[1].next().await;
            assert_eq!(fleet.nodes[1].rpc.active_requests.load(Ordering::SeqCst), 1);
            succeed(queued, json!("queued"));
            drained(&fleet).await;
            measured(&fleet, &[0, 1]).await;
            assert_eq!(fleet.counts(), [1, 1]);
        }
    })
    .await;
}

#[tokio::test]
async fn versus_rechecks_queued_membership_without_adding_new_nodes() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::new(2, 3).await;
        let slots: Vec<_> = (0..4)
            .map(|_| fleet.nodes[1].rpc.request_permits.try_acquire().unwrap())
            .collect();
        let task = fleet.start(request(&fleet, ProxyMode::Versus).await);
        succeed(fleet.nodes[0].next().await, json!("winner"));
        assert_eq!(result(task).await["result"], "winner");
        fleet.sync(1);
        fleet.app.frontend_tasks.close();
        timeout(Duration::from_secs(2), fleet.app.frontend_tasks.wait())
            .await
            .unwrap();
        fleet.sync(3);
        drop(slots);
        for node in &mut fleet.nodes {
            node.quiet().await;
        }
        assert_eq!(fleet.counts(), [1, 0, 0]);
    })
    .await;
}

async fn versus_accepts_failure_from_stale_consensus_node(replace: bool) {
    for earlier_success in [true, false] {
        let mut fleet = Fleet::new(2, 3).await;
        let pool = fleet.app.balanced_rpcs.clone();
        assert!(pool.watch_head_block.is_some());
        let rankings = pool.watch_ranked_rpcs.subscribe();
        let queued = fleet.nodes[1].rpc.clone();
        let mut replacement = if replace {
            Some(super::batch_tests::Harness::named(&queued.name, 4, 64).await)
        } else {
            None
        };
        let slots: Vec<_> = (0..queued.request_permits.max_concurrent_requests())
            .map(|_| queued.request_permits.try_acquire().unwrap())
            .collect();
        let (port, server) = fleet.frontend().await;
        let mut task = http_request(
            port,
            "/versus",
            json!({"jsonrpc":"2.0","id":"stale-consensus-id","method":"eth_gasPrice","params":[]}),
        );
        let first = fleet.nodes[0].next().await;
        fleet.nodes[1].quiet().await;
        let winner = json!({"jsonrpc":"2.0","id":"stale-consensus-id","result":"0x42"});
        let first = if earlier_success {
            first.respond(winner.clone());
            assert_eq!(
                timeout(Duration::from_secs(2), &mut task)
                    .await
                    .unwrap()
                    .unwrap(),
                winner
            );
            None
        } else {
            Some(first)
        };
        assert_eq!(fleet.app.frontend_tasks.len(), 1);
        assert_eq!(fleet.counts(), [1, 0, 0]);

        // Apply the membership and disconnect changes without publishing rankings.
        // The selected node remains eligible in the consensus snapshot.
        if let Some(replacement) = &replacement {
            queued.disconnect_watch.as_ref().unwrap().send_replace(true);
            let old = pool
                .by_name
                .write()
                .unwrap()
                .insert(queued.name.clone(), replacement.rpc.clone())
                .unwrap();
            assert!(Arc::ptr_eq(&old, &queued));
        } else {
            let old = pool.by_name.write().unwrap().remove(&queued.name).unwrap();
            assert!(Arc::ptr_eq(&old, &queued));
            queued.disconnect_watch.as_ref().unwrap().send_replace(true);
        }
        assert!(!rankings.has_changed().unwrap());
        drop(slots);

        // Submission to the original node is allowed. Its controlled failure must
        // finish that attempt without replacing the winner or starting a new set.
        let submitted = fleet.nodes[1].next().await;
        assert_eq!(submitted.body["id"], "stale-consensus-id");
        assert_eq!(submitted.body["method"], "eth_gasPrice");
        assert_eq!(queued.active_requests.load(Ordering::SeqCst), 1);
        let failure = json!({
            "jsonrpc":"2.0",
            "id":"stale-consensus-id",
            "error":{
                "code":-32602,
                "message":"selected node unavailable",
                "data":{"node":queued.name,"replaced":replace}
            }
        });
        submitted.respond(failure.clone());
        if let Some(first) = first {
            // Make the stale node's error the first completed failure. The final
            // failure must return that exact error through App without a retry.
            timeout(Duration::from_secs(2), fleet.wait_for_active(&[1, 0, 0]))
                .await
                .unwrap();
            assert!(!task.is_finished());
            assert_eq!(fleet.app.frontend_tasks.len(), 1);
            fail(first, -32603, "last completed failure");
            assert_eq!(
                timeout(Duration::from_secs(2), task)
                    .await
                    .unwrap()
                    .unwrap(),
                failure
            );
        }
        drained(&fleet).await;
        assert_eq!(fleet.app.frontend_tasks.len(), 0);
        assert_eq!(fleet.counts(), [1, 1, 0]);
        assert_eq!(queued.median_latency.as_ref().unwrap().seconds(), 0.0);
        assert!(!rankings.has_changed().unwrap());
        for node in &mut fleet.nodes {
            node.quiet().await;
        }
        if let Some(replacement) = &mut replacement {
            replacement.quiet().await;
            assert_eq!(replacement.rpc.total_requests.load(Ordering::Relaxed), 0);
            assert_eq!(replacement.rpc.active_requests.load(Ordering::SeqCst), 0);
        }
        drop(server);
    }
}

#[tokio::test]
async fn versus_accepts_removed_consensus_node_failure_with_stale_rankings() {
    super::test_support::with_cleanup(versus_accepts_failure_from_stale_consensus_node(false))
        .await;
}

#[tokio::test]
async fn versus_accepts_replaced_consensus_node_failure_with_stale_rankings() {
    super::test_support::with_cleanup(versus_accepts_failure_from_stale_consensus_node(true)).await;
}

#[tokio::test]
async fn versus_waits_for_cooldown_before_submission_but_never_retries_an_attempt() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::new(2, 2).await;
        let cooldown = Instant::now() + Duration::from_secs(12);
        fleet.nodes[0]
            .rpc
            .hard_limit_until
            .as_ref()
            .unwrap()
            .send_replace(cooldown);
        let task = fleet.start(request(&fleet, ProxyMode::Versus).await);
        let slower = fleet.nodes[1].next().await;
        super::batch_tests::advance_to(cooldown).await;
        fail(fleet.nodes[0].next().await, -32005, "rate limit exceeded");
        fleet.wait_for_active(&[0, 1]).await;
        super::batch_tests::advance_to(cooldown + Duration::from_secs(2)).await;
        fleet.nodes[0].quiet().await;
        succeed(slower, json!("only success"));
        assert_eq!(result(task).await["result"], "only success");
        drained(&fleet).await;
        assert_eq!(fleet.counts(), [1, 1]);
    })
    .await;
}

#[tokio::test]
async fn versus_deadline_and_shutdown_end_running_and_queued_work() {
    super::test_support::with_cleanup(async {
        for shutdown in [false, true] {
            let mut fleet = Fleet::new(3, 3).await;
            let slots: Vec<_> = (0..4)
                .map(|_| fleet.nodes[2].rpc.request_permits.try_acquire().unwrap())
                .collect();
            let request = request(&fleet, ProxyMode::Versus).await;
            let deadline = request.expire_at();
            let task = fleet.start(request);
            succeed(fleet.nodes[0].next().await, json!("winner"));
            let stalled = fleet.nodes[1].next().await;
            assert_eq!(result(task).await["result"], "winner");
            let cutoff = if shutdown {
                fleet.app.frontend_shutdown.send_replace(true);
                fleet.app.frontend_tasks.close();
                // Give the tracked task a chance to observe shutdown before advancing time.
                without_advancing_time(async {
                    for _ in 0..10 {
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                Instant::now() + Duration::from_secs(20)
            } else {
                deadline
            };
            super::batch_tests::advance_to(cutoff - Duration::from_secs(1)).await;
            assert_eq!(fleet.app.frontend_tasks.len(), 1);
            assert_eq!(fleet.nodes[1].rpc.active_requests.load(Ordering::SeqCst), 1);
            super::batch_tests::advance_to(cutoff + Duration::from_millis(1)).await;
            fleet.app.frontend_tasks.close();
            timeout(Duration::from_secs(2), fleet.app.frontend_tasks.wait())
                .await
                .unwrap();
            drop(slots);
            drop(stalled);
            fleet.idle();
            assert_eq!(fleet.counts(), [1, 1, 0]);
            fleet.nodes[2].quiet().await;
        }
    })
    .await;
}

#[tokio::test]
async fn versus_all_failed_preserves_first_completion_and_timeout_overrides_failures() {
    super::test_support::with_cleanup(async {
    for times_out in [false, true] {
        let mut fleet = Fleet::new(2, 2).await;
        let request = request(&fleet, ProxyMode::Versus).await;
        let deadline = request.expire_at();
        let task = fleet.start(request);
        let last = fleet.nodes[0].next().await;
        fail(
            fleet.nodes[1].next().await,
            -32603,
            "first completed failure",
        );
        fleet.wait_for_active(&[1, 0]).await;
        if times_out {
            super::batch_tests::advance_to(deadline).await;
        } else {
            fail(last, -32602, "last completed failure");
        }
        let error = task.await.unwrap().unwrap_err();
        let Web3ProxyError::ExhaustedBackends(error) = error else {
            panic!("{error:?}");
        };
        if times_out {
            assert!(matches!(*error, Web3ProxyError::Timeout(_)));
        } else {
            assert!(
                matches!(*error, Web3ProxyError::JsonRpcErrorData(ref e) if e.code == -32603 && e.message == "first completed failure")
            );
        }
        drained(&fleet).await;
        assert_eq!(fleet.counts(), [1, 1]);
    }
    }).await;
}

#[tokio::test]
async fn versus_app_keeps_null_transactions_and_reverts_without_restarting_comparison() {
    super::test_support::with_cleanup(async {
        for (method, params, reply) in [
            (
                "eth_getTransactionByHash",
                json!([format!("0x{}", "11".repeat(32))]),
                json!({"result":null}),
            ),
            (
                "eth_getTransactionReceipt",
                json!([format!("0x{}", "11".repeat(32))]),
                json!({"result":null}),
            ),
            (
                "eth_estimateGas",
                json!([{"to":"0x0000000000000000000000000000000000000000"}]),
                json!({"error":{"code":3,"message":"execution reverted","data":"0xab"}}),
            ),
        ] {
            let mut fleet = Fleet::new(2, 2).await;
            let (port, server) = fleet.frontend().await;
            let task = http_request(
                port,
                "/versus",
                json!({"jsonrpc":"2.0","id":"client","method":method,"params":params}),
            );
            let first = fleet.nodes[0].next().await;
            let slow = fleet.nodes[1].next().await;
            let mut expected = reply.clone();
            expected["jsonrpc"] = json!("2.0");
            expected["id"] = json!("client");
            first.respond(expected.clone());
            assert_eq!(without_advancing_time(task).await.unwrap(), expected);
            fleet.sync(2);
            succeed(slow, json!("0x5208"));
            drained(&fleet).await;
            assert_eq!(fleet.counts(), [1, 1]);
            drop(server);
        }
    })
    .await;
}

async fn exhausted_versus_app_method(method: &str, params: Value) {
    for rankings in [false, true] {
        let mut fleet = Fleet::new(2, 3).await;
        let (port, server) = fleet.frontend().await;
        let slots: Vec<_> = (0..4)
            .map(|_| fleet.nodes[1].rpc.request_permits.try_acquire().unwrap())
            .collect();
        let task = http_request(
            port,
            "/versus",
            json!({"jsonrpc":"2.0","id":"client-id","method":method,"params":params}),
        );
        let first_error = json!({"code":-32602,"message":"first completed failure","data":{"field":method,"details":[1,null,"exact"]}});
        let expected = json!({"jsonrpc":"2.0","id":"client-id","error":first_error});
        fleet.nodes[0].next().await.respond(expected.clone());
        fleet.wait_for_active(&[0, 0, 0]).await;
        assert!(!task.is_finished(), "selected queued work must continue");
        assert_eq!(fleet.app.frontend_tasks.len(), 1);
        assert_eq!(fleet.counts(), [1, 0, 0]);
        if rankings {
            fleet.sync(3);
        }
        drop(slots);
        let last = fleet.nodes[1].next().await;
        let response = without_advancing_time(async {
            if rankings {
                fleet.sync(3);
            }
            fail(last, -32603, "last completed failure");
            task.await.unwrap()
        })
        .await;
        assert_eq!(response, expected);
        drained(&fleet).await;
        fleet.sync(3);
        for node in &mut fleet.nodes {
            node.quiet().await;
        }
        assert_eq!(fleet.counts(), [1, 1, 0]);
        assert_eq!(fleet.app.frontend_tasks.len(), 0);
        fleet.idle();
        drop(server);
    }
}

#[tokio::test]
async fn exhausted_versus_app_returns_without_retry_on_rankings() {
    super::test_support::with_cleanup(async {
        exhausted_versus_app_method("eth_gasPrice", json!([])).await;
    })
    .await;
}

#[tokio::test]
async fn exhausted_versus_app_gas_estimate_preserves_error_without_retry() {
    super::test_support::with_cleanup(async {
        exhausted_versus_app_method(
            "eth_estimateGas",
            json!([{"to":"0x0000000000000000000000000000000000000000"}]),
        )
        .await;
    })
    .await;
}

#[tokio::test]
async fn exhausted_versus_app_transaction_does_not_retry_archive() {
    super::test_support::with_cleanup(async {
        exhausted_versus_app_method(
            "eth_getTransactionByHash",
            json!([format!("0x{}", "11".repeat(32))]),
        )
        .await;
    })
    .await;
}

#[tokio::test]
async fn exhausted_versus_app_receipt_does_not_retry_archive() {
    super::test_support::with_cleanup(async {
        exhausted_versus_app_method(
            "eth_getTransactionReceipt",
            json!([format!("0x{}", "11".repeat(32))]),
        )
        .await;
    })
    .await;
}

#[tokio::test]
async fn best_and_versus_batches_keep_duplicate_ids_order_and_pinned_blocks() {
    super::test_support::with_cleanup(async {
    for (mode, path) in [(ProxyMode::Best, "/"), (ProxyMode::Versus, "/versus")] {
        let mut fleet = Fleet::new(2, 2).await;
        let (port, server) = fleet.frontend().await;
        // Estimate calls use individual requests in Best as well as Versus.
        let ids = [json!(7), json!(7), json!("escaped-id")];
        let batch: Vec<_> = ids.iter().enumerate().map(|(index, id)| json!({"jsonrpc":"2.0","id":id,"method":"eth_estimateGas","params":[{"to":"0x0000000000000000000000000000000000000000","data":format!("0x{index:02x}")},"latest"]})).collect();
        let task = http_request(port, path, json!(batch));
        let mut slow = Vec::new();
        for _ in &ids {
            slow.push(fleet.nodes[0].next().await);
        }
        if matches!(mode, ProxyMode::Best) {
            for call in slow.drain(..) {
                fail(call, -32603, "Internal error");
            }
        }
        let mut answers = Vec::new();
        for _ in &ids {
            answers.push(fleet.nodes[1].next().await);
        }
        for call in answers.into_iter().rev() {
            assert_eq!(call.body["params"][1], "0x2a");
            let index = usize::from_str_radix(
                call.body["params"][0]["data"]
                    .as_str()
                    .unwrap()
                    .trim_start_matches("0x"),
                16,
            )
            .unwrap();
            succeed(call, json!(format!("0x{:x}", 21000 + index)));
        }
        let expected: Vec<_> = ids
            .iter()
            .enumerate()
            .map(|(i, id)| json!({"jsonrpc":"2.0","id":id,"result":format!("0x{:x}", 21000+i)}))
            .collect();
        assert_eq!(without_advancing_time(task).await.unwrap(), json!(expected));
        for call in slow {
            succeed(call, json!("0xffff"));
        }
        drained(&fleet).await;
        assert_eq!(fleet.counts(), [3, 3]);
        drop(server);
    }
    }).await;
}

#[tokio::test]
async fn versus_websocket_disconnect_keeps_comparison_and_local_responses_use_no_backend() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::new(2, 2).await;
        let (port, server) = fleet.frontend().await;
        let mut client = websocket_client_at(port, "/versus").await;
        websocket_send(
            &mut client,
            br#"{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}"#,
        )
        .await;
        assert_eq!(
            websocket_response(&mut client).await,
            json!({"jsonrpc":"2.0","id":1,"result":"0x1"})
        );
        assert_eq!(fleet.counts(), [0, 0]);
        websocket_send(
            &mut client,
            br#"{"jsonrpc":"2.0","id":"ws\u002did","method":"eth_gasPrice","params":[]}"#,
        )
        .await;
        let fast = fleet.nodes[0].next().await;
        let slow = fleet.nodes[1].next().await;
        fail(fast, 3, "execution reverted");
        assert_eq!(
            websocket_response(&mut client).await,
            json!({"jsonrpc":"2.0","id":"ws-id","error":{"code":3,"message":"execution reverted"}})
        );
        drop(client);
        succeed(slow, json!("0x12"));
        drained(&fleet).await;
        measured(&fleet, &[1]).await;
        assert_eq!(fleet.counts(), [1, 1]);
        drop(server);
    })
    .await;
}

#[tokio::test]
async fn versus_websocket_backend_accepts_jsonrpc_2_response_and_preserves_client_id() {
    super::test_support::with_cleanup(async {
        let fleet = Fleet::new(1, 1).await;
        let mut ws = super::batch_tests::WebSocketHarness::new(1).await;
        fleet
            .app
            .balanced_rpcs
            .watch_ranked_rpcs
            .send_replace(Some(Arc::new(super::consensus::RankedRpcs::from_rpcs(
                vec![ws.rpc.clone()],
                fleet.app.balanced_rpcs.head_block(),
                false,
            ))));
        let call: SingleRequest = sonic_rs::from_str(
            r#"{"jsonrpc":"2.0","id":"client\u002did","method":"eth_call","params":[{},"latest"]}"#,
        )
        .unwrap();
        let request = ValidatedRequest::new_with_app(
            &fleet.app,
            ProxyMode::Versus,
            None,
            call.into(),
            fleet.app.balanced_rpcs.head_block(),
            None,
        )
        .await
        .unwrap();
        let task = fleet.start(request);
        let incoming = ws.next().await;
        let id = incoming.body["id"].clone();
        incoming.respond(json!({"jsonrpc":"2.0", "id":id, "result":"0x42"}));
        assert_eq!(
            result(task).await,
            json!({"jsonrpc":"2.0","id":"client-id","result":"0x42"})
        );
        drained(&fleet).await;
        ws.quiet().await;
        assert_eq!(ws.rpc.total_requests.load(Ordering::Relaxed), 1);
        assert_eq!(ws.rpc.active_requests.load(Ordering::SeqCst), 0);
    })
    .await;
}

#[tokio::test]
async fn versus_waits_past_connection_window_for_first_cooled_node() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::new(1, 1).await;
        let request = request(&fleet, ProxyMode::Versus).await;
        let cooldown = request.connect_timeout_at() + Duration::from_secs(1);
        fleet.nodes[0]
            .rpc
            .hard_limit_until
            .as_ref()
            .unwrap()
            .send_replace(cooldown);
        let task = fleet.start(request);
        // Start the comparison while every selected node is cooling down.
        without_advancing_time(async {
            while fleet.app.frontend_tasks.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        super::batch_tests::advance_to(cooldown).await;
        succeed(fleet.nodes[0].next().await, json!("cooled"));
        assert_eq!(result(task).await["result"], "cooled");
        drained(&fleet).await;
        assert_eq!(fleet.counts(), [1]);
    })
    .await;
}

#[tokio::test]
async fn versus_rechecks_queued_health_and_history_before_submission() {
    super::test_support::with_cleanup(async {
        for change in ["health", "history"] {
            let mut fleet = Fleet::new(2, 2).await;
            let slots: Vec<_> = (0..4)
                .map(|_| fleet.nodes[1].rpc.request_permits.try_acquire().unwrap())
                .collect();
            let call: SingleRequest = sonic_rs::from_str(
                r#"{"jsonrpc":"2.0","id":7,"method":"eth_call","params":[{},"0x1"]}"#,
            )
            .unwrap();
            let request = ValidatedRequest::new_with_app(
                &fleet.app,
                ProxyMode::Versus,
                None,
                call.into(),
                fleet.app.balanced_rpcs.head_block(),
                None,
            )
            .await
            .unwrap();
            let task = fleet.start(request);
            succeed(fleet.nodes[0].next().await, json!("winner"));
            assert_eq!(result(task).await["result"], "winner");
            if change == "health" {
                fleet.nodes[1].rpc.healthy.store(false, Ordering::SeqCst);
            } else {
                fleet.nodes[1]
                    .rpc
                    .block_data_limit
                    .store(1, Ordering::SeqCst);
            }
            drop(slots);
            drained(&fleet).await;
            assert_eq!(fleet.counts(), [1, 0]);
            fleet.nodes[1].quiet().await;
        }
    })
    .await;
}

#[tokio::test]
async fn versus_cache_hit_adds_no_backend_samples_or_comparison_tasks() {
    super::test_support::with_cleanup(async {
        use super::blockchain::{BlockResponseCacheKey, CachedBlockResponse};
        use alloy::primitives::B256;
        let mut fleet = Fleet::new(2, 2).await;
        let hash = B256::with_last_byte(42);
        let block = json!({"hash":hash, "number":"0x2a", "transactions":[], "uncles":[]});
        let raw =
            Arc::new(sonic_rs::from_str::<sonic_rs::OwnedLazyValue>(&block.to_string()).unwrap());
        let (full, _) = CachedBlockResponse::from_full(raw, hash).unwrap();
        fleet
            .app
            .balanced_rpcs
            .block_responses
            .insert(BlockResponseCacheKey::new(hash, true), full)
            .await;
        let (port, server) = fleet.frontend().await;
        let reply = http_request(
        port,
        "/versus",
        json!({"jsonrpc":"2.0","id":"cached","method":"eth_getBlockByHash","params":[hash,true]}),
    )
    .await
    .unwrap();
        assert_eq!(reply, json!({"jsonrpc":"2.0","id":"cached","result":block}));
        assert_eq!(fleet.counts(), [0, 0]);
        assert!(fleet.app.frontend_tasks.is_empty());
        for node in &mut fleet.nodes {
            node.quiet().await;
            assert_eq!(node.rpc.median_latency.as_ref().unwrap().seconds(), 0.0);
        }
        drop(server);
    })
    .await;
}

#[tokio::test]
async fn versus_websocket_subscription_stays_local_and_preserves_acknowledgement_order() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::new(2, 2).await;
        let (port, server) = fleet.frontend().await;
        let mut client = websocket_client_at(port, "/versus").await;
        websocket_send(
            &mut client,
            br#"{"jsonrpc":"2.0","id":"sub","method":"eth_subscribe","params":["newHeads"]}"#,
        )
        .await;
        let ack = websocket_response(&mut client).await;
        assert_eq!(ack, json!({"jsonrpc":"2.0","id":"sub","result":"0x1"}));
        let notification = websocket_response(&mut client).await;
        assert_eq!(notification["method"], "eth_subscription");
        assert_eq!(notification["params"]["subscription"], "0x1");
        assert_eq!(notification["params"]["result"]["number"], "0x2a");
        websocket_send(
            &mut client,
            br#"{"jsonrpc":"2.0","id":"unsub","method":"eth_unsubscribe","params":["0x1"]}"#,
        )
        .await;
        assert_eq!(
            websocket_response(&mut client).await,
            json!({"jsonrpc":"2.0","id":"unsub","result":true})
        );
        assert_eq!(fleet.counts(), [0, 0]);
        for node in &mut fleet.nodes {
            node.quiet().await;
        }
        drop(client);
        fleet.app.frontend_shutdown.send_replace(true);
        drained(&fleet).await;
        drop(server);
    })
    .await;
}

fn signed_transaction() -> (alloy::primitives::Bytes, alloy::primitives::B256) {
    use alloy::network::TxSignerSync;
    use alloy::signers::local::PrivateKeySigner;
    use alloy::{
        consensus::{SignableTransaction, TxEip1559},
        eips::eip2718::Encodable2718,
        primitives::{Bytes, TxKind},
    };
    let signer = PrivateKeySigner::random();
    let mut transaction = TxEip1559 {
        chain_id: 1,
        gas_limit: 21_000,
        to: TxKind::Call(signer.address()),
        ..Default::default()
    };
    let signature = signer.sign_transaction_sync(&mut transaction).unwrap();
    let signed = transaction.into_signed(signature);
    let expected_hash = *signed.hash();
    let encoded = Bytes::from(signed.encoded_2718());
    (encoded, expected_hash)
}

#[tokio::test]
async fn known_transaction_replies_keep_hash_id_and_pending_notification_on_all_routes() {
    super::test_support::with_cleanup(async {
    for path in ["/", "/fastest", "/versus"] {
        for private in [true, false] {
            for message in [
                "already known",
                "ALREADY_EXISTS: already known",
                "INTERNAL_ERROR: existing tx with same hash",
                "",
            ] {
                let (encoded, hash) = signed_transaction();
                let mut fleet = Fleet::with_secondary_pool(3, |app| &mut app.protected_rpcs).await;
                if !private {
                    fleet.app.protected_rpcs.by_name.write().unwrap().clear();
                }
                let mut pending = fleet.app.pending_txid_firehose.subscribe();
                let (port, server) = fleet.frontend().await;
                let task = http_request(
                    port,
                    path,
                    json!({"jsonrpc":"2.0","id":"transaction-id","method":"eth_sendRawTransaction","params":[encoded]}),
                );
                let index = usize::from(private);
                let call = fleet.nodes[index].next().await;
                assert_eq!(call.body["params"], json!([encoded]));
                fail(call, -32603, message);
                assert_eq!(
                    without_advancing_time(task).await.unwrap(),
                    json!({"jsonrpc":"2.0","id":"transaction-id","result":hash})
                );
                assert_eq!(pending.try_recv().unwrap(), hash);
                assert_eq!(
                    pending.try_recv(),
                    Err(tokio::sync::broadcast::error::TryRecvError::Empty)
                );
                drained(&fleet).await;
                for node in &mut fleet.nodes {
                    node.quiet().await;
                }
                assert_eq!(fleet.counts(), if private { [0, 1, 0] } else { [1, 0, 0] });
                // The backend returned an RPC error. App conversion does not
                // turn that response into a backend success timing sample.
                assert_eq!(
                    fleet.nodes[index]
                        .rpc
                        .median_latency
                        .as_ref()
                        .unwrap()
                        .seconds(),
                    0.0
                );
                drop(server);
            }
        }
    }
    }).await;
}

#[tokio::test]
async fn unknown_transaction_error_is_preserved_without_pending_notification() {
    super::test_support::with_cleanup(async {
    for path in ["/", "/fastest", "/versus"] {
        let (encoded, _) = signed_transaction();
        let mut fleet = Fleet::with_secondary_pool(3, |app| &mut app.protected_rpcs).await;
        let mut pending = fleet.app.pending_txid_firehose.subscribe();
        let (port, server) = fleet.frontend().await;
        let task = http_request(
            port,
            path,
            json!({"jsonrpc":"2.0","id":"unknown-tx","method":"eth_sendRawTransaction","params":[encoded]}),
        );
        fail(
            fleet.nodes[1].next().await,
            -32000,
            "already known: different transaction",
        );
        assert_eq!(
            task.await.unwrap(),
            json!({"jsonrpc":"2.0","id":"unknown-tx","error":{"code":-32000,"message":"already known: different transaction"}})
        );
        assert_eq!(
            pending.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        );
        assert_eq!(fleet.counts(), [0, 1, 0]);
        fleet.idle();
        drop(server);
    }
    }).await;
}

#[tokio::test]
async fn ordinary_transaction_internal_error_retries_before_publishing_pending_hash() {
    super::test_support::with_cleanup(async {
        for path in ["/", "/fastest", "/versus"] {
            let (encoded, hash) = signed_transaction();
            let mut fleet = Fleet::with_secondary_pool(3, |app| &mut app.protected_rpcs).await;
            let mut pending = fleet.app.pending_txid_firehose.subscribe();
            let (port, server) = fleet.frontend().await;
            let task = http_request(port, path, json!({"jsonrpc":"2.0","id":"retry-tx","method":"eth_sendRawTransaction","params":[encoded]}));
            fail(fleet.nodes[1].next().await, -32603, "unknown transaction error");
            let retry = fleet.nodes[2].next().await;
            assert_eq!(pending.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty));
            succeed(retry, json!(hash));
            assert_eq!(task.await.unwrap(), json!({"jsonrpc":"2.0","id":"retry-tx","result":hash}));
            assert_eq!(pending.try_recv().unwrap(), hash);
            assert_eq!(pending.try_recv(), Err(tokio::sync::broadcast::error::TryRecvError::Empty));
            assert_eq!(fleet.counts(), [0, 1, 1]);
            fleet.idle();
            drop(server);
        }
    }).await;
}

#[tokio::test]
async fn known_transaction_text_on_another_method_remains_retryable() {
    super::test_support::with_cleanup(async {
        for path in ["/", "/fastest", "/versus"] {
            let mut fleet = Fleet::new(2, 2).await;
            let mut pending = fleet.app.pending_txid_firehose.subscribe();
            let (port, server) = fleet.frontend().await;
            let task = http_request(
                port,
                path,
                json!({"jsonrpc":"2.0","id":"gas-id","method":"eth_gasPrice","params":[]}),
            );
            fail(fleet.nodes[0].next().await, -32603, "already known");
            succeed(fleet.nodes[1].next().await, json!("0x42"));
            assert_eq!(
                task.await.unwrap(),
                json!({"jsonrpc":"2.0","id":"gas-id","result":"0x42"})
            );
            drained(&fleet).await;
            assert_eq!(fleet.counts(), [1, 1]);
            assert_eq!(
                pending.try_recv(),
                Err(tokio::sync::broadcast::error::TryRecvError::Empty)
            );
            drop(server);
        }
    })
    .await;
}

#[tokio::test]
async fn versus_bundler_pool_without_rankings_finishes_selected_queued_work() {
    super::test_support::with_cleanup(async {
    let mut fleet = Fleet::with_secondary_pool(4, |app| &mut app.bundler_4337_rpcs).await;
    let pool = fleet.app.bundler_4337_rpcs.clone();
    pool.by_name.write().unwrap().remove(&fleet.nodes[3].rpc.name);
    assert!(pool.watch_ranked_rpcs.borrow().is_none());
    let slots: Vec<_> = (0..4)
        .map(|_| fleet.nodes[2].rpc.request_permits.try_acquire().unwrap())
        .collect();
    let (port, server) = fleet.frontend().await;
    let task = http_request(
        port,
        "/versus",
        json!({"jsonrpc":"2.0","id":"bundler-id","method":"eth_supportedEntryPoints","params":[]}),
    );
    let entries = json!(["0x0000000000000000000000000000000000000001"]);
    succeed(fleet.nodes[1].next().await, entries.clone());
    assert_eq!(
        task.await.unwrap(),
        json!({"jsonrpc":"2.0","id":"bundler-id","result":entries})
    );
    assert_eq!(fleet.app.frontend_tasks.len(), 1);
    pool.by_name
        .write().unwrap()
        .insert(fleet.nodes[3].rpc.name.clone(), fleet.nodes[3].rpc.clone());
    drop(slots);
    succeed(fleet.nodes[2].next().await, entries);
    drained(&fleet).await;
    assert_eq!(fleet.counts(), [0, 1, 1, 0]);
    assert!(pool.watch_ranked_rpcs.borrow().is_none());
    drop(server);
    }).await;
}

#[tokio::test]
async fn versus_bundler_rechecks_identity_and_health_before_admission() {
    super::test_support::with_cleanup(async {
    for change in ["remove", "replace", "unhealthy"] {
        let mut fleet = Fleet::with_secondary_pool(4, |app| &mut app.bundler_4337_rpcs).await;
        let pool = fleet.app.bundler_4337_rpcs.clone();
        pool.by_name.write().unwrap().remove(&fleet.nodes[3].rpc.name);
        let mut replacement =
            super::batch_tests::Harness::named(&fleet.nodes[2].rpc.name, 4, 64).await;
        let slots: Vec<_> = (0..4)
            .map(|_| fleet.nodes[2].rpc.request_permits.try_acquire().unwrap())
            .collect();
        let (port, server) = fleet.frontend().await;
        let task = http_request(
            port,
            "/versus",
            json!({"jsonrpc":"2.0","id":"bundler-id","method":"eth_supportedEntryPoints","params":[]}),
        );
        let first = fleet.nodes[1].next().await;
        fleet.nodes[2].quiet().await;
        let queued = &fleet.nodes[2].rpc;
        match change {
            "remove" => {
                pool.by_name.write().unwrap().remove(&queued.name);
            }
            "replace" => {
                pool.by_name
                    .write().unwrap()
                    .insert(queued.name.clone(), replacement.rpc.clone());
            }
            "unhealthy" => queued.healthy.store(false, Ordering::SeqCst),
            _ => unreachable!(),
        }
        succeed(first, json!([]));
        assert_eq!(
            task.await.unwrap(),
            json!({"jsonrpc":"2.0","id":"bundler-id","result":[]})
        );
        drop(slots);
        drained(&fleet).await;
        assert_eq!(fleet.counts(), [0, 1, 0, 0]);
        replacement.quiet().await;
        assert_eq!(replacement.rpc.total_requests.load(Ordering::Relaxed), 0);
        assert!(pool.watch_ranked_rpcs.borrow().is_none());
        drop(server);
    }
    }).await;
}

#[tokio::test]
async fn exhausted_versus_bundler_pool_returns_terminal_error_without_restart() {
    super::test_support::with_cleanup(async {
    let mut fleet = Fleet::with_secondary_pool(3, |app| &mut app.bundler_4337_rpcs).await;
    let (port, server) = fleet.frontend().await;
    let task = http_request(
        port,
        "/versus",
        json!({"jsonrpc":"2.0","id":"bundler-id","method":"eth_supportedEntryPoints","params":[]}),
    );
    fail(fleet.nodes[1].next().await, -32602, "first bundler failure");
    fleet.wait_for_active(&[0, 0, 1]).await;
    fail(fleet.nodes[2].next().await, -32603, "last bundler failure");
    assert_eq!(
        without_advancing_time(task).await.unwrap(),
        json!({"jsonrpc":"2.0","id":"bundler-id","error":{"code":-32602,"message":"first bundler failure"}})
    );
    drained(&fleet).await;
    assert_eq!(fleet.counts(), [0, 1, 1]);
    assert!(fleet
        .app
        .bundler_4337_rpcs
        .watch_ranked_rpcs
        .borrow()
        .is_none());
    drop(server);
    }).await;
}

#[tokio::test]
async fn versus_transaction_submission_keeps_single_private_backend_selection() {
    super::test_support::with_cleanup(async {
        let (encoded, expected_hash) = signed_transaction();
        let mut fleet = Fleet::new(2, 2).await;
        let (port, server) = fleet.frontend().await;
        let task = http_request(
            port,
            "/versus",
            json!({"jsonrpc":"2.0","id":7,"method":"eth_sendRawTransaction","params":[encoded]}),
        );
        let call = fleet.nodes[0].next().await;
        assert_eq!(call.body["method"], "eth_sendRawTransaction");
        assert_eq!(call.body["params"], json!([encoded]));
        succeed(call, json!(expected_hash));
        assert_eq!(
            task.await.unwrap(),
            json!({"jsonrpc":"2.0","id":7,"result":expected_hash})
        );
        assert_eq!(fleet.counts(), [1, 0]);
        assert!(fleet.app.frontend_tasks.is_empty());
        fleet.nodes[1].quiet().await;
        fleet.idle();
        drop(server);
    })
    .await;
}

#[tokio::test]
async fn versus_websocket_reconnect_resends_within_one_pipeline_invocation() {
    super::test_support::with_cleanup(async {
    let mut fleet = Fleet::new(1, 2).await;
    let mut ws = super::batch_tests::WebSocketHarness::new(1).await;
    let publish = |nodes| {
        fleet
            .app
            .balanced_rpcs
            .watch_ranked_rpcs
            .send_replace(Some(Arc::new(super::consensus::RankedRpcs::from_rpcs(
                nodes,
                fleet.app.balanced_rpcs.head_block(),
                false,
            ))));
    };
    publish(vec![ws.rpc.clone(), fleet.nodes[0].rpc.clone()]);
    let slots: Vec<_> = (0..4)
        .map(|_| fleet.nodes[0].rpc.request_permits.try_acquire().unwrap())
        .collect();
    let call: SingleRequest = sonic_rs::from_str(
        r#"{"jsonrpc":"2.0","id":"client\u002did","method":"eth_call","params":[{"to":"0x0000000000000000000000000000000000000001","data":"0x1234"},"latest"]}"#,
    )
    .unwrap();
    let request = ValidatedRequest::new_with_app(
        &fleet.app,
        ProxyMode::Versus,
        None,
        call.into(),
        fleet.app.balanced_rpcs.head_block(),
        None,
    )
    .await
    .unwrap();
    let task = fleet.start(request.clone());
    let incoming = ws.next().await;
    let original = incoming.body.clone();
    assert_eq!(
        original["params"],
        json!([{"to":"0x0000000000000000000000000000000000000001","data":"0x1234"},"0x2a"])
    );
    publish(vec![
        ws.rpc.clone(),
        fleet.nodes[0].rpc.clone(),
        fleet.nodes[1].rpc.clone(),
    ]);
    // A malformed frame makes Alloy reconnect and resend the pending call.
    incoming
        .reply
        .send(axum::http::Response::new(axum::body::Body::from(
            "malformed JSON",
        )))
        .unwrap();
    let replay = ws.next().await;
    assert_eq!(replay.body, original);
    assert_eq!(ws.rpc.total_requests.load(Ordering::Relaxed), 1);
    assert_eq!(ws.rpc.active_requests.load(Ordering::SeqCst), 1);
    succeed(replay, json!("0x42"));
    assert_eq!(
        result(task).await,
        json!({"jsonrpc":"2.0","id":"client-id","result":"0x42"})
    );
    // The original queued node still runs after the client receives its answer.
    assert_eq!(fleet.counts(), [0, 0]);
    assert_eq!(fleet.app.frontend_tasks.len(), 1);
    drop(slots);
    let queued = fleet.nodes[0].next().await;
    assert_eq!(queued.body["params"], original["params"]);
    assert_eq!(queued.body["id"], "client-id");
    succeed(queued, json!("later"));
    drained(&fleet).await;
    ws.quiet().await;
    for node in &mut fleet.nodes {
        node.quiet().await;
    }
    assert_eq!(fleet.counts(), [1, 0]);
    assert_eq!(
        request
            .backend_rpcs_used()
            .iter()
            .map(|rpc| rpc.name.as_str())
            .collect::<Vec<_>>(),
        ["ws-only", "node-0"]
    );
    assert_eq!(ws.rpc.total_requests.load(Ordering::Relaxed), 1);
    assert_eq!(ws.rpc.active_requests.load(Ordering::SeqCst), 0);
    let permit = ws.rpc.request_permits.try_acquire().unwrap();
    assert!(ws.rpc.request_permits.try_acquire().is_err());
    drop(permit);
    }).await;
}

#[tokio::test]
async fn versus_null_gas_estimate_is_an_accepted_answer() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::new(2, 2).await;
        let (port, server) = fleet.frontend().await;
        let task = http_request(
            port,
            "/versus",
            json!({"jsonrpc":"2.0","id":7,"method":"eth_estimateGas","params":[{}]}),
        );
        let slow = fleet.nodes[0].next().await;
        succeed(fleet.nodes[1].next().await, Value::Null);
        assert_eq!(
            without_advancing_time(task).await.unwrap(),
            json!({"jsonrpc":"2.0","id":7,"result":null})
        );
        succeed(slow, json!("0x5208"));
        drained(&fleet).await;
        assert_eq!(fleet.counts(), [1, 1]);
        drop(server);
    })
    .await;
}

#[tokio::test]
async fn gas_estimate_reverts_return_without_waiting_or_restarting_in_all_modes() {
    super::test_support::with_cleanup(async {
        for path in ["/", "/fastest", "/versus"] {
            let mut fleet = Fleet::configured(2, 2, AppConfig { fastest_rpcs: 1, ..Default::default() }).await;
            let (port, server) = fleet.frontend().await;
            let task = http_request(
                port,
                path,
                json!({"jsonrpc":"2.0","id":"estimate-id","method":"eth_estimateGas","params":[{"to":"0x0000000000000000000000000000000000000000","data":"0x1234"}]}),
            );
            let first = fleet.nodes[0].next().await;
            let slow = if path == "/versus" {
                Some(fleet.nodes[1].next().await)
            } else {
                None
            };
            let expected = json!({"jsonrpc":"2.0","id":"estimate-id","error":{"code":3,"message":"execution reverted","data":"0x08c379a0"}});
            first.respond(expected.clone());
            assert_eq!(without_advancing_time(task).await.unwrap(), expected);
            if let Some(slow) = slow {
                succeed(slow, json!("0x5208"));
            }
            drained(&fleet).await;
            assert_eq!(fleet.counts(), if path == "/versus" { vec![1, 1] } else { vec![1, 0] });
            drop(server);
        }
    })
    .await;
}

#[tokio::test]
#[ignore = "manual release latency measurement through the HTTP frontend"]
async fn measure_gas_estimate_revert_batch_latency() {
    super::test_support::with_cleanup(async {
        let mut fleet = Fleet::new(1, 1).await;
        let (port, server) = fleet.frontend().await;
        let calls: Value = if let Ok(path) = std::env::var("W3P_GAS_REPLAY_FILE") {
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
        } else {
            json!((0..8).map(|id| json!({"jsonrpc":"2.0","id":id,"method":"eth_estimateGas","params":[{"to":"0x0000000000000000000000000000000000000000","data":"0x1234"}]})).collect::<Vec<_>>())
        };
        let calls = calls.as_array().unwrap();
        assert!(!calls.is_empty());
        for call in calls {
            assert_eq!(call["method"], "eth_estimateGas");
        }
        for trial in 0..6 {
            let started = std::time::Instant::now();
            let task = http_request(port, "/", json!(calls));
            for _ in calls {
                let incoming = fleet.nodes[0].next().await;
                assert!(calls.iter().any(|call| call["params"][0] == incoming.body["params"][0]));
                let id = incoming.body["id"].clone();
                incoming.respond(json!({"jsonrpc":"2.0","id":id,"error":{"code":3,"message":"execution reverted"}}));
            }
            let response = task.await.unwrap();
            let elapsed = started.elapsed();
            let responses = response.as_array().unwrap();
            assert_eq!(responses.len(), calls.len());
            for (call, response) in calls.iter().zip(responses) {
                assert_eq!(*response, json!({"jsonrpc":"2.0","id":call["id"],"error":{"code":3,"message":"execution reverted"}}));
            }
            drained(&fleet).await;
            println!("gas-revert-batch trial={trial} calls={} elapsed_ms={:.3}", calls.len(), elapsed.as_secs_f64() * 1000.0);
        }
        assert_eq!(fleet.counts(), [calls.len() * 6]);
        drop(server);
    }).await;
}
