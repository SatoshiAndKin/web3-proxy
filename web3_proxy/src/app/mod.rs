mod batch;
mod ws;

use crate::config::{AppConfig, TopConfig};
use crate::errors::{RequestForError, Web3ProxyError, Web3ProxyErrorContext, Web3ProxyResult};
use crate::frontend::rpc_proxy_ws::ProxyMode;
use crate::globals::APP;
use crate::jsonrpc::{
    self, JsonRpcErrorData, JsonRpcRequestEnum, ResponseData, SingleRequest, SingleResponse,
    ValidatedRequest,
};
use crate::rpcs::blockchain::BlockHeader;
use crate::rpcs::consensus::RankedRpcs;
use crate::rpcs::many::{Web3Rpcs, Web3RpcsSpawnConfig};
use crate::rpcs::one::Web3Rpc;
use crate::rpcs::request::OpenRequestHandle;
use alloy::consensus::{Transaction as _, TxEnvelope};
use alloy::eips::Decodable2718;
use alloy::primitives::{keccak256, Address, Bytes, TxHash, B256, U256, U64};
use axum::http::StatusCode;
use deduped_broadcast::DedupedBroadcaster;
use futures::stream::FuturesUnordered;
use futures::StreamExt;
use hashbrown::HashSet;
use sonic_rs::{json, JsonContainerTrait, JsonValueTrait, OwnedLazyValue};
use std::fmt;
use std::str::FromStr;
use std::sync::atomic::AtomicU16;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, watch, Semaphore};
use tokio::task::{yield_now, JoinHandle};
use tokio::time::{sleep, sleep_until, timeout_at, Instant};
use tokio::{pin, select};
use tracing::{error, info, trace};

// TODO: make this customizable?
// TODO: include GIT_REF in here. i had trouble getting https://docs.rs/vergen/latest/vergen/ to work with a workspace. also .git is in .dockerignore
pub static APP_USER_AGENT: &str = concat!(
    "ski_",
    env!("CARGO_PKG_NAME"),
    "/v",
    env!("CARGO_PKG_VERSION")
);

/// Convenience type
pub type Web3ProxyJoinHandle<T> = JoinHandle<Web3ProxyResult<T>>;

/// The application
// TODO: i'm sure this is more arcs than necessary, but spawning futures makes references hard
pub struct App {
    /// One retained shutdown state for HTTP readiness, listeners, and WebSockets.
    pub frontend_shutdown: watch::Sender<bool>,
    pub frontend_tasks: tokio_util::task::TaskTracker,
    pub block_relay: Arc<crate::block_relay::BlockRelay>,
    /// Send requests to the best server available
    pub balanced_rpcs: Arc<Web3Rpcs>,
    /// Send 4337 Abstraction Bundler requests to one of these servers
    pub bundler_4337_rpcs: Arc<Web3Rpcs>,
    /// application config
    /// TODO: this will need a large refactor to handle reloads while running. maybe use a watch::Receiver and a task_local?
    pub config: AppConfig,
    /// Reloadable Fastest fanout. Each incoming request snapshots this value.
    pub(crate) fastest_rpcs: watch::Sender<usize>,
    pub http_client: Option<reqwest::Client>,
    /// rpc clients that subscribe to newHeads use this channel
    /// don't drop this or the sender will stop working
    /// TODO: broadcast channel instead?
    pub watch_consensus_head_receiver: watch::Receiver<Option<BlockHeader>>,
    /// rpc clients that subscribe to newPendingTransactions use this channel
    pub pending_txid_firehose: Arc<DedupedBroadcaster<TxHash>>,
    pub hostname: Option<String>,
    pub frontend_port: Arc<AtomicU16>,
    /// Send private requests (like eth_sendRawTransaction) to all these servers
    pub protected_rpcs: Arc<Web3Rpcs>,
    /// when the app started
    pub start: Instant,
    /// limit the number of tx subscriptions
    pub tx_subscriptions: Semaphore,
}

/// starting an app creates many tasks
pub struct Web3ProxyAppSpawn {
    /// the app. probably clone this to use in other groups of handles
    pub app: Arc<App>,
    /// handle for some rpcs
    pub balanced_handle: Web3ProxyJoinHandle<()>,
    /// handle for some rpcs
    pub private_handle: Web3ProxyJoinHandle<()>,
    /// handle for some rpcs
    pub bundler_4337_rpcs_handle: Web3ProxyJoinHandle<()>,
    /// these are important and must be allowed to finish
    pub background_handles: FuturesUnordered<Web3ProxyJoinHandle<()>>,
    /// config changes are sent here
    pub new_top_config: Arc<watch::Sender<TopConfig>>,
    /// watch this to know when the app is ready to serve requests
    pub ranked_rpcs: watch::Receiver<Option<Arc<RankedRpcs>>>,
}

fn weighted_batch_lengths(
    request_count: usize,
    capacities: impl IntoIterator<Item = usize>,
) -> Vec<usize> {
    let capacities = capacities
        .into_iter()
        .map(|capacity| capacity.max(1))
        .collect::<Vec<_>>();
    let total_capacity = capacities
        .iter()
        .map(|capacity| *capacity as u128)
        .sum::<u128>();
    let request_count = request_count as u128;
    let mut remainders = Vec::with_capacity(capacities.len());
    let mut lengths = capacities
        .into_iter()
        .enumerate()
        .map(|(index, capacity)| {
            let weighted = request_count * capacity as u128;
            remainders.push((index, weighted % total_capacity));
            usize::try_from(weighted / total_capacity)
                .expect("weighted backend batch length fits usize")
        })
        .collect::<Vec<_>>();
    let assigned = lengths.iter().sum::<usize>();
    remainders.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));
    for (index, _) in remainders
        .into_iter()
        .take(request_count as usize - assigned)
    {
        lengths[index] += 1;
    }
    lengths
}

impl App {
    /// The main entrypoint.
    pub async fn spawn(
        frontend_port: Arc<AtomicU16>,
        mut top_config: TopConfig,
        shutdown_sender: broadcast::Sender<()>,
        frontend_shutdown: watch::Sender<bool>,
        watch_consensus_head_sender: watch::Sender<Option<BlockHeader>>,
    ) -> anyhow::Result<Web3ProxyAppSpawn> {
        let mut config_watcher_shutdown_receiver = shutdown_sender.subscribe();
        let mut background_shutdown_receiver = shutdown_sender.subscribe();

        top_config.clean();

        let (new_top_config_sender, mut new_top_config_receiver) =
            watch::channel(top_config.clone());
        new_top_config_receiver.borrow_and_update();

        // we must wait for these to end on their own (and they need to subscribe to shutdown_sender)
        // TODO: is FuturesUnordered what we need? I want to return when the first one returns
        let important_background_handles: FuturesUnordered<Web3ProxyJoinHandle<()>> =
            FuturesUnordered::new();

        // make a http shared client
        // TODO: can we configure the connection pool? should we?
        // TODO: timeouts from config. defaults are hopefully good
        // TODO: is always disabling compression a good idea?
        let http_client = Some(
            reqwest::ClientBuilder::new()
                .connect_timeout(Duration::from_secs(5))
                .no_brotli()
                .no_deflate()
                .no_gzip()
                .timeout(Duration::from_secs(5 * 60 - 2))
                .user_agent(APP_USER_AGENT)
                .build()?,
        );

        let watch_consensus_head_receiver = watch_consensus_head_sender.subscribe();

        let chain_id = top_config.app.chain_id;

        // TODO: deduped_txid_firehose capacity from config
        let deduped_txid_firehose = DedupedBroadcaster::new(100, 20_000);

        // TODO: remove this. it should only be done by apply_top_config
        let frontend_tasks = tokio_util::task::TaskTracker::new();
        let (balanced_rpcs, balanced_handle, consensus_connections_watcher) = Web3Rpcs::spawn(
            Web3RpcsSpawnConfig::new(
                chain_id,
                top_config.app.max_head_block_lag,
                top_config.app.min_synced_rpcs,
                top_config.app.min_sum_soft_limit,
                top_config.app.block_cache_max_bytes,
            ),
            "balanced rpcs".into(),
            frontend_tasks.clone(),
            frontend_shutdown.subscribe(),
            Some(watch_consensus_head_sender),
            Some(deduped_txid_firehose.clone()),
        )
        .await
        .web3_context("spawning balanced rpcs")?;

        // prepare a Web3Rpcs to hold all our private connections
        // only some chains have this, so this might be empty
        // TODO: set min_sum_soft_limit > 0 if any private rpcs are configured. this way we don't accidently leak to the public mempool if they are all offline
        let (private_rpcs, private_handle, _) = Web3Rpcs::spawn(
            Web3RpcsSpawnConfig::new(
                chain_id,
                // private rpcs don't get subscriptions, so no need for max_head_block_lag
                None,
                0,
                0,
                top_config.app.block_cache_max_bytes,
            ),
            "protected rpcs".into(),
            frontend_tasks.clone(),
            frontend_shutdown.subscribe(),
            // subscribing to new heads here won't work well. if they are fast, they might be ahead of balanced_rpcs
            // they also often have low rate limits
            // however, they are well connected to miners/validators. so maybe using them as a safety check would be good
            // TODO: but maybe we could include privates in the "backup" tier
            None,
            None,
        )
        .await
        .web3_context("spawning private_rpcs")?;

        // prepare a Web3Rpcs to hold all our 4337 Abstraction Bundler connections (if any)
        let (bundler_4337_rpcs, bundler_4337_rpcs_handle, _) = Web3Rpcs::spawn(
            Web3RpcsSpawnConfig::new(
                chain_id,
                // bundler_4337_rpcs don't get subscriptions, so no need for max_head_block_lag
                None,
                0,
                0,
                top_config.app.block_cache_max_bytes,
            ),
            "eip4337 rpcs".into(),
            frontend_tasks.clone(),
            frontend_shutdown.subscribe(),
            None,
            None,
        )
        .await
        .web3_context("spawning bundler_4337_rpcs")?;

        let hostname = hostname::get()
            .ok()
            .and_then(|x| x.to_str().map(|x| x.to_string()));

        let tx_subscriptions = Semaphore::new(1);

        let app = Self {
            frontend_tasks,
            frontend_shutdown,
            block_relay: crate::block_relay::BlockRelay::new(),
            balanced_rpcs,
            bundler_4337_rpcs,
            config: top_config.app.clone(),
            fastest_rpcs: watch::channel(top_config.app.fastest_rpcs).0,
            frontend_port: frontend_port.clone(),
            hostname,
            http_client,
            pending_txid_firehose: deduped_txid_firehose,
            protected_rpcs: private_rpcs,
            start: Instant::now(),
            watch_consensus_head_receiver,
            tx_subscriptions,
        };

        let app = Arc::new(app);

        let relay = app.block_relay.clone();
        let relay_shutdown = shutdown_sender.subscribe();
        important_background_handles.push(tokio::spawn(async move {
            relay.run(chain_id, relay_shutdown).await;
            Ok(())
        }));

        if let Err(app) = APP.set(app.clone()) {
            error!(?app, "global APP can only be set once!");
        };

        // watch for config changes
        // TODO: move this to its own function/struct
        {
            let app = app.clone();
            let config_handle = tokio::spawn(async move {
                loop {
                    let new_top_config = new_top_config_receiver.borrow_and_update().to_owned();

                    // TODO: compare new and old here? the sender should be doing that already but maybe its better here

                    match app.apply_top_config_rpcs(&new_top_config).await {
                        Err(err) => {
                            error!(?err, "unable to apply config! Retrying in 10 seconds (or if the config changes)");

                            select! {
                                _ = config_watcher_shutdown_receiver.recv() => {
                                    break;
                                }
                                _ = sleep(Duration::from_secs(10)) => {}
                                _ = new_top_config_receiver.changed() => {}
                            }
                        }
                        _ => {
                            // configs applied successfully. wait for configs to change or for the app to exit
                            select! {
                                _ = config_watcher_shutdown_receiver.recv() => {
                                    break;
                                }
                                _ = new_top_config_receiver.changed() => {}
                            }
                        }
                    }

                    // TODO: add a min time between config changes
                    // TODO: is this yield actually helpful? i'm not so sure
                    yield_now().await;
                }

                Ok(())
            });

            important_background_handles.push(config_handle);
        }

        if important_background_handles.is_empty() {
            trace!("no important background handles");

            let f = tokio::spawn(async move {
                let _ = background_shutdown_receiver.recv().await;

                Ok(())
            });

            important_background_handles.push(f);
        }

        Ok(Web3ProxyAppSpawn {
            app,
            balanced_handle,
            private_handle,
            bundler_4337_rpcs_handle,
            background_handles: important_background_handles,
            new_top_config: Arc::new(new_top_config_sender),
            ranked_rpcs: consensus_connections_watcher,
        })
    }

    pub async fn apply_top_config(&self, new_top_config: &TopConfig) -> Web3ProxyResult<()> {
        // TODO: update self.config from new_top_config.app (or move it entirely to a global)
        self.apply_top_config_rpcs(new_top_config).await
    }

    async fn apply_top_config_rpcs(&self, new_top_config: &TopConfig) -> Web3ProxyResult<()> {
        info!("applying new config");
        self.fastest_rpcs
            .send_replace(new_top_config.app.fastest_rpcs);

        let relay = self
            .block_relay
            .apply(new_top_config.block_relay.as_ref())
            .await
            .web3_context("updating block relay");

        let balanced = self
            .balanced_rpcs
            .apply_server_configs(self, &new_top_config.balanced_rpcs)
            .await
            .web3_context("updating balanced rpcs");

        let protected = self
            .protected_rpcs
            .apply_server_configs(self, &new_top_config.private_rpcs)
            .await
            .web3_context("updating private_rpcs");

        let bundler_4337 = self
            .bundler_4337_rpcs
            .apply_server_configs(self, &new_top_config.bundler_4337_rpcs)
            .await
            .web3_context("updating bundler_4337_rpcs");

        // TODO: log all the errors if there are multiple
        balanced?;
        protected?;
        bundler_4337?;
        relay?;

        Ok(())
    }

    pub fn head_block_receiver(&self) -> watch::Receiver<Option<BlockHeader>> {
        self.watch_consensus_head_receiver.clone()
    }

    /// send the request or batch of requests to the approriate RPCs
    pub async fn proxy_web3_rpc(
        self: &Arc<Self>,
        proxy_mode: ProxyMode,
        request: JsonRpcRequestEnum,
        request_id: Option<String>,
    ) -> Web3ProxyResult<(StatusCode, jsonrpc::Response, Vec<Arc<Web3Rpc>>)> {
        // trace!(?request, "proxy_web3_rpc");

        let response = match request {
            JsonRpcRequestEnum::Single(request) => {
                let (status_code, response, rpcs) = self
                    .proxy_request(request, proxy_mode, None, request_id)
                    .await;

                (status_code, jsonrpc::Response::Single(response), rpcs)
            }
            JsonRpcRequestEnum::Batch(requests) => {
                let (responses, rpcs) = self
                    .proxy_web3_rpc_requests(proxy_mode, requests, request_id)
                    .await?;

                // TODO: real status code. if an error happens, i don't think we are following the spec here
                (StatusCode::OK, jsonrpc::Response::Batch(responses), rpcs)
            }
        };

        Ok(response)
    }

    /// cut up the request and send to potentually different servers
    /// TODO: make sure this isn't a problem
    async fn proxy_web3_rpc_requests(
        self: &Arc<Self>,
        proxy_mode: ProxyMode,
        requests: Vec<SingleRequest>,
        request_id: Option<String>,
    ) -> Web3ProxyResult<(Vec<jsonrpc::ParsedResponse>, Vec<Arc<Web3Rpc>>)> {
        let num_requests = requests.len();

        if num_requests == 0 {
            return Ok((vec![], vec![]));
        }

        // get the head block now so that any requests that need it all use the same block
        // TODO: this still has an edge condition if there is a reorg in the middle of the request!!!
        let head_block: BlockHeader = self
            .balanced_rpcs
            .head_block()
            .ok_or(Web3ProxyError::NoServersSynced)?;

        let batch_eligible = matches!(proxy_mode, ProxyMode::Best)
            && num_requests > 1
            && requests.iter().all(|request| request.method == "eth_call")
            && self
                .balanced_rpcs
                .by_name
                .read()
                .expect("RPC registry lock poisoned")
                .values()
                .any(|rpc| rpc.supports_batch());
        let started_at = Instant::now();
        // Keep lookup concurrency bounded without blocking later completed lookups
        // behind an earlier slow lookup. Restore order after validation.
        let validated =
            futures::stream::iter(requests.into_iter().enumerate().map(|(index, request)| {
                let head = head_block.clone();
                let request_id = request_id.clone();
                async move {
                    let id = request.id.clone();
                    let result = ValidatedRequest::new_batch_item(
                        self,
                        proxy_mode,
                        request,
                        Some(head),
                        request_id,
                        started_at,
                    )
                    .await;
                    (index, id, result)
                }
            }))
            .buffer_unordered(64);
        if !batch_eligible {
            return self.proxy_validated_batch(validated, num_requests).await;
        }
        let mut validated = validated.collect::<Vec<_>>().await;
        validated.sort_by_key(|(index, _, _)| *index);

        if validated.iter().all(|(_, _, result)| result.is_ok()) {
            let requests = validated
                .iter()
                .map(|(_, _, result)| result.as_ref().unwrap().clone())
                .collect::<Vec<_>>();
            if requests
                .windows(2)
                .all(|pair| pair[0].request_blocks == pair[1].request_blocks)
            {
                return self.proxy_eth_call_batch(requests).await;
            }
        }

        self.proxy_validated_batch(futures::stream::iter(validated), num_requests)
            .await
    }

    async fn proxy_validated_batch<S>(
        self: &Arc<Self>,
        validated: S,
        num_requests: usize,
    ) -> Web3ProxyResult<(Vec<jsonrpc::ParsedResponse>, Vec<Arc<Web3Rpc>>)>
    where
        S: futures::Stream<
            Item = (
                usize,
                OwnedLazyValue,
                Web3ProxyResult<Arc<ValidatedRequest>>,
            ),
        >,
    {
        let mut responses = validated
            .map(|(index, id, result)| async move {
                let (response, rpcs) = match result {
                    Ok(request) => {
                        let (_, response, rpcs) = self
                            .proxy_validated_request(request, OpenRequestHandle::request)
                            .await;
                        (response, rpcs)
                    }
                    Err(error) => (
                        error
                            .as_json_response_parts(id.clone(), None::<RequestForError>)
                            .1,
                        Vec::new(),
                    ),
                };
                let parsed = match response.parsed().await {
                    Ok(response) => response,
                    Err(error) => error
                        .as_json_response_parts(id, None::<RequestForError>)
                        .1
                        .parsed()
                        .await
                        .expect("local error responses are parsed"),
                };
                (index, parsed, rpcs)
            })
            .buffer_unordered(num_requests)
            .collect::<Vec<_>>()
            .await;
        responses.sort_by_key(|(index, _, _)| *index);
        let mut names = HashSet::new();
        let mut used_rpcs = Vec::new();
        let responses = responses
            .into_iter()
            .map(|(_, response, rpcs)| {
                used_rpcs.extend(
                    rpcs.into_iter()
                        .filter(|rpc| names.insert(rpc.name.clone())),
                );
                response
            })
            .collect();
        Ok((responses, used_rpcs))
    }

    /// try to send transactions to the best available rpcs with protected/private mempools
    /// if no protected rpcs are configured (and protected_only is false), then public rpcs are used instead
    /// TODO: should this return a B256 instead of an Arc<OwnedLazyValue>?
    async fn try_send_protected(
        self: &Arc<Self>,
        web3_request: &Arc<ValidatedRequest>,
        protected_only: bool,
    ) -> Web3ProxyResult<ResponseData<Arc<OwnedLazyValue>>> {
        // decode the transaction
        let params = web3_request
            .inner
            .params()
            .as_array()
            .ok_or_else(|| Web3ProxyError::BadRequest("Unable to get array from params".into()))?
            .first()
            .ok_or_else(|| Web3ProxyError::BadRequest("Unable to get item 0 from params".into()))?
            .as_str()
            .ok_or_else(|| {
                Web3ProxyError::BadRequest("Unable to get string from params item 0".into())
            })?;

        let bytes = Bytes::from_str(params)
            .map_err(|_| Web3ProxyError::BadRequest("Unable to parse params as bytes".into()))?;

        if bytes.is_empty() {
            return Err(Web3ProxyError::BadRequest("empty bytes".into()));
        }

        let tx = TxEnvelope::decode_2718_exact(bytes.as_ref()).map_err(|_| {
            Web3ProxyError::BadRequest("failed to parse rlp into transaction".into())
        })?;

        if let Some(chain_id) = tx.chain_id() {
            if self.config.chain_id != chain_id {
                return Err(Web3ProxyError::BadRequest(
                    format!(
                        "unexpected chain_id. {} != {}",
                        chain_id, self.config.chain_id
                    )
                    .into(),
                ));
            }
        }

        // TODO: return now if already confirmed
        // TODO: error if the nonce is way far in the future

        let response = if protected_only {
            if self.protected_rpcs.is_empty() {
                // TODO: different error?
                return Err(Web3ProxyError::NoServersSynced);
            }
            self.protected_rpcs
                .request_with_metadata(web3_request)
                .await
        } else if self.protected_rpcs.is_empty() {
            self.balanced_rpcs.request_with_metadata(web3_request).await
        } else {
            self.protected_rpcs
                .request_with_metadata(web3_request)
                .await
        };

        let mut response: ResponseData<Arc<OwnedLazyValue>> = response?.parsed().await?.into();

        let txid = tx.hash();

        // sometimes we get an error that the transaction is already known by our nodes,
        // that's not really an error. Return the hash like a successful response would.
        if let ResponseData::RpcError { error_data, .. } = &response {
            if error_data.is_known_transaction() {
                response = ResponseData::from(json!(txid));
            }
        }

        // if successful, send the txid to the pending transaction firehose
        if let ResponseData::Result { value, .. } = &response {
            // no idea how we got an array here, but lets force this to just the txid
            // TODO: think about this more
            if value.is_array() {
                let backend_rpcs = web3_request.backend_rpcs_used();

                let backend_rpcs = backend_rpcs
                    .iter()
                    .map(|x| x.name.as_str())
                    .collect::<Vec<_>>();

                error!(
                    ?value,
                    ?txid,
                    ?backend_rpcs,
                    "unexpected array response from sendRawTransaction"
                );
                response = ResponseData::from(json!(txid));
            }

            self.pending_txid_firehose.send(*txid).await;
        }

        Ok(response)
    }

    /// proxy request with up to 3 tries.
    async fn proxy_request(
        self: &Arc<Self>,
        request: SingleRequest,
        proxy_mode: ProxyMode,
        head_block: Option<BlockHeader>,
        request_id: Option<String>,
    ) -> (StatusCode, jsonrpc::SingleResponse, Vec<Arc<Web3Rpc>>) {
        // TODO: this clone is only for an error response. refactor to not need it
        let error_id = request.id.clone();

        // TODO: think more about how to handle retries without hammering our servers with errors
        let mut ranked_rpcs_recv = self.balanced_rpcs.watch_ranked_rpcs.subscribe();

        let ranked_rpcs = ranked_rpcs_recv.borrow_and_update().clone();

        let head_block = if head_block.is_none() {
            ranked_rpcs.and_then(|x| x.head_block.clone())
        } else {
            head_block
        };

        let web3_request = match ValidatedRequest::new_with_app(
            self,
            proxy_mode,
            None,
            request.into(),
            head_block,
            request_id,
        )
        .await
        {
            Ok(x) => x,
            Err(err) => {
                // TODO: pass the original request into as_json_response_parts
                let (a, b) = err.as_json_response_parts(error_id, None::<RequestForError>);

                let rpcs = vec![];

                return (a, b, rpcs);
            }
        };

        self.proxy_validated_request(web3_request, OpenRequestHandle::request)
            .await
    }

    async fn proxy_validated_request<F, Fut>(
        self: &Arc<Self>,
        web3_request: Arc<ValidatedRequest>,
        send: F,
    ) -> (StatusCode, jsonrpc::SingleResponse, Vec<Arc<Web3Rpc>>)
    where
        F: Fn(OpenRequestHandle) -> Fut + Copy + Send + Sync + 'static,
        Fut: std::future::Future<Output = Web3ProxyResult<jsonrpc::SingleResponse>> + Send,
    {
        let mut timing = crate::perf::Stage::since(
            web3_request.perf_sample,
            web3_request.start_instant,
            "request_total",
            "",
        );
        let mut ranked_rpcs_recv = self.balanced_rpcs.watch_ranked_rpcs.subscribe();
        let mut last_success = None;
        let mut last_error = None;

        let latest_start = sleep_until(Instant::now() + Duration::from_secs(3));
        pin!(latest_start);

        // TODO: how many retries?
        loop {
            // TODO: refresh the request here?

            // turn some of the Web3ProxyErrors into Ok results
            match timeout_at(
                web3_request.expire_at(),
                self._proxy_request(&web3_request, send),
            )
            .await
            .unwrap_or_else(|error| Err(error.into()))
            {
                Ok(response_data) => {
                    last_success = Some(response_data);
                    break;
                }
                Err(err) if err.is_transient_backend_error() => {
                    last_error = Some(err);
                    // A backend restart can remove rankings while a call is in
                    // flight. Keep its response deadline instead of applying the
                    // short window used for other application-level retries.
                    let deadline = if web3_request.backend_rpcs_used().is_empty() {
                        web3_request.connect_timeout_at()
                    } else {
                        web3_request.expire_at()
                    };
                    if Instant::now() >= deadline {
                        last_error = Some(Web3ProxyError::Timeout(None));
                        break;
                    }
                    select! {
                        _ = ranked_rpcs_recv.changed() => {
                            ranked_rpcs_recv.borrow_and_update();
                        }
                        _ = sleep_until((Instant::now() + Duration::from_secs(1)).min(deadline)) => {}
                    }
                    if Instant::now() >= deadline {
                        last_error = Some(Web3ProxyError::Timeout(None));
                        break;
                    }
                    continue;
                }
                Err(
                    err @ (Web3ProxyError::ExhaustedBackends(_)
                    | Web3ProxyError::MethodNotFound(_)
                    | Web3ProxyError::BadRequest(_)
                    | Web3ProxyError::AccessDenied(_)),
                ) => {
                    last_error = Some(err);
                    break;
                }
                Err(err) => {
                    last_error = Some(err);
                }
            }

            if web3_request.expired() {
                break;
            }
            select! {
                _ = ranked_rpcs_recv.changed() => {
                    // TODO: pass these RankedRpcs to ValidatedRequest::new_with_app
                    ranked_rpcs_recv.borrow_and_update();
                }
                _ = &mut latest_start => {
                    // do not retry if we've already been trying for 3 seconds
                    break;
                }
            }

            // TODO: refresh the request?
        }

        let last_response = if let Some(last_success) = last_success {
            Ok(last_success)
        } else {
            Err(last_error.unwrap_or(anyhow::anyhow!("no success or error").into()))
        };

        let (code, response) = match last_response {
            Ok(response_data) => {
                let user_error_response = response_data.is_jsonrpc_err();

                let mut response_lock = web3_request
                    .response
                    .lock()
                    .expect("response lock poisoned");

                // TODO: i really don't like this logic here. it should be inside add_response
                response_lock.error_response = false;

                // TODO: is it true that all jsonrpc errors are user errors?
                response_lock.user_error_response = user_error_response;

                drop(response_lock);

                (StatusCode::OK, response_data)
            }
            Err(err) => {
                // max tries exceeded. return the error

                let mut response_lock = web3_request
                    .response
                    .lock()
                    .expect("response lock poisoned");

                // TODO: i really don't like this logic here. it should be inside add_error_response
                // TODO: provider errors should have already been handled, but our error types are too broad
                response_lock.error_response = true;
                response_lock.user_error_response = false;

                drop(response_lock);

                err.as_json_response_parts(web3_request.id(), Some(web3_request.as_ref()))
            }
        };

        web3_request.set_response(&response);

        let rpcs = web3_request.backend_rpcs_used();

        timing.finish();
        (code, response, rpcs)
    }

    /// Main request logic in a dedicated function so the try operator is easy to use.
    /// TODO: how can we make this generic?
    async fn _proxy_request<F, Fut>(
        self: &Arc<Self>,
        web3_request: &Arc<ValidatedRequest>,
        send: F,
    ) -> Web3ProxyResult<jsonrpc::SingleResponse>
    where
        F: Fn(OpenRequestHandle) -> Fut + Copy + Send + Sync + 'static,
        Fut: std::future::Future<Output = Web3ProxyResult<jsonrpc::SingleResponse>> + Send,
    {
        if let Some(request) = web3_request.inner.jsonrpc_request() {
            if let Some(response) = self.balanced_rpcs.cached_block_response(request).await {
                return Ok(response);
            }
        }

        // TODO: serve net_version without querying the backend
        // TODO: don't force OwnedLazyValue
        let response: jsonrpc::SingleResponse = match web3_request.inner.method() {
            // lots of commands are blocked
            method @ ("db_getHex"
            | "db_getString"
            | "db_putHex"
            | "db_putString"
            | "debug_accountRange"
            | "debug_backtraceAt"
            | "debug_blockProfile"
            | "debug_bundler_clearState"
            | "debug_bundler_dumpMempool"
            | "debug_bundler_sendBundleNow"
            | "debug_chaindbCompact"
            | "debug_chaindbProperty"
            | "debug_cpuProfile"
            | "debug_freeOSMemory"
            | "debug_freezeClient"
            | "debug_gcStats"
            | "debug_goTrace"
            | "debug_memStats"
            | "debug_mutexProfile"
            | "debug_setBlockProfileRate"
            | "debug_setGCPercent"
            | "debug_setHead"
            | "debug_setMutexProfileFraction"
            | "debug_standardTraceBadBlockToFile"
            | "debug_standardTraceBlockToFile"
            | "debug_startCPUProfile"
            | "debug_startGoTrace"
            | "debug_stopCPUProfile"
            | "debug_stopGoTrace"
            | "debug_writeBlockProfile"
            | "debug_writeMemProfile"
            | "debug_writeMutexProfile"
            | "erigon_cacheCheck"
            | "eth_compileLLL"
            | "eth_compileSerpent"
            | "eth_compileSolidity"
            | "eth_getCompilers"
            | "eth_sendTransaction"
            | "eth_sign"
            | "eth_signTransaction"
            | "eth_submitHashrate"
            | "eth_submitWork"
            | "les_addBalance"
            | "les_setClientParams"
            | "les_setDefaultParams"
            | "miner_setEtherbase"
            | "miner_setExtra"
            | "miner_setGasLimit"
            | "miner_setGasPrice"
            | "miner_start"
            | "miner_stop"
            | "personal_ecRecover"
            | "personal_importRawKey"
            | "personal_listAccounts"
            | "personal_lockAccount"
            | "personal_newAccount"
            | "personal_sendTransaction"
            | "personal_sign"
            | "personal_unlockAccount"
            | "shh_addToGroup"
            | "shh_getFilterChanges"
            | "shh_getMessages"
            | "shh_hasIdentity"
            | "shh_newFilter"
            | "shh_newGroup"
            | "shh_newIdentity"
            | "shh_post"
            | "shh_uninstallFilter"
            | "shh_version"
            | "wallet_getEthereumChains"
            | "wallet_getSnaps"
            | "wallet_requestSnaps") => {
                return Err(Web3ProxyError::MethodNotFound(method.to_owned().into()));
            }
            // TODO: implement these commands
            method @ ("eth_getFilterChanges"
            | "eth_getFilterLogs"
            | "eth_newBlockFilter"
            | "eth_newFilter"
            | "eth_newPendingTransactionFilter"
            | "eth_pollSubscriptions"
            | "eth_uninstallFilter") => {
                return Err(Web3ProxyError::MethodNotFound(method.to_owned().into()));
            }
            "eth_sendUserOperation"
            | "eth_estimateUserOperationGas"
            | "eth_getUserOperationByHash"
            | "eth_getUserOperationReceipt"
            | "eth_supportedEntryPoints"
            | "web3_bundlerVersion" => self.bundler_4337_rpcs
                        .try_proxy_connection_with(web3_request, send)
                        .await?,
            "eth_accounts" => jsonrpc::ParsedResponse::from_value(json!([]), web3_request.id()).into(),
            "eth_blockNumber" => {
                match web3_request.head_block.clone().or(self.balanced_rpcs.head_block()) {
                    Some(head_block) => jsonrpc::ParsedResponse::from_value(json!(head_block.number()), web3_request.id()).into(),
                    None => {
                        return Err(Web3ProxyError::NoServersSynced);
                    }
                }
            }
            "eth_chainId" => jsonrpc::ParsedResponse::from_value(json!(U64::from(self.config.chain_id)), web3_request.id()).into(),
            // TODO: eth_callBundle (https://docs.flashbots.net/flashbots-auction/searchers/advanced/rpc-endpoint#eth_callbundle)
            // TODO: eth_cancelPrivateTransaction (https://docs.flashbots.net/flashbots-auction/searchers/advanced/rpc-endpoint#eth_cancelprivatetransaction, but maybe just reject)
            // TODO: eth_sendPrivateTransaction (https://docs.flashbots.net/flashbots-auction/searchers/advanced/rpc-endpoint#eth_sendprivatetransaction)
            "eth_coinbase" => {
                // no need for serving coinbase
                jsonrpc::ParsedResponse::from_value(json!(Address::ZERO), web3_request.id()).into()
            }
            "eth_estimateGas" => {
                // TODO: timeout
                let response = self
                    .balanced_rpcs
                    .try_proxy_connection::<Option<U256>>(
                        web3_request,
                    )
                    .await?
                    .parsed()
                    .await?;
                let gas_estimate = match response.payload {
                    jsonrpc::ResponsePayload::Success { result } => result,
                    jsonrpc::ResponsePayload::Error { error } => {
                        // Routing already accepted this reply. Returning Err here
                        // restarts the application retry wait for a completed call.
                        return Ok(jsonrpc::ParsedResponse::from_error(error, web3_request.id()).into());
                    }
                };

                let Some(mut gas_estimate) = gas_estimate else {
                    return Ok(jsonrpc::ParsedResponse::from_value(json!(null), web3_request.id()).into());
                };

                let gas_increase = if let Some(gas_increase_percent) =
                    self.config.gas_increase_percent
                {
                    let gas_increase = gas_estimate * gas_increase_percent / U256::from(100);

                    let min_gas_increase = self.config.gas_increase_min.unwrap_or_default();

                    gas_increase.max(min_gas_increase)
                } else {
                    self.config.gas_increase_min.unwrap_or_default()
                };

                gas_estimate += gas_increase;

                let request_id = web3_request.id();

                // TODO: from_serializable?
                jsonrpc::ParsedResponse::from_value(json!(gas_estimate), request_id).into()
            }
            "eth_getTransactionReceipt" | "eth_getTransactionByHash" => {
                // try to get the transaction without specifying a min_block_height
                // TODO: timeout
                // TODO: change this to send serially until we get a success

                // TODO: validate params. we seem to get a lot of spam here of "0x"

                let result = self
                    .balanced_rpcs
                    .try_proxy_connection_with(web3_request, send)
                    .await;

                // if we got "null" or "", it is probably because the tx is old. retry on nodes with old block data
                // TODO: this feels fragile. how should we do this better/
                let try_archive = !matches!(web3_request.proxy_mode(), ProxyMode::Versus) && match &result {
                    Ok(SingleResponse::Parsed(x)) => {
                        match x.result().map(AsRef::as_ref) {
                            Some(value) if value.is_null() => true,
                            Some(value) if value.as_array().is_some_and(|x| x.is_empty()) => true,
                            Some(value) if value.as_str().is_some_and(str::is_empty) => true,
                            None => true,
                            Some(_) => false,
                        }
                    },
                    Err(Web3ProxyError::ExhaustedBackends(_)) => false,
                    Err(..) => true,
                };

                if try_archive {
                    {
                        let mut response_lock = web3_request.response.lock().expect("response lock poisoned");

                        // TODO: this is a hack. we don't usually want an archive
                        // we probably just hit a bug where a server said it had a block but it dosn't yet have all the transactions
                        response_lock
                            .archive_request
                            = true;
                    }

                    // TODO: if the transaction wasn't found, set archive_request back to false?

                    self
                        .balanced_rpcs
                        .try_proxy_connection_with(web3_request, send)
                        .await?
                } else {

                    // TODO: if result is an error, return a null instead?

                    result?
                }
            }
            // TODO: eth_gasPrice that does awesome magic to predict the future
            "eth_hashrate" => jsonrpc::ParsedResponse::from_value(json!(U64::ZERO), web3_request.id()).into(),
            "eth_mining" => jsonrpc::ParsedResponse::from_value(json!(false), web3_request.id()).into(),
            "eth_sendRawTransaction" => {
                // TODO: eth_sendPrivateTransaction that only sends private and never to balanced. it has different params though
                let x = self
                    .try_send_protected(
                        web3_request,false,
                    ).await?;

                jsonrpc::ParsedResponse::from_response_data(x, web3_request.id()).into()
            }
            "eth_syncing" => {
                // no stats on this. its cheap
                // TODO: return a real response if all backends are syncing or if no servers in sync
                // TODO: const
                jsonrpc::ParsedResponse::from_value(json!(false), web3_request.id()).into()
            }
            "eth_subscribe" => jsonrpc::ParsedResponse::from_error(JsonRpcErrorData {
                message: "notifications not supported. eth_subscribe is only available over a websocket".into(),
                code: -32601,
                data: None,
            }, web3_request.id()).into(),
            "eth_unsubscribe" => jsonrpc::ParsedResponse::from_error(JsonRpcErrorData {
                message: "notifications not supported. eth_unsubscribe is only available over a websocket".into(),
                code: -32601,
                data: None,
            }, web3_request.id()).into(),
            "net_listening" => {
                // TODO: only true if there are some backends on balanced_rpcs?
                // TODO: const
                jsonrpc::ParsedResponse::from_value(json!(true), web3_request.id()).into()
            }
            "net_peerCount" =>
                jsonrpc::ParsedResponse::from_value(json!(U64::from(self.balanced_rpcs.num_synced_rpcs())), web3_request.id()).into()
            ,
            "web3_clientVersion" =>
                jsonrpc::ParsedResponse::from_value(json!(APP_USER_AGENT), web3_request.id()).into()
            ,
            "web3_sha3" => {
                // returns Keccak-256 (not the standardized SHA3-256) of the given data.
                // TODO: timeout
                match web3_request.inner.params().as_array() {
                    Some(params) => {
                        // TODO: make a struct and use serde conversion to clean this up
                        if params.len() != 1
                            || !params.first().map(|x| x.is_str()).unwrap_or(false)
                        {
                            // TODO: what error code?
                            // TODO: use Web3ProxyError::BadRequest
                            jsonrpc::ParsedResponse::from_error(JsonRpcErrorData {
                                message: "Invalid request".into(),
                                code: -32600,
                                data: None
                            }, web3_request.id()).into()
                        } else {
                            // TODO: BadRequest instead of web3_context
                            let param = Bytes::from_str(
                                params[0]
                                    .as_str()
                                    .ok_or_else(|| {
                                        Web3ProxyError::BadRequest(
                                            "param 0 must contain hex bytes".into(),
                                        )
                                    })
                                    .web3_context("parsing params 0 into str then bytes")?,
                            )
                            .map_err(|x| {
                                trace!("bad request: {:?}", x);
                                Web3ProxyError::BadRequest(
                                    "param 0 could not be read as B256".into(),
                                )
                            })?;

                            let hash = B256::from(keccak256(param));

                            jsonrpc::ParsedResponse::from_value(json!(hash), web3_request.id()).into()
                        }
                    }
                    None => {
                        // TODO: this needs the correct error code in the response
                        // TODO: Web3ProxyError::BadRequest instead?
                        jsonrpc::ParsedResponse::from_error(JsonRpcErrorData {
                            message: "invalid request".into(),
                            code: StatusCode::BAD_REQUEST.as_u16().into(),
                            data: None,
                        }, web3_request.id()).into()
                    }
                }
            }
            "test" => jsonrpc::ParsedResponse::from_error(JsonRpcErrorData {
                message: "The method test does not exist/is not available.".into(),
                code: -32601,
                data: None,
            }, web3_request.id()).into(),
            // Send all other methods to a backend RPC.
            method => {
                if method.starts_with("admin_") {
                    // TODO: emit a stat? will probably just be noise
                    return Err(Web3ProxyError::AccessDenied("admin methods are not allowed".into()));
                }
                if method.starts_with("alchemy_") {
                    return Ok(jsonrpc::ParsedResponse::from_error(
                        JsonRpcErrorData::from(format!(
                            "the method {} does not exist/is not available",
                            method
                        )),
                        web3_request.id(),
                    ).into());
                }
                let mut response = timeout_at(
                    web3_request.expire_at(),
                    self.balanced_rpcs
                        .try_proxy_connection_with(web3_request, send),
                )
                .await??;

                response.set_id(web3_request.id());
                response
            }
        };

        Ok(response)
    }
}

impl fmt::Debug for App {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // TODO: the default formatter takes forever to write. this is too quiet though
        f.debug_struct("Web3ProxyApp").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jsonrpc::SingleRequest;
    use crate::rpcs::blockchain::{BlockResponseCacheKey, CachedBlockResponse};
    use alloy::rpc::types::Header;
    use sonic_rs::OwnedLazyValue;
    use std::io::Write;

    async fn app_with_no_backend() -> Arc<App> {
        let frontend_tasks = tokio_util::task::TaskTracker::new();
        let (frontend_shutdown, _) = watch::channel(false);
        let (balanced_rpcs, _handle, _) = Web3Rpcs::spawn(
            Web3RpcsSpawnConfig::new(1, None, 0, 0, 1_000_000),
            "cache-only-test".into(),
            frontend_tasks.clone(),
            frontend_shutdown.subscribe(),
            None,
            None,
        )
        .await
        .unwrap();
        let (_, watch_consensus_head_receiver) = watch::channel(None);

        Arc::new(App {
            frontend_tasks,
            frontend_shutdown,
            block_relay: crate::block_relay::BlockRelay::new(),
            balanced_rpcs: balanced_rpcs.clone(),
            bundler_4337_rpcs: balanced_rpcs.clone(),
            config: AppConfig::default(),
            fastest_rpcs: watch::channel(crate::config::DEFAULT_FASTEST_RPCS).0,
            http_client: None,
            watch_consensus_head_receiver,
            pending_txid_firehose: DedupedBroadcaster::new(4, 16),
            hostname: None,
            frontend_port: Arc::new(AtomicU16::new(0)),
            protected_rpcs: balanced_rpcs,
            start: Instant::now(),
            tx_subscriptions: Semaphore::new(1),
        })
    }

    #[tokio::test]
    async fn gzip_requests_reach_the_production_http_router() {
        let app = app_with_no_backend().await;
        let mut router = crate::frontend::make_router(app.clone());
        let payload = br#"{"jsonrpc":"2.0","id":7,"method":"eth_chainId","params":[]}"#;
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(payload).unwrap();
        let compressed = encoder.finish().unwrap();
        for route in ["/", "/fastest", "/versus"] {
            let request = axum::http::Request::post(route)
                .header(axum::http::header::CONTENT_TYPE, "application/json")
                .header(axum::http::header::CONTENT_ENCODING, "gzip")
                .header(axum::http::header::CONTENT_LENGTH, compressed.len())
                .body(axum::body::Body::from(compressed.clone()))
                .unwrap();
            let response = tower_service::Service::call(&mut router, request)
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap();
            assert_eq!(
                sonic_rs::from_slice::<sonic_rs::Value>(&body).unwrap(),
                sonic_rs::json!({"jsonrpc":"2.0","id":7,"result":"0x1"})
            );
        }
        app.frontend_shutdown.send_replace(true);
        app.frontend_tasks.close();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn frontend_ipc_routes_requests_and_drains_connected_clients() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::UnixStream;

        let dir = tempfile::Builder::new()
            .prefix("w3p")
            .tempdir_in("/tmp")
            .unwrap();
        let socket = dir.path().join("rpc.ipc");
        let mut app = app_with_no_backend().await;
        Arc::get_mut(&mut app).unwrap().config.frontend_ipc_socket = Some(socket.clone());
        let server = tokio::spawn(crate::frontend::serve(app.clone()));
        let mut stream = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match UnixStream::connect(&socket).await {
                    Ok(stream) => break stream,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        tokio::task::yield_now().await
                    }
                    Err(err) => panic!("IPC connection failed: {err}"),
                }
            }
        })
        .await
        .unwrap();

        stream
            .write_all(br#"{"jsonrpc":"2.0","id":"first","method":"eth_chain"#)
            .await
            .unwrap();
        stream
            .write_all(
                br#"Id","params":[]}{"jsonrpc":"2.0","id":8,"method":"eth_chainId","params":[]}"#,
            )
            .await
            .unwrap();
        let mut lines = BufReader::new(stream).lines();
        let mut ids = Vec::new();
        for _ in 0..2 {
            let line = tokio::time::timeout(Duration::from_secs(2), lines.next_line())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let response: serde_json::Value = serde_json::from_str(&line).unwrap();
            assert_eq!(response["result"], "0x1");
            ids.push(response["id"].to_string());
        }
        ids.sort();
        assert_eq!(ids, ["\"first\"", "8"]);

        // A batch must enter the normal proxy validation path as one envelope.
        lines.get_mut().write_all(br#"[{"jsonrpc":"2.0","id":9,"method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":10,"method":"invalid method","params":[]}]"#).await.unwrap();
        let line = tokio::time::timeout(Duration::from_secs(2), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let response: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(response["id"], 10);
        assert!(response["error"].is_object());

        for (request, expected) in [
            (
                r#"{"jsonrpc":"2.0","id":11,"method":"eth_subscribe","params":["newHeads"]}"#,
                serde_json::json!("0x1"),
            ),
            (
                r#"{"jsonrpc":"2.0","id":12,"method":"eth_unsubscribe","params":["0x1"]}"#,
                serde_json::json!(true),
            ),
        ] {
            lines.get_mut().write_all(request.as_bytes()).await.unwrap();
            let line = tokio::time::timeout(Duration::from_secs(2), lines.next_line())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let response: serde_json::Value = serde_json::from_str(&line).unwrap();
            assert_eq!(response["result"], expected);
        }

        app.frontend_shutdown.send_replace(true);
        tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(!socket.exists());
        assert!(lines.next_line().await.unwrap().is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn frontend_rejects_a_shared_http_and_ipc_path() {
        let mut app = app_with_no_backend().await;
        let config = &mut Arc::get_mut(&mut app).unwrap().config;
        config.frontend_ipc_socket = Some("/tmp/unused.ipc".into());
        config.frontend_unix_socket = config.frontend_ipc_socket.clone();
        let error = crate::frontend::serve(app.clone()).await.unwrap_err();
        assert!(error.to_string().contains("distinct Unix socket paths"));
        app.frontend_shutdown.send_replace(true);
        app.frontend_tasks.close();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn frontend_serves_same_routes_over_tcp_and_unix() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let dir = tempfile::Builder::new()
            .prefix("w3p")
            .tempdir_in("/tmp")
            .unwrap();
        let path = dir.path().join("rpc");
        let mut app = app_with_no_backend().await;
        Arc::get_mut(&mut app).unwrap().config.frontend_unix_socket = Some(path.clone());
        let mut server = tokio::spawn(crate::frontend::serve(app.clone()));
        let port = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let port = app.frontend_port.load(std::sync::atomic::Ordering::Acquire);
                if port != 0 {
                    break port;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let unix = reqwest::Client::builder()
            .unix_socket(path.clone())
            .build()
            .unwrap();
        let tcp = reqwest::Client::new();
        for (client, address) in [
            (&unix, "http://localhost".to_owned()),
            (&tcp, format!("http://127.0.0.1:{port}")),
        ] {
            for route in ["/", "/fastest", "/versus"] {
                let response = client
                    .post(format!("{address}{route}"))
                    .header("content-type", "application/json")
                    .body(r#"{"jsonrpc":"2.0","id":7,"method":"eth_chainId","params":[]}"#)
                    .timeout(Duration::from_secs(2))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(
                    response.json::<serde_json::Value>().await.unwrap(),
                    serde_json::json!({"jsonrpc":"2.0","id":7,"result":"0x1"})
                );
            }
        }

        let mut upload = tokio::net::UnixStream::connect(&path).await.unwrap();
        upload
            .write_all(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 33554433\r\n\r\n")
            .await
            .unwrap();
        let mut status = [0; 12];
        tokio::time::timeout(Duration::from_secs(2), upload.read_exact(&mut status))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&status, b"HTTP/1.1 413");
        drop(upload);
        drop(unix);
        drop(tcp);

        app.frontend_shutdown.send_replace(true);
        tokio::time::timeout(Duration::from_secs(2), &mut server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(!path.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn replacement_publishes_unix_before_old_executor_drains() {
        let dir = tempfile::Builder::new()
            .prefix("w3p")
            .tempdir_in("/tmp")
            .unwrap();
        let path = dir.path().join("rpc");

        let mut first = app_with_no_backend().await;
        Arc::get_mut(&mut first)
            .unwrap()
            .config
            .frontend_unix_socket = Some(path.clone());
        let first_server = tokio::spawn(crate::frontend::serve(first.clone()));

        let unix = reqwest::Client::builder()
            .unix_socket(path.clone())
            .pool_max_idle_per_host(0)
            .build()
            .unwrap();
        async fn chain_id(client: &reqwest::Client, url: &str) -> Option<String> {
            let response = client
                .post(url)
                .header("content-type", "application/json")
                .body(r#"{"jsonrpc":"2.0","id":7,"method":"eth_chainId","params":[]}"#)
                .timeout(Duration::from_secs(1))
                .send()
                .await
                .ok()?;
            let reply = response.json::<serde_json::Value>().await.ok()?;
            reply["result"].as_str().map(str::to_owned)
        }
        let unix_chain = |expected: &'static str| {
            let unix = &unix;
            async move {
                tokio::time::timeout(Duration::from_secs(3), async {
                    loop {
                        if chain_id(unix, "http://localhost/").await.as_deref() == Some(expected) {
                            return;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
            }
        };
        unix_chain("0x1").await;

        let mut replacement = app_with_no_backend().await;
        let config = &mut Arc::get_mut(&mut replacement).unwrap().config;
        config.chain_id = 2;
        config.frontend_unix_socket = Some(path.clone());
        let replacement_server = tokio::spawn(crate::frontend::serve(replacement.clone()));
        let port = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let port = replacement
                    .frontend_port
                    .load(std::sync::atomic::Ordering::Acquire);
                if port != 0 {
                    break port;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let tcp = reqwest::Client::new();
        assert_eq!(
            chain_id(&tcp, &format!("http://127.0.0.1:{port}/"))
                .await
                .as_deref(),
            Some("0x2")
        );
        unix_chain("0x2").await;
        assert!(!first_server.is_finished());

        first.frontend_shutdown.send_replace(true);
        tokio::time::timeout(Duration::from_secs(2), first_server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        unix_chain("0x2").await;

        replacement.frontend_shutdown.send_replace(true);
        tokio::time::timeout(Duration::from_secs(2), replacement_server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(!path.exists());
    }

    fn head(number: u64, hash: B256) -> BlockHeader {
        let mut header: Header = Header {
            hash,
            ..Default::default()
        };
        header.inner.number = number;
        BlockHeader::new(Arc::new(header))
    }

    #[tokio::test(start_paused = true)]
    async fn permanent_local_errors_return_without_waiting_for_rankings() {
        let app = app_with_no_backend().await;
        for mode in [ProxyMode::Best, ProxyMode::Fastest(2), ProxyMode::Versus] {
            let cases = [
                ("eth_sign", json!([]), StatusCode::OK, -32601),
                ("eth_newFilter", json!([]), StatusCode::OK, -32601),
                ("admin_test", json!([]), StatusCode::FORBIDDEN, 403),
                ("web3_sha3", json!(["0xgg"]), StatusCode::BAD_REQUEST, 400),
                ("alchemy_test", json!([]), StatusCode::OK, -32000),
            ];
            for (index, (method, params, expected_status, expected_code)) in
                cases.into_iter().enumerate()
            {
                let request =
                    SingleRequest::new((index as u64).into(), method.into(), params).unwrap();
                let started = Instant::now();
                let (status, response, rpcs) = app.proxy_request(request, mode, None, None).await;
                assert_eq!(
                    started.elapsed(),
                    Duration::ZERO,
                    "{method} waited for a retry in {mode:?}"
                );
                assert!(rpcs.is_empty());
                let response: serde_json::Value = serde_json::from_str(
                    &sonic_rs::to_string(&response.parsed().await.unwrap()).unwrap(),
                )
                .unwrap();
                assert_eq!(response["id"], index);
                assert_eq!(response["error"]["code"], expected_code);
                assert_eq!(status, expected_status);
                if method == "alchemy_test" {
                    assert_eq!(
                        response["error"]["message"],
                        "the method alchemy_test does not exist/is not available"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn frontend_shutdown_closes_existing_websocket_with_1001_without_a_node() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let app = app_with_no_backend().await;
        let mut server = tokio::spawn(crate::frontend::serve(app.clone()));
        let address = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let port = app.frontend_port.load(std::sync::atomic::Ordering::Relaxed);
                if port != 0 {
                    break std::net::SocketAddr::from(([127, 0, 0, 1], port));
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        client.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n").await.unwrap();
        let mut headers = Vec::new();
        tokio::time::timeout(Duration::from_secs(2), async {
            while !headers.ends_with(b"\r\n\r\n") {
                headers.push(client.read_u8().await.unwrap());
                assert!(headers.len() < 8192);
            }
        })
        .await
        .unwrap();
        assert!(headers.starts_with(b"HTTP/1.1 101"));
        app.frontend_shutdown.send_replace(true);
        let mut prefix = [0; 2];
        tokio::time::timeout(Duration::from_secs(2), client.read_exact(&mut prefix))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(prefix[0], 0x88, "expected an unfragmented Close frame");
        assert!(
            prefix[1] >= 2 && prefix[1] < 126,
            "expected a short unmasked server frame"
        );
        let mut body = vec![0; usize::from(prefix[1])];
        client.read_exact(&mut body).await.unwrap();
        assert_eq!(u16::from_be_bytes([body[0], body[1]]), 1001);
        tokio::time::timeout(Duration::from_secs(2), &mut server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(tokio::net::TcpStream::connect(address).await.is_err());
    }

    #[tokio::test]
    async fn proxy_serves_all_cached_block_forms_without_a_backend() {
        let app = app_with_no_backend().await;
        let block_hash = B256::with_last_byte(0x42);
        let transaction_hash = B256::with_last_byte(0x11);
        let full_value = serde_json::json!({
            "hash": block_hash,
            "number": "0x2a",
            "transactions": [{"hash": transaction_hash, "providerTx": true}],
            "uncles": [],
            "withdrawals": [],
            "providerBlock": true,
        });
        let raw = Arc::new(sonic_rs::from_str::<OwnedLazyValue>(&full_value.to_string()).unwrap());
        let (full, hashes) = CachedBlockResponse::from_full(raw, block_hash).unwrap();
        app.balanced_rpcs
            .block_responses
            .insert(BlockResponseCacheKey::new(block_hash, true), full)
            .await;
        app.balanced_rpcs
            .block_responses
            .insert(BlockResponseCacheKey::new(block_hash, false), hashes)
            .await;
        app.balanced_rpcs
            .blocks_by_number
            .insert(U64::from(42), block_hash)
            .await;
        let head = head(42, block_hash);

        // TODO: use actual typeds here instead of formatting raw strings
        let requests = [
            format!(
                r#"{{"jsonrpc":"2.0","id":"hash-full","method":"eth_getBlockByHash","params":["{block_hash}",true]}}"#
            ),
            format!(
                r#"{{"jsonrpc":"2.0","id":"hash-hashes","method":"eth_getBlockByHash","params":["{block_hash}",false]}}"#
            ),
            r#"{"jsonrpc":"2.0","id":"number-full","method":"eth_getBlockByNumber","params":["0x2a",true]}"#.into(),
            r#"{"jsonrpc":"2.0","id":"latest-hashes","method":"eth_getBlockByNumber","params":["latest",false]}"#.into(),
        ];

        for (request, mode) in requests.into_iter().flat_map(|request| {
            [ProxyMode::Best, ProxyMode::Fastest(2), ProxyMode::Versus]
                .map(|mode| (request.clone(), mode))
        }) {
            let request: SingleRequest = sonic_rs::from_str(&request).unwrap();
            let expected_id: serde_json::Value =
                serde_json::from_str(&sonic_rs::to_string(&request.id).unwrap()).unwrap();
            let full_transactions = request.params[1].as_bool().unwrap();
            let (status, response, backend_rpcs) = app
                .proxy_request(request, mode, Some(head.clone()), None)
                .await;
            let response = response.parsed().await.unwrap();
            let response: serde_json::Value =
                serde_json::from_str(&sonic_rs::to_string(&response).unwrap()).unwrap();

            assert_eq!(status, StatusCode::OK);
            assert!(backend_rpcs.is_empty());
            assert_eq!(response["id"], expected_id);
            if full_transactions {
                assert_eq!(response["result"], full_value);
            } else {
                assert_eq!(
                    response["result"]["transactions"],
                    serde_json::json!([transaction_hash])
                );
                assert_eq!(response["result"]["providerBlock"], true);
            }
        }
    }
}
