//! Rate-limited communication with a web3 provider.
use super::blockchain::{
    ArcHeader, BlockHeader, BlockHydrationCoordinator, BlockResponseCache, BlockResponseCacheKey,
    BlocksByHashCache, BlocksByNumberCache, CachedBlockResponse, HeadObservationPublisher,
};
use super::provider::{
    connect_ipc_pool, connect_query_ws_pool, connect_ws, AlloyWsProvider, PubSubProviderPool,
};
use super::request::{OpenRequestHandle, OpenRequestResult};
use crate::app::Web3ProxyJoinHandle;
use crate::config::{
    Web3RpcConfig, DEFAULT_MAX_BACKEND_BATCH_ITEMS, DEFAULT_MAX_CONCURRENT_REQUESTS,
    MAX_IPC_QUERY_CONNECTIONS,
};
use crate::errors::{Web3ProxyError, Web3ProxyErrorContext, Web3ProxyResult};
use crate::globals;
use crate::jsonrpc::ValidatedRequest;
use crate::jsonrpc::{self, JsonRpcParams, JsonRpcResultData};
use crate::rpcs::request::RequestErrorHandler;
use alloy::primitives::{Address, Bytes, TxHash, B256, U256, U64};
use alloy::providers::Provider;
use alloy::rpc::types::{Block, EIP1186AccountProofResponse};
use anyhow::{anyhow, Context};
use arc_swap::ArcSwapOption;
use deduped_broadcast::DedupedBroadcaster;
use futures::future::select_all;
use futures::StreamExt;
use hashbrown::HashMap;
use latency::{EwmaLatency, PeakEwmaLatency, RollingQuantileLatency};
use nanorand::tls::TlsWyRand;
use nanorand::Rng;
use serde::ser::{SerializeStruct, Serializer};
use serde::Serialize;
use sonic_rs::{json, OwnedLazyValue};
use std::borrow::Cow;
use std::cmp::Reverse;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::sync::atomic::{self, AtomicBool, AtomicU32, AtomicU64, AtomicUsize};
use std::{
    cmp::Ordering,
    sync::{Arc, Mutex, RwLock},
};
use tokio::select;
use tokio::sync::{watch, AcquireError, OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tokio::time::{interval, sleep, sleep_until, Duration, Instant, MissedTickBehavior};
use tracing::{debug, error, info, trace, warn, Level};
use url::Url;

const HEALTH_REPORT_INTERVAL: Duration = Duration::from_secs(60 * 60);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub(super) enum ProofHistory {
    #[default]
    Unchecked,
    Unsupported,
    Depth(u64),
}

#[derive(Debug, Default, Serialize)]
pub(super) struct RequestsByBlock<T> {
    pub latest: T,
    pub historical: T,
    pub unknown: T,
}

impl RequestsByBlock<AtomicUsize> {
    pub(super) fn add(&self, counts: RequestsByBlock<usize>) {
        for (counter, count) in [
            (&self.latest, counts.latest),
            (&self.historical, counts.historical),
            (&self.unknown, counts.unknown),
        ] {
            if count != 0 {
                counter.fetch_add(count, atomic::Ordering::Relaxed);
            }
        }
    }
}

pub(super) struct RequestPermits {
    semaphore: Arc<Semaphore>,
    max_concurrent_requests: usize,
    max_backend_batch_items: usize,
}

impl RequestPermits {
    pub(super) fn new(max_concurrent_requests: usize, max_backend_batch_items: usize) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(max_concurrent_requests)),
            max_concurrent_requests,
            max_backend_batch_items,
        }
    }

    pub(super) fn try_acquire(&self) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        self.semaphore.clone().try_acquire_owned()
    }

    pub(super) async fn acquire(&self) -> Result<OwnedSemaphorePermit, AcquireError> {
        self.semaphore.clone().acquire_owned().await
    }

    pub(super) fn try_reserve_additional(&self, count: usize) -> Option<OwnedSemaphorePermit> {
        let count = count.min(self.semaphore.available_permits());
        if count == 0 {
            return None;
        }
        self.semaphore
            .clone()
            .try_acquire_many_owned(count.try_into().expect("IPC batch size is bounded"))
            .ok()
    }

    #[cfg(test)]
    pub(super) fn has_capacity(&self) -> bool {
        self.semaphore.available_permits() > 0
    }

    pub(super) fn max_backend_batch_items(&self) -> usize {
        self.max_backend_batch_items
    }

    pub(super) fn max_concurrent_requests(&self) -> usize {
        self.max_concurrent_requests
    }
}

impl Default for RequestPermits {
    fn default() -> Self {
        Self::new(
            DEFAULT_MAX_CONCURRENT_REQUESTS,
            DEFAULT_MAX_BACKEND_BATCH_ITEMS,
        )
    }
}

/// An active connection to a Web3 RPC server like geth or erigon.
/// TODO: smarter Default derive or move the channels around so they aren't part of this at all
#[derive(Default)]
pub struct Web3Rpc {
    pub name: String,
    pub chain_id: u64,
    pub client_version: RwLock<Option<String>>,
    pub block_interval: Duration,
    pub display_name: Option<String>,

    /// Track in-flight requests
    pub(super) active_requests: AtomicUsize,
    /// Bound concurrent work sent to this backend.
    pub(super) request_permits: RequestPermits,
    /// mapping of block numbers and hashes
    pub(super) block_map: Option<BlocksByHashCache>,
    /// canonical mapping of block numbers to hashes
    pub(super) block_number_map: Option<BlocksByNumberCache>,
    /// raw block responses keyed by hash and transaction form
    pub(super) block_response_cache: Option<BlockResponseCache>,
    /// created_at is only inside an Option so that the "Default" derive works. it will always be set.
    pub(super) created_at: Option<Instant>,
    /// HTTP handles ordinary RPC when IPC is not configured.
    pub(super) http_client: Option<reqwest::Client>,
    pub(super) http_url: Option<Url>,
    /// Remote WebSocket transport for subscriptions and RPC without HTTP.
    pub(super) ws_url: Option<Url>,
    /// Shared persistent WebSocket provider.
    pub(super) ws_provider: ArcSwapOption<AlloyWsProvider>,
    /// WebSocket-only backends use independent query streams.
    pub(super) ws_query_pool: ArcSwapOption<PubSubProviderPool>,
    /// IPC takes precedence for local requests and subscriptions.
    pub(super) ipc_path: Option<PathBuf>,
    pub(super) ipc_query_connections: usize,
    pub(super) ipc_native_batches: bool,
    pub(super) ws_native_batches: bool,
    pub(super) ipc_allowed_modules: Option<Vec<String>>,
    pub(super) ipc_provider: ArcSwapOption<PubSubProviderPool>,
    /// keep track of hard limits
    /// hard_limit_until is only inside an Option so that the "Default" derive works. it will always be set.
    pub(super) hard_limit_until: Option<watch::Sender<Instant>>,
    /// Rate limits and demonstrable disconnections permit query failover.
    /// A cooldown after an invalid response only delays reuse of the primary.
    pub(super) failover_until: std::sync::Mutex<Option<Instant>>,
    /// used for ensuring enough requests are available before advancing the head block
    pub(super) soft_limit: u32,
    /// use web3 queries to find the block data limit for archive/pruned nodes
    pub(super) automatic_block_limit: bool,
    /// Use web3 queries to find the separate retained log history.
    pub(super) automatic_log_limit: bool,
    /// only use this rpc if everything else is lagging too far. this allows us to ignore fast but very low limit rpcs
    pub backup: bool,
    /// if subscribed to new heads, blocks are sent through this channel to update a parent Web3Rpcs
    pub(super) head_observation_publisher: Option<HeadObservationPublisher>,
    pub(super) block_hydration: Option<Arc<BlockHydrationCoordinator>>,
    /// TODO: have an enum for this so that "no limit" prints pretty?
    pub(super) block_data_limit: AtomicU64,
    /// Oldest log-query range relative to the current head.
    pub(super) log_data_limit: AtomicU64,
    /// Whether this backend accepts `eth_simulateV1` requests.
    pub(super) supports_simulate: AtomicBool,
    pub(super) proof_history: RwLock<ProofHistory>,
    /// Per-method startup probes; an absent entry has not been checked yet.
    pub(super) trace_method_support: RwLock<HashMap<&'static str, bool>>,
    /// head_block is only inside an Option so that the "Default" derive works. it will always be set.
    pub(super) head_block_sender: Option<watch::Sender<Option<BlockHeader>>>,
    /// Track head block latency.
    /// TODO: This is in a sync lock, but writes are infrequent and quick. Is this actually okay? Set from a spawned task and read an atomic instead?
    pub(super) head_delay: RwLock<EwmaLatency>,
    /// false if a health check has failed
    pub(super) healthy: AtomicBool,
    // Keep outage reporting bounded across subscription reconnects.
    pub(super) health_reported_at: Mutex<Option<Instant>>,
    /// Track peak request latency
    /// peak_latency is only inside an Option so that the "Default" derive works. it will always be set.
    pub(super) peak_latency: Option<PeakEwmaLatency>,
    /// Separate estimator for client batch items when configured.
    pub(super) batch_peak_latency: Option<PeakEwmaLatency>,
    pub(super) batch_peak_ewma_per_item: bool,
    /// Automatically set priority based on request latency and active requests
    pub(super) tier: AtomicU32,
    /// Track total requests served.
    pub(super) total_requests: AtomicUsize,
    pub(super) requests_by_block: RequestsByBlock<AtomicUsize>,
    /// Track JSON-RPC batch packets forwarded to this backend.
    pub(super) backend_batch_requests: AtomicUsize,
    /// If the head block is too old, it is ignored.
    pub(super) max_head_block_age: Duration,
    /// Track request latency.
    /// request_ms_histogram is only inside an Option so that the "Default" derive works. it will always be set.
    pub(super) median_latency: Option<RollingQuantileLatency>,
    /// disconnect_watch is only inside an Option so that the "Default" derive works. it will always be set.
    /// todo!(qthis gets cloned a TON. probably too much. something seems wrong)
    pub(super) disconnect_watch: Option<watch::Sender<bool>>,
    /// if subscribed to pending transactions, transactions are sent through this channel to update a parent Web3App
    pub(super) pending_txid_firehose: Option<Arc<DedupedBroadcaster<TxHash>>>,
}

// All standard Parity trace methods require at least one argument. Probing
// with [] checks dispatch/parameter decoding without running an EVM trace.
pub(super) const TRACE_METHODS: [&str; 9] = [
    "trace_block",
    "trace_call",
    "trace_callMany",
    "trace_filter",
    "trace_get",
    "trace_rawTransaction",
    "trace_replayBlockTransactions",
    "trace_replayTransaction",
    "trace_transaction",
];

impl Web3Rpc {
    fn observe_health_check(&self, result: Web3ProxyResult<()>, now: Instant) -> bool {
        let mut last_report = self
            .health_reported_at
            .lock()
            .expect("health report lock poisoned");
        match result {
            Err(err) => {
                if last_report.is_none_or(|last| now.duration_since(last) >= HEALTH_REPORT_INTERVAL)
                {
                    *last_report = Some(now);
                    if self.backup {
                        warn!(?err, rpc = %self, "RPC backend health check failed");
                    } else {
                        error!(?err, rpc = %self, "RPC backend health check failed");
                    }
                } else {
                    debug!(?err, rpc = %self, "RPC backend health check still failing");
                }
                false
            }
            Ok(()) => {
                if last_report.take().is_some() {
                    info!(rpc = %self, "RPC backend health check recovered");
                }
                true
            }
        }
    }

    /// Connect to a web3 rpc
    // TODO: have this take a builder (which will have channels attached). or maybe just take the config and give the config public fields
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn(
        config: Web3RpcConfig,
        name: String,
        chain_id: u64,
        // optional because this is only used for http providers. websocket-only providers don't use it
        http_client: Option<reqwest::Client>,
        block_interval: Duration,
        block_map: BlocksByHashCache,
        block_number_map: BlocksByNumberCache,
        block_response_cache: BlockResponseCache,
        head_observation_publisher: Option<HeadObservationPublisher>,
        block_hydration: Option<Arc<BlockHydrationCoordinator>>,
        pending_txid_firehose: Option<Arc<DedupedBroadcaster<TxHash>>>,
        max_head_block_age: Duration,
        batch_peak_ewma_per_item: bool,
    ) -> anyhow::Result<(Arc<Web3Rpc>, Web3ProxyJoinHandle<()>)> {
        let created_at = Instant::now();

        let backup = config.backup;

        let block_data_limit: AtomicU64 = config.block_data_limit.into();
        let automatic_block_limit = (block_data_limit.load(atomic::Ordering::SeqCst) == 0)
            && head_observation_publisher.is_some();
        let log_data_limit: AtomicU64 = config.log_data_limit.into();
        let automatic_log_limit = (log_data_limit.load(atomic::Ordering::SeqCst) == 0)
            && head_observation_publisher.is_some();

        // have a sender for tracking hard limit anywhere. we use this in case we
        // and track on servers that have a configured hard limit
        let (hard_limit_until, _) = watch::channel(Instant::now());

        if config.ipc_path.is_none() && config.ws_url.is_none() && config.http_url.is_none() {
            return Err(anyhow!("one of ipc_path, ws_url, or http_url is required"));
        }

        if config.ipc_allowed_modules.is_some() && config.ipc_path.is_none() {
            return Err(anyhow!("ipc_allowed_modules requires ipc_path"));
        }
        if config.ipc_native_batches
            && (config.ipc_path.is_none()
                || config.max_backend_batch_items > DEFAULT_MAX_BACKEND_BATCH_ITEMS)
        {
            return Err(anyhow!(
                "ipc_native_batches requires IPC and at most {DEFAULT_MAX_BACKEND_BATCH_ITEMS} calls per packet"
            ));
        }
        if config.ws_native_batches
            && (config.ws_url.is_none()
                || config.ipc_path.is_some()
                || config.http_url.is_some()
                || config.max_backend_batch_items > DEFAULT_MAX_BACKEND_BATCH_ITEMS)
        {
            return Err(anyhow!(
                "ws_native_batches requires WebSocket-only queries and at most {DEFAULT_MAX_BACKEND_BATCH_ITEMS} calls per packet"
            ));
        }
        if !(1..=MAX_IPC_QUERY_CONNECTIONS).contains(&config.ipc_query_connections) {
            return Err(anyhow!(
                "ipc_query_connections must be between 1 and {MAX_IPC_QUERY_CONNECTIONS}"
            ));
        }
        if config.max_concurrent_requests == 0 {
            return Err(anyhow!("max_concurrent_requests must be greater than zero"));
        }
        if config.max_backend_batch_items == 0 {
            return Err(anyhow!("max_backend_batch_items must be greater than zero"));
        }
        let (head_block, _) = watch::channel(None);

        let spawn_peak_latency =
            || PeakEwmaLatency::spawn(Duration::from_secs(15), 50_000, Duration::from_secs(1));
        let peak_latency = spawn_peak_latency();
        let batch_peak_latency =
            (config.split_batch_peak_ewma || batch_peak_ewma_per_item).then(spawn_peak_latency);

        let median_request_latency = RollingQuantileLatency::spawn_median(1_000).await;

        let (http_url, http_client) = if let Some(http_url) = config.http_url {
            let http_url = http_url.parse::<Url>()?;
            // TODO: double-check not missing anything from connect_http()
            let http_client = http_client.unwrap_or_default();
            (Some(http_url), Some(http_client))
        } else {
            (None, None)
        };

        let ws_url = if let Some(ws_url) = config.ws_url {
            let ws_url = ws_url.parse::<Url>()?;

            Some(ws_url)
        } else {
            None
        };

        let (disconnect_watch, _) = watch::channel(false);

        // TODO: start optimistically?
        let healthy = false.into();

        let pending_txid_firehose = if config.subscribe_txs {
            // TODO: error if subscribe_txs but not pending_txid_firehose
            pending_txid_firehose
        } else {
            None
        };

        let new_rpc = Self {
            automatic_block_limit,
            automatic_log_limit,
            backup,
            block_data_limit,
            log_data_limit,
            block_interval,
            block_map: Some(block_map),
            block_number_map: Some(block_number_map),
            block_response_cache: Some(block_response_cache),
            chain_id,
            created_at: Some(created_at),
            display_name: config.display_name,
            hard_limit_until: Some(hard_limit_until),
            failover_until: Default::default(),
            head_block_sender: Some(head_block),
            http_url,
            http_client,
            ipc_path: config.ipc_path,
            ipc_query_connections: config.ipc_query_connections,
            ipc_native_batches: config.ipc_native_batches,
            ws_native_batches: config.ws_native_batches,
            ipc_allowed_modules: config.ipc_allowed_modules,
            max_head_block_age,
            name,
            peak_latency: Some(peak_latency),
            batch_peak_latency,
            batch_peak_ewma_per_item,
            request_permits: RequestPermits::new(
                config.max_concurrent_requests,
                config.max_backend_batch_items,
            ),
            median_latency: Some(median_request_latency),
            soft_limit: config.soft_limit,
            pending_txid_firehose,
            head_observation_publisher,
            block_hydration,
            ws_url,
            disconnect_watch: Some(disconnect_watch),
            healthy,
            ..Default::default()
        };

        let new_connection = Arc::new(new_rpc);

        // subscribe to new blocks and new transactions
        // subscribing starts the connection (with retries)
        let handle = {
            let new_connection = new_connection.clone();
            tokio::spawn(async move { new_connection.subscribe_with_reconnect().await })
        };

        Ok((new_connection, handle))
    }

    pub fn next_available(&self, now: Instant) -> Instant {
        if let Some(hard_limit_until) = self.hard_limit_until.as_ref() {
            let hard_limit_until = *hard_limit_until.borrow();

            hard_limit_until.max(now)
        } else {
            now
        }
    }

    /// sort by...
    /// - rate limit (ascending)
    /// - backups last
    /// - block number (descending)
    /// - tier (ascending)
    ///
    /// TODO: tests on this!
    /// TODO: should tier or block number take priority?
    /// TODO: should this return a struct that implements sorting traits?
    /// TODO: better return type!
    /// TODO: move this to consensus.rs?
    fn sort_on(
        &self,
        max_block: Option<U64>,
        start_instant: Instant,
    ) -> (Instant, bool, Reverse<U64>, u32) {
        let mut head_block = self
            .head_block_sender
            .as_ref()
            .and_then(|x| x.borrow().as_ref().map(|x| x.number()))
            .unwrap_or_default();

        if let Some(max_block) = max_block {
            head_block = head_block.min(max_block);
        }

        let tier = self.tier.load(atomic::Ordering::SeqCst);

        let backup = self.backup;

        let next_available = self.next_available(start_instant);

        (next_available, backup, Reverse(head_block), tier)
    }

    /// sort with `sort_on` and then on `weighted_peak_latency`
    /// This is useful when you care about latency over spreading the load
    /// For example, use this when selecting rpcs for balanced_rpcs
    /// TODO: move this to consensus.rs?
    /// TODO: better return type!
    pub fn sort_for_load_balancing_on(
        &self,
        max_block: Option<U64>,
        start_instant: Instant,
        batch_item: bool,
    ) -> ((Instant, bool, Reverse<U64>, u32), Duration) {
        let sort_on = self.sort_on(max_block, start_instant);
        let weighted_latency = self.weighted_peak_latency_for(batch_item);

        let x = (sort_on, weighted_latency);

        trace!("sort_for_load_balancing {}: {:?}", self, x);

        x
    }

    /// like sort_for_load_balancing, but shuffles tiers randomly instead of sorting by weighted_peak_latency
    /// This is useful when you care about spreading the load over latency.
    /// For example, use this when selecting rpcs for protected_rpcs
    /// TODO: move this to consensus.rs?
    /// TODO: better return type
    pub fn shuffle_for_load_balancing_on(
        &self,
        max_block: Option<U64>,
        rng: &mut TlsWyRand,
        start_instant: Instant,
    ) -> ((Instant, bool, Reverse<U64>, u32), u8) {
        let sort_on = self.sort_on(max_block, start_instant);

        let r = rng.generate::<u8>();

        (sort_on, r)
    }

    pub(super) fn peak_latency_for(&self, batch_item: bool) -> Option<&PeakEwmaLatency> {
        if batch_item {
            self.batch_peak_latency
                .as_ref()
                .or(self.peak_latency.as_ref())
        } else {
            self.peak_latency.as_ref()
        }
    }

    pub fn weighted_peak_latency(&self) -> Duration {
        self.weighted_peak_latency_for(false)
    }

    fn weighted_peak_latency_for(&self, batch_item: bool) -> Duration {
        let peak_latency = if let Some(peak_latency) = self.peak_latency_for(batch_item) {
            peak_latency.latency()
        } else {
            Duration::from_secs(1)
        };

        // TODO: what scaling?
        // TODO: figure out how many requests add what level of latency
        let request_scaling = 0.01;
        // TODO: what ordering?
        let active_requests =
            self.active_requests.load(atomic::Ordering::SeqCst) as f32 * request_scaling + 1.0;

        peak_latency.mul_f32(active_requests)
    }

    // TODO: would be great if rpcs exposed this. see https://github.com/ledgerwatch/erigon/issues/6391
    async fn check_block_data_limit(self: &Arc<Self>) -> anyhow::Result<Option<u64>> {
        if !self.automatic_block_limit {
            // TODO: is this a good thing to return?
            return Ok(None);
        }

        // TODO: check eth_syncing. if it is not false, return Ok(None)

        let mut limit = None;

        // TODO: binary search between 90k and max?
        // TODO: start at 0 or 1?
        let mut last = U256::MAX;
        // TODO: these should all be U256, not u64
        for block_data_limit in [0, 32, 64, 128, 256, 512, 1024, 90_000, u64::MAX] {
            let head_block_num = self
                .internal_request::<_, U256>(
                    "eth_blockNumber".into(),
                    &[(); 0],
                    // error here are expected, so keep the level low
                    Some(Level::DEBUG.into()),
                    Some(Duration::from_secs(5)),
                )
                .await
                .context("head_block_num error during check_block_data_limit")?;

            let maybe_archive_block =
                head_block_num.saturating_sub(U256::from_limbs([block_data_limit, 0, 0, 0]));

            if last == maybe_archive_block {
                // we already checked it. exit early
                break;
            }

            last = maybe_archive_block;

            trace!(
                "checking maybe_archive_block on {}: {}",
                self,
                maybe_archive_block
            );

            // TODO: wait for the handle BEFORE we check the current block number. it might be delayed too!
            // TODO: what should the request be?
            let archive_result: Result<Bytes, _> = self
                .internal_request(
                    "eth_getCode".into(),
                    &json!((
                        "0xdead00000000000000000000000000000000beef",
                        maybe_archive_block,
                    )),
                    // error here are expected, so keep the level low
                    Some(Level::TRACE.into()),
                    Some(Duration::from_secs(5)),
                )
                .await;

            trace!(
                "archive_result on {} for {} ({}): {:?}",
                self,
                block_data_limit,
                maybe_archive_block,
                archive_result
            );

            if archive_result.is_err() {
                break;
            }

            limit = Some(block_data_limit);
        }

        if let Some(limit) = limit {
            if limit == 0 {
                warn!("{} is unable to serve requests", self);
            }

            self.block_data_limit.store(limit, atomic::Ordering::SeqCst);
        }

        if limit == Some(u64::MAX) {
            info!("block data limit on {}: archive", self);
        } else {
            info!("block data limit on {}: {:?}", self, limit);
        }

        Ok(limit)
    }

    async fn check_log_data_limit(self: &Arc<Self>) -> anyhow::Result<Option<u64>> {
        if !self.automatic_log_limit {
            return Ok(None);
        }

        let head_block_num = self
            .internal_request::<_, U256>(
                "eth_blockNumber".into(),
                &[(); 0],
                Some(Level::DEBUG.into()),
                Some(Duration::from_secs(5)),
            )
            .await
            .context("head_block_num error during check_log_data_limit")?;
        let mut limit = None;
        let mut last = U256::MAX;

        for log_data_limit in [0, 32, 64, 128, 256, 512, 1024, 90_000, u64::MAX] {
            let maybe_historical_block =
                head_block_num.saturating_sub(U256::from_limbs([log_data_limit, 0, 0, 0]));

            if last == maybe_historical_block {
                break;
            }
            last = maybe_historical_block;

            let log_result: Result<Vec<OwnedLazyValue>, _> = self
                .internal_request(
                    "eth_getLogs".into(),
                    &json!([{
                        "fromBlock": maybe_historical_block,
                        "toBlock": maybe_historical_block,
                    }]),
                    Some(Level::TRACE.into()),
                    Some(Duration::from_secs(5)),
                )
                .await;

            trace!(
                rpc = %self,
                log_data_limit,
                block = %maybe_historical_block,
                ?log_result,
                "checked log data limit"
            );

            match log_result {
                Ok(_) => limit = Some(log_data_limit),
                Err(Web3ProxyError::LogHistoryRequired { .. }) => break,
                Err(error) => return Err(error.into()),
            }
        }

        if let Some(limit) = limit {
            self.log_data_limit.store(limit, atomic::Ordering::SeqCst);
        }

        if limit == Some(u64::MAX) {
            info!(rpc = %self, "log data limit is archive");
        } else {
            info!(rpc = %self, ?limit, "detected log data limit");
        }

        Ok(limit)
    }

    async fn probe_method_support<P: JsonRpcParams>(
        self: &Arc<Self>,
        method: &'static str,
        params: &P,
    ) -> Web3ProxyResult<bool> {
        let probe: Web3ProxyResult<OwnedLazyValue> = self
            .internal_request(
                method.into(),
                params,
                Some(Level::TRACE.into()),
                Some(Duration::from_secs(5)),
            )
            .await;
        match probe {
            Ok(_) => Ok(true),
            Err(Web3ProxyError::MethodNotFound(_)) => Ok(false),
            Err(Web3ProxyError::JsonRpcErrorData(error)) if error.code == -32601 => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn check_simulate_support(self: &Arc<Self>) -> anyhow::Result<bool> {
        let supports_simulate = self
            .probe_method_support(
                "eth_simulateV1",
                &json!([{
                    "blockStateCalls": [{
                        "calls": [{
                            "to": Address::ZERO,
                        }],
                    }],
                    "traceTransfers": false,
                    "validation": false,
                    "returnFullTransactions": false,
                }, "latest"]),
            )
            .await?;

        self.supports_simulate
            .store(supports_simulate, atomic::Ordering::SeqCst);
        info!(rpc = %self, supports_simulate, "detected eth_simulateV1 support");

        Ok(supports_simulate)
    }

    async fn check_trace_support(self: &Arc<Self>) -> Web3ProxyResult<()> {
        let mut support = HashMap::with_capacity(TRACE_METHODS.len());
        for method in TRACE_METHODS {
            let supported = match self.probe_method_support(method, &[(); 0]).await {
                Ok(supported) => supported,
                // The dispatcher recognized this method and rejected the missing
                // arguments. Other errors do not establish method support.
                Err(Web3ProxyError::JsonRpcErrorData(error)) if error.code == -32602 => true,
                Err(error) => return Err(error),
            };
            support.insert(method, supported);
        }
        // Publish a complete check. A transport failure must not publish a
        // partially checked set or turn an existing capability into a failure.
        info!(rpc = %self, ?support, "detected trace method support");
        *self
            .trace_method_support
            .write()
            .expect("RPC trace capability lock poisoned") = support;
        Ok(())
    }

    async fn probe_proof_history(self: &Arc<Self>) -> Web3ProxyResult<ProofHistory> {
        let head: U64 = self
            .internal_request(
                "eth_blockNumber".into(),
                &[(); 0],
                Some(Level::TRACE.into()),
                Some(Duration::from_secs(5)),
            )
            .await?;
        let mut confirmed_depth = 0;
        let head = head.to::<u64>();
        for depth in [0, 1, 16, 32, 64, 128, 256, 512, 1024, 90_000, u64::MAX] {
            let block = if depth == 0 {
                json!("latest")
            } else {
                json!(U64::from(head.saturating_sub(depth)))
            };
            let proof: Web3ProxyResult<EIP1186AccountProofResponse> = self
                .internal_request(
                    "eth_getProof".into(),
                    &json!([Address::ZERO, [], block]),
                    Some(Level::TRACE.into()),
                    Some(Duration::from_secs(5)),
                )
                .await;
            match proof {
                Ok(_) if depth > 0 && depth >= head => return Ok(ProofHistory::Depth(u64::MAX)),
                Ok(_) => confirmed_depth = depth,
                Err(Web3ProxyError::MethodNotFound(_)) => return Ok(ProofHistory::Unsupported),
                Err(Web3ProxyError::ArchiveRequired { .. }) if depth > 0 => break,
                Err(error) => return Err(error),
            }
        }
        Ok(ProofHistory::Depth(confirmed_depth))
    }

    fn proof_history(&self) -> ProofHistory {
        *self
            .proof_history
            .read()
            .expect("RPC proof history lock poisoned")
    }

    /// TODO: this might be too simple. different nodes can prune differently. its possible we will have a block range
    pub fn block_data_limit(&self) -> U64 {
        U64::from_limbs([self.block_data_limit.load(atomic::Ordering::SeqCst)])
    }

    pub fn log_data_limit(&self) -> U64 {
        U64::from_limbs([self.log_data_limit.load(atomic::Ordering::SeqCst)])
    }

    fn health_status(&self, provider_health_check_passed: bool) -> bool {
        provider_health_check_passed && self.block_data_limit.load(atomic::Ordering::SeqCst) > 0
    }

    /// TODO: get rid of this now that consensus rpcs does it
    pub fn has_block_data(&self, needed_block_num: U64) -> bool {
        let limit = self.block_data_limit();
        // A finite window includes the head. Leave its oldest boundary out of
        // scheduling; another head can still prune state after selection.
        let safe_limit = if limit == U64::MAX {
            limit
        } else {
            limit.saturating_sub(U64::from(1))
        };
        self.has_data_with_limit(needed_block_num, safe_limit)
    }

    pub fn has_log_data(&self, needed_block_num: U64) -> bool {
        self.has_data_with_limit(needed_block_num, self.log_data_limit())
    }

    pub fn has_data_for_request(&self, request: &ValidatedRequest, needed_block_num: U64) -> bool {
        if request.inner.method() == "eth_getProof" {
            match self.proof_history() {
                ProofHistory::Depth(depth) => {
                    self.has_data_with_limit(needed_block_num, U64::from(depth))
                }
                ProofHistory::Unsupported => false,
                ProofHistory::Unchecked => self.has_block_data(needed_block_num),
            }
        } else if request.requires_log_history() {
            self.has_log_data(needed_block_num)
        } else {
            self.has_block_data(needed_block_num)
        }
    }

    pub(super) fn supports_request(&self, request: &ValidatedRequest) -> bool {
        if request.inner.method() == "eth_getProof" {
            return !matches!(self.proof_history(), ProofHistory::Unsupported);
        }
        (!request.requires_simulate() || self.supports_simulate.load(atomic::Ordering::SeqCst))
            && self
                .trace_method_support
                .read()
                .expect("RPC trace capability lock poisoned")
                .get(request.inner.method())
                .copied()
                .unwrap_or(true)
    }

    fn has_data_with_limit(&self, needed_block_num: U64, data_limit: U64) -> bool {
        if let Some(head_block_sender) = self.head_block_sender.as_ref() {
            // TODO: this needs a max of our overall head block number
            let head_block_num = match head_block_sender.borrow().as_ref() {
                None => return false,
                Some(x) => x.number(),
            };

            // this rpc doesn't have that block yet. still syncing
            if needed_block_num > head_block_num {
                trace!(
                    "{} has head {} but needs {}",
                    self,
                    head_block_num,
                    needed_block_num,
                );
                return false;
            }

            // if this is a pruning node, we might not actually have the block
            let oldest_block_num = head_block_num.saturating_sub(data_limit);

            if needed_block_num < oldest_block_num {
                trace!(
                    "{} needs {} but the oldest available is {}",
                    self,
                    needed_block_num,
                    oldest_block_num
                );
                return false;
            }
            true
        } else {
            // do we want true or false here? false is accurate, but it stops the proxy from sending any requests so I think we want to lie
            true
        }
    }

    /// query the web3 provider to confirm it is on the expected chain with the expected data available
    /// TODO: this currently checks only the http if both http and ws are set. it should check both and make sure they match
    async fn check_provider(self: &Arc<Self>) -> Web3ProxyResult<()> {
        // TODO: different handlers for backup vs primary
        let error_handler = Some(Level::TRACE.into());

        // TODO: make this configurable. voltaire bundler uses web3_bundlerVersion
        match self
            .internal_request::<_, String>(
                "web3_clientVersion".into(),
                &(),
                error_handler,
                Some(Duration::from_secs(5)),
            )
            .await
        {
            Ok(client_version) => {
                // this is a sync lock, but we only keep it open for a short time
                // TODO: something more friendly to async that also works with serde's Serialize
                let mut lock = self
                    .client_version
                    .write()
                    .expect("RPC client version lock poisoned");

                *lock = Some(client_version);
            }
            Err(err) => {
                let mut lock = self
                    .client_version
                    .write()
                    .expect("RPC client version lock poisoned");

                *lock = Some(format!("error: {}", err));

                error!(?err, "failed fetching client version of {}", self);
            }
        }

        // check the server's chain_id here
        // TODO: some public rpcs (on bsc and fantom) do not return an id and so this ends up being an error
        // TODO: what should the timeout be? should there be a request timeout?
        // trace!("waiting on chain id for {}", self);
        let found_chain_id: U64 = self
            .internal_request(
                "eth_chainId".into(),
                &[(); 0],
                error_handler,
                Some(Duration::from_secs(5)),
            )
            .await?;

        trace!("found_chain_id: {:#?}", found_chain_id);

        if self.chain_id != found_chain_id.to::<u64>() {
            return Err(anyhow::anyhow!(
                "incorrect chain id! Config has {}, but RPC has {}",
                self.chain_id,
                found_chain_id
            )
            .context(format!("failed @ {}", self))
            .into());
        }

        self.check_simulate_support().await.context(format!(
            "unable to check eth_simulateV1 support of {}",
            self
        ))?;

        self.check_trace_support()
            .await
            .web3_context("unable to check trace method support")?;

        // TODO: only do this for balanced_rpcs. this errors on 4337 rpcs
        self.check_block_data_limit()
            .await
            .context(format!("unable to check_block_data_limit of {}", self))?;
        self.check_log_data_limit()
            .await
            .context(format!("unable to check_log_data_limit of {}", self))?;

        if self.head_observation_publisher.is_some() {
            match self.probe_proof_history().await {
                Ok(history) => {
                    info!(rpc = %self, ?history, "detected eth_getProof history");
                    *self
                        .proof_history
                        .write()
                        .expect("RPC proof history lock poisoned") = history;
                }
                Err(error) => {
                    warn!(rpc = %self, ?error, "unable to determine eth_getProof history")
                }
            }
        }

        info!("successfully connected to {}", self);

        Ok(())
    }

    pub(crate) async fn send_head_block_result(
        self: &Arc<Self>,
        new_head_block: Web3ProxyResult<Option<ArcHeader>>,
    ) -> Web3ProxyResult<()> {
        let head_block_sender = self
            .head_block_sender
            .as_ref()
            .expect("head_block_sender is always set");
        let mut observation_sent = false;

        let new_head_block = match new_head_block {
            Ok(x) => {
                let x = x.map(BlockHeader::new);

                match x {
                    None => {
                        if head_block_sender.borrow().is_none() {
                            // we previously sent a None. return early
                            return Ok(());
                        }

                        let age = self.created_at.unwrap().elapsed().as_millis();

                        trace!("clearing head block on {} ({}ms old)!", self, age);

                        // TODO: clear self.block_data_limit?

                        // send an empty block to take this server out of rotation
                        None
                    }
                    Some(new_head_block) => {
                        let new_hash = *new_head_block.hash();

                        if let Some(head_observation_publisher) = &self.head_observation_publisher {
                            head_observation_publisher
                                .publish(Some(new_head_block.clone()), self.clone())
                                .context("head observation publisher failed sending")?;
                            observation_sent = true;
                        }

                        if let Some(block_hydration) = &self.block_hydration {
                            block_hydration.announce(self.clone(), new_hash).await;
                        }

                        // if we already have this block saved, set new_head_block to that arc. otherwise store this copy
                        let new_head_block = self
                            .block_map
                            .as_ref()
                            .unwrap()
                            .get_with(new_hash, async move { new_head_block })
                            .await;

                        // we are synced! yey!

                        Some(new_head_block)
                    }
                }
            }
            Err(err) => {
                warn!(?err, "unable to get block from {}", self);

                // send an empty block to take this server out of rotation
                head_block_sender.send_replace(None);

                // TODO: clear self.block_data_limit?

                None
            }
        };

        if observation_sent {
            return Ok(());
        }

        if let Some(head_observation_publisher) = &self.head_observation_publisher {
            // tell web3rpcs about this rpc having this block
            // web3rpcs will do `self.head_block_sender.send_replace(new_head_block)`
            head_observation_publisher
                .publish(new_head_block.clone(), self.clone())
                .context("head observation publisher failed sending")?;
        } else {
            head_block_sender.send_replace(new_head_block.clone());
        }

        Ok(())
    }

    pub(super) async fn invalidate_uncle_headers_if_canonical(&self, block: &CachedBlockResponse) {
        let (Some(block_map), Some(block_number_map)) = (&self.block_map, &self.block_number_map)
        else {
            return;
        };

        if block_number_map.get(&block.block_number()).await != Some(block.block_hash()) {
            return;
        }

        for uncle_hash in block.uncle_hashes() {
            block_map.invalidate(uncle_hash).await;
        }
    }

    async fn cache_hashes_block_response(&self, result: Arc<OwnedLazyValue>) {
        let Some(cache) = &self.block_response_cache else {
            return;
        };

        match CachedBlockResponse::from_hashes(result) {
            Ok(block) => {
                cache
                    .insert(
                        BlockResponseCacheKey::new(block.block_hash(), false),
                        block.clone(),
                    )
                    .await;
                self.invalidate_uncle_headers_if_canonical(&block).await;
            }
            Err(err) => {
                debug!(?err, "not caching malformed hash-only block from {}", self);
            }
        }
    }

    pub(super) async fn fetch_full_block(
        self: &Arc<Self>,
        block_hash: B256,
    ) -> Web3ProxyResult<(CachedBlockResponse, CachedBlockResponse)> {
        let mut stage = crate::perf::Stage::new(
            crate::perf::background_sample(),
            "block_hydration",
            &self.name,
        );
        let result = self
            .internal_request::<_, Option<Arc<OwnedLazyValue>>>(
                "eth_getBlockByHash".into(),
                &(block_hash, true),
                None,
                Some(Duration::from_secs(5)),
            )
            .await?
            .ok_or_else(|| Web3ProxyError::BadResponse("hydrated block result was null".into()))?;
        let blocks = CachedBlockResponse::from_full(result, block_hash)?;
        stage.finish();
        Ok(blocks)
    }

    async fn latest_block_header(
        self: &Arc<Self>,
        error_handler: Option<RequestErrorHandler>,
    ) -> Web3ProxyResult<Option<ArcHeader>> {
        let result = self
            .internal_request::<_, Option<Arc<OwnedLazyValue>>>(
                "eth_getBlockByNumber".into(),
                &("latest", false),
                error_handler,
                Some(Duration::from_secs(5)),
            )
            .await?;

        let Some(result) = result else {
            return Ok(None);
        };
        let block: Block = sonic_rs::from_str(
            &sonic_rs::to_string(&result).expect("latest block result must serialize"),
        )?;
        self.cache_hashes_block_response(result).await;

        Ok(Some(Arc::new(block.header)))
    }

    #[inline(always)]
    fn should_disconnect(&self) -> bool {
        *self.disconnect_watch.as_ref().unwrap().borrow()
    }

    async fn check_health(
        self: &Arc<Self>,
        detailed_healthcheck: bool,
        error_handler: Option<RequestErrorHandler>,
    ) -> Web3ProxyResult<()> {
        let head_block = self.head_block_sender.as_ref().unwrap().borrow().clone();

        if let Some(head_block) = head_block {
            if head_block.age() > self.max_head_block_age {
                // TODO: if the server is expected to be syncing, make a way to quiet this error
                return Err(Web3ProxyError::OldHead(self.clone(), head_block));
            }

            if detailed_healthcheck {
                let block_number = head_block.number();
                let probe_address = "0xdead00000000000000000000000000000000beef"
                    .parse::<Address>()
                    .expect("fixed health-check address must be valid");

                let _code = self
                    .internal_request::<_, Option<Bytes>>(
                        "eth_getCode".into(),
                        &(probe_address, block_number),
                        error_handler,
                        Some(Duration::from_secs(5)),
                    )
                    .await?;
            }
        } else {
            // TODO: if head block is none for too long, give an error
        }

        // Head subscriptions can remain healthy while the HTTP request path fails.
        // Use the normal transport and request deadline so health and recovery
        // reflect the path used to serve clients, including HTTP-only backends.
        let _: U64 = self
            .internal_request(
                "eth_blockNumber".into(),
                &(),
                error_handler,
                Some(Duration::from_secs(5)),
            )
            .await?;

        Ok(())
    }

    /// TODO: this needs to be a subscribe_with_reconnect that does a retry with jitter and exponential backoff
    async fn subscribe_with_reconnect(self: Arc<Self>) -> Web3ProxyResult<()> {
        loop {
            match self.clone().subscribe().await {
                Err(err) => {
                    if self.should_disconnect() {
                        break;
                    }

                    warn!(?err, "subscribe err on {}", self);
                }
                _ => {
                    if self.should_disconnect() {
                        break;
                    }
                }
            }

            // TODO: exponential backoff with jitter
            if self.backup {
                debug!("reconnecting to {} in 10 seconds", self);
            } else {
                info!("reconnecting to {} in 10 seconds", self);
            }
            sleep(Duration::from_secs(10)).await;
        }

        Ok(())
    }

    /// subscribe to blocks and transactions
    /// This should only exit when the program is exiting.
    /// TODO: should more of these args be on self? chain_id for sure
    async fn subscribe(self: Arc<Self>) -> Web3ProxyResult<()> {
        let error_handler = if self.backup {
            Some(RequestErrorHandler::DebugLevel)
        } else {
            // TODO: info level?
            Some(RequestErrorHandler::InfoLevel)
        };

        if self.should_disconnect() {
            return Ok(());
        }

        if let Some(path) = self.ipc_path.clone() {
            self.ipc_provider.store(Some(Arc::new(
                connect_ipc_pool(path, self.ipc_query_connections, self.ipc_native_batches).await?,
            )));
        } else if let Some(url) = self.ws_url.clone() {
            trace!("starting websocket provider on {}", self);

            // A WebSocket-only backend carries complete RPC replies as well as
            // heads. Head-only consumers retain the existing frame budget.
            if self.http_url.is_none() {
                let pool = Arc::new(connect_query_ws_pool(url, self.ws_native_batches).await?);
                self.ws_provider.store(Some(pool.subscription()));
                self.ws_query_pool.store(Some(pool));
            } else {
                self.ws_provider
                    .store(Some(Arc::new(connect_ws(url).await?)));
            }
        }

        if self.should_disconnect() {
            return Ok(());
        }

        trace!("starting subscriptions on {}", self);

        if let Err(err) = self
            .check_provider()
            .await
            .web3_context("failed check_provider")
        {
            self.healthy.store(false, atomic::Ordering::SeqCst);
            return Err(err);
        }

        let mut futures = Vec::new();
        let mut abort_handles = vec![];

        // health check that runs if there haven't been any recent requests
        let health_handle = if self.head_observation_publisher.is_some() {
            // TODO: move this into a proper function
            let rpc = self.clone();

            // TODO: how often? different depending on the chain?
            // TODO: reset this timeout when a new block is seen? we need to keep median_request_latency updated though
            let health_sleep_seconds = 10;
            let block_data_limit_refresh_interval = Duration::from_secs(60);

            let initial_check = self.observe_health_check(
                self.check_health(false, error_handler).await,
                Instant::now(),
            );
            self.healthy
                .store(self.health_status(initial_check), atomic::Ordering::SeqCst);

            // health check loop
            let f = async move {
                // // TODO: benchmark this and lock contention
                // let mut old_total_requests = 0;
                // let mut new_total_requests;
                let mut block_data_limit_refresh_at =
                    Instant::now() + block_data_limit_refresh_interval;
                let mut log_data_limit_refresh_at = block_data_limit_refresh_at;

                // errors here should not cause the loop to exit! only mark unhealthy
                loop {
                    if rpc.should_disconnect() {
                        break;
                    }

                    // new_total_requests = rpc.total_requests.load(atomic::Ordering::Relaxed);

                    // let detailed_healthcheck = new_total_requests - old_total_requests < 5;

                    // TODO: i think there is an erigon bug when fetching transactions from a fresh block. disable detailed health checks for now
                    let detailed_healthcheck = false;

                    // TODO: if this fails too many times, reset the connection
                    let provider_health_check_passed = rpc.observe_health_check(
                        rpc.check_health(detailed_healthcheck, error_handler).await,
                        Instant::now(),
                    );

                    if rpc.automatic_block_limit
                        && rpc.block_data_limit.load(atomic::Ordering::SeqCst) == 0
                        && Instant::now() >= block_data_limit_refresh_at
                    {
                        if let Err(err) = rpc.check_block_data_limit().await {
                            warn!(?err, "unable to refresh block data limit on {}", rpc);
                        }

                        block_data_limit_refresh_at =
                            Instant::now() + block_data_limit_refresh_interval;
                    }

                    if rpc.automatic_log_limit
                        && rpc.log_data_limit.load(atomic::Ordering::SeqCst) == 0
                        && Instant::now() >= log_data_limit_refresh_at
                    {
                        if let Err(err) = rpc.check_log_data_limit().await {
                            warn!(?err, "unable to refresh log data limit on {}", rpc);
                        }

                        log_data_limit_refresh_at =
                            Instant::now() + block_data_limit_refresh_interval;
                    }

                    rpc.healthy.store(
                        rpc.health_status(provider_health_check_passed),
                        atomic::Ordering::SeqCst,
                    );

                    // TODO: should we count the requests done inside this health check
                    // old_total_requests = new_total_requests;

                    sleep(Duration::from_secs(health_sleep_seconds)).await;
                }

                Ok(())
            };

            tokio::spawn(f)
        } else {
            let rpc = self.clone();
            let health_sleep_seconds = 60;

            let f = async move {
                // errors here should not cause the loop to exit! only mark unhealthy
                loop {
                    if rpc.should_disconnect() {
                        break;
                    }

                    // TODO: if this fails too many times, reset the connection
                    let passed =
                        rpc.observe_health_check(rpc.check_provider().await, Instant::now());
                    rpc.healthy.store(passed, atomic::Ordering::SeqCst);

                    sleep(Duration::from_secs(health_sleep_seconds)).await;
                }

                Ok(())
            };

            tokio::spawn(f)
        };

        abort_handles.push(health_handle.abort_handle());
        futures.push(health_handle);

        // Retire this logical backend generation when any query or subscription
        // service exhausts Alloy's reconnects.
        if let Some(pool) = self
            .ipc_provider
            .load_full()
            .or_else(|| self.ws_query_pool.load_full())
        {
            let monitor = tokio::spawn(async move { pool.wait_closed().await });
            abort_handles.push(monitor.abort_handle());
            futures.push(monitor);
        }

        // subscribe to new heads
        if self.head_observation_publisher.is_some() {
            let clone = self.clone();

            let f = async move { clone.subscribe_new_heads().await };

            let h = tokio::spawn(f);
            let a = h.abort_handle();

            futures.push(h);
            abort_handles.push(a);
        }

        // subscribe to new transactions
        if self.pending_txid_firehose.is_some()
            && (self.ipc_provider.load().is_some() || self.ws_provider.load().is_some())
        {
            let clone = self.clone();

            let f = async move {
                let app = globals::APP.get().unwrap();
                let permit = app.tx_subscriptions.acquire().await?;

                let result = clone.subscribe_new_transactions().await;

                std::mem::drop(permit);

                result
            };

            // TODO: this is waking itself alot
            let h = tokio::spawn(f);
            let a = h.abort_handle();

            futures.push(h);
            abort_handles.push(a);
        }

        // exit if any of the futures exit
        let (first_exit, _, _) = select_all(futures).await;

        // mark unhealthy
        self.healthy.store(false, atomic::Ordering::SeqCst);

        debug!(?first_exit, "subscriptions on {} exited", self);

        // clear the head block
        self.send_head_block_result(Ok(None)).await?;

        // stop the other futures
        for a in abort_handles {
            a.abort();
        }

        self.ws_provider.store(None);
        self.ws_query_pool.store(None);
        self.ipc_provider.store(None);

        Ok(())
    }

    async fn subscribe_new_transactions(self: &Arc<Self>) -> Web3ProxyResult<()> {
        trace!("subscribing to new transactions on {}", self);

        let pending_txid_firehose = self.pending_txid_firehose.as_ref().unwrap();

        if let Some(provider) = self
            .ipc_provider
            .load_full()
            .map(|pool| pool.subscription())
            .or_else(|| self.ws_provider.load_full())
        {
            // todo: move subscribe_blocks onto the request handle instead of having a seperate wait_for_throttle
            self.wait_for_throttle(Instant::now() + Duration::from_secs(5))
                .await?;

            // TODO: only subscribe if a user has subscribed
            let subscription = provider.subscribe_pending_transactions().await?;
            let mut pending_txs_sub = subscription.into_stream();

            while let Some(x) = pending_txs_sub.next().await {
                pending_txid_firehose.send(x).await;
            }
        } else {
            // Pending subscriptions require an IPC or WebSocket provider.
            // TODO: what should we do here?
            unimplemented!()
        }

        Ok(())
    }

    /// Subscribe to new block headers.
    async fn subscribe_new_heads(self: &Arc<Self>) -> Web3ProxyResult<()> {
        info!("subscribing to new heads on {}", self);

        let error_handler = if self.backup {
            Some(Level::DEBUG.into())
        } else {
            Some(Level::ERROR.into())
        };

        if let Some(provider) = self
            .ipc_provider
            .load_full()
            .map(|pool| pool.subscription())
            .or_else(|| self.ws_provider.load_full())
        {
            self.wait_for_throttle(Instant::now() + Duration::from_secs(5))
                .await?;

            let subscription = provider.subscribe_blocks().await?;
            let mut headers = subscription.into_stream();

            // query the block once since the subscription doesn't send the current block
            // there is a very small race condition here where the stream could send us a new block right now
            // but sending the same block twice won't break anything
            let latest_header = self.latest_block_header(error_handler).await;
            self.send_head_block_result(latest_header).await?;

            while let Some(header) = headers.next().await {
                let header = Ok(Some(Arc::new(header)));

                self.send_head_block_result(header).await?;
            }
        } else if self.http_client.is_some() {
            // there is a "watch_blocks" function, but a lot of public nodes (including ones using web3_proxy) do not support the necessary rpc endpoints
            // TODO: is 1/2 the block time okay?
            let mut i = interval(self.block_interval / 2);
            i.set_missed_tick_behavior(MissedTickBehavior::Delay);

            loop {
                let header_result = self.latest_block_header(error_handler).await;
                self.send_head_block_result(header_result).await?;

                // TODO: should this select be at the start or end of the loop?
                i.tick().await;
            }
        } else {
            return Err(anyhow!("no ws or http provider!").into());
        }

        // clear the head block. this might not be needed, but it won't hurt
        self.send_head_block_result(Ok(None)).await?;

        if self.should_disconnect() {
            trace!(%self, "new heads subscription exited");
            Ok(())
        } else {
            Err(anyhow!("new_heads subscription exited. reconnect needed").into())
        }
    }

    pub async fn wait_for_request_handle(
        self: &Arc<Self>,
        web3_request: &Arc<ValidatedRequest>,
        error_handler: Option<RequestErrorHandler>,
        allow_unhealthy: bool,
    ) -> Web3ProxyResult<OpenRequestHandle> {
        let mut found_backend = !web3_request.backend_rpcs_used().is_empty();
        loop {
            let deadline = if found_backend {
                web3_request.expire_at()
            } else {
                web3_request.connect_timeout_at()
            };
            if web3_request.expired() {
                return Err(Web3ProxyError::Timeout(None));
            }
            match self
                .try_request_handle(web3_request, error_handler, allow_unhealthy)
                .await?
            {
                OpenRequestResult::Handle(handle) => return Ok(handle),
                OpenRequestResult::Busy(wait) => {
                    found_backend = true;
                    let handle = tokio::time::timeout_at(web3_request.expire_at(), wait).await??;
                    if self.can_submit(web3_request, allow_unhealthy) {
                        return Ok(handle);
                    }
                    drop(handle);
                }
                OpenRequestResult::RetryAt(retry_at) => {
                    if Instant::now() >= deadline {
                        return Err(Web3ProxyError::Timeout(None));
                    }
                    sleep_until(retry_at.min(deadline)).await;
                }
                OpenRequestResult::Lagged(wait) => {
                    tokio::time::timeout_at(deadline, wait).await??;
                }
                OpenRequestResult::Failed => return Err(Web3ProxyError::NoServersSynced),
            }
        }
    }

    async fn wait_for_throttle(self: &Arc<Self>, wait_until: Instant) -> Web3ProxyResult<()> {
        let now = Instant::now();
        let retry_at = self.next_available(now);
        if retry_at > wait_until {
            return Err(Web3ProxyError::Timeout(None));
        }

        if retry_at > now {
            sleep_until(retry_at).await;
        }

        Ok(())
    }

    pub(super) fn supports_pubsub_batch(&self) -> bool {
        self.ipc_native_batches || self.ws_native_batches
    }

    pub(crate) fn supports_batch(&self) -> bool {
        self.supports_pubsub_batch()
            || (self.ipc_path.is_none() && self.http_client.is_some() && self.http_url.is_some())
    }

    pub(super) fn can_serve_request(&self, request: &ValidatedRequest) -> bool {
        self.supports_request(request)
            && self.healthy.load(atomic::Ordering::SeqCst)
            && (self.head_observation_publisher.is_none()
                || [request.min_block_needed(), request.max_block_needed()]
                    .into_iter()
                    .flatten()
                    .all(|block| self.has_data_for_request(request, block)))
    }

    pub(super) fn failover_retry_at(&self, now: Instant) -> Option<Instant> {
        if self.next_available(now) <= now {
            return None;
        }
        self.failover_until
            .lock()
            .expect("failover cooldown lock poisoned")
            .filter(|until| *until > now)
    }

    /// Recheck mutable backend state while holding the reserved slot.
    pub(crate) fn can_submit(&self, request: &ValidatedRequest, allow_unhealthy: bool) -> bool {
        let now = Instant::now();
        self.next_available(now) <= now && (allow_unhealthy || self.can_serve_request(request))
    }

    pub async fn try_request_handle(
        self: &Arc<Self>,
        web3_request: &Arc<ValidatedRequest>,
        error_handler: Option<RequestErrorHandler>,
        allow_unhealthy: bool,
    ) -> Web3ProxyResult<OpenRequestResult> {
        // TODO: if websocket is reconnecting, return an error?

        if !allow_unhealthy {
            if !self.supports_request(web3_request) {
                return Ok(OpenRequestResult::Failed);
            }

            if !(self.healthy.load(atomic::Ordering::SeqCst)) {
                return Ok(OpenRequestResult::RetryAt(
                    self.next_available(Instant::now() + Duration::from_secs(1)),
                ));
            }

            if self.head_observation_publisher.is_some() {
                // make sure this rpc has the oldest block that this request needs
                if let Some(block_needed) = web3_request.min_block_needed() {
                    if !self.has_data_for_request(web3_request, block_needed) {
                        trace!(%web3_request, %block_needed, "{} cannot serve this request. Missing min block", self);
                        return Ok(OpenRequestResult::Failed);
                    }
                }

                // make sure this rpc has the newest block that this request needs
                if let Some(block_needed) = web3_request.max_block_needed() {
                    if !self.has_data_for_request(web3_request, block_needed) {
                        trace!(%web3_request, %block_needed, "{} cannot serve this request. Missing max block", self);

                        let rpc = self.clone();
                        let connect_timeout_at = if web3_request.backend_rpcs_used().is_empty() {
                            web3_request.connect_timeout_at()
                        } else {
                            web3_request.expire_at()
                        };

                        let mut head_block_receiver =
                            self.head_block_sender.as_ref().unwrap().subscribe();

                        // if head_block is far behind block_needed, return now
                        // TODO: future block limit from the config
                        if let Some(head_block) = head_block_receiver.borrow_and_update().as_ref() {
                            let head_block_number = head_block.number();

                            if head_block_number >= block_needed {
                                return Ok(OpenRequestResult::Failed);
                            }

                            if head_block_number + U64::from(5) < block_needed {
                                return Err(Web3ProxyError::FarFutureBlock {
                                    head: Some(head_block_number),
                                    requested: block_needed,
                                });
                            }
                        } else {
                            return Ok(OpenRequestResult::Failed);
                        }

                        // create a future that resolves once this rpc can serve this request
                        // TODO: i don't love this future. think about it more
                        let synced_f = async move {
                            loop {
                                select! {
                                    _ = head_block_receiver.changed() => {
                                        let head_block = head_block_receiver.borrow_and_update();

                                        if let Some(head_block_number) = head_block.as_ref().map(|x| x.number()) {
                                            if head_block_number >= block_needed {
                                                trace!("the block we needed has arrived!");
                                                return Ok(rpc);
                                            }
                                        } else {
                                            // TODO: what should we do? this server has no blocks at all. we can wait, but i think exiting now is best
                                            error!("no head block during try_request_handle on {}", rpc);
                                            break;
                                        }
                                    }
                                    _ = sleep_until(connect_timeout_at) => {
                                        error!("connection timeout on {}", rpc);
                                        break;
                                    }
                                }
                            }

                            if let Some(head_block_number) = head_block_receiver
                                .borrow_and_update()
                                .as_ref()
                                .map(|x| x.number())
                            {
                                Err(Web3ProxyError::FarFutureBlock {
                                    head: Some(head_block_number),
                                    requested: block_needed,
                                })
                            } else {
                                Err(Web3ProxyError::FarFutureBlock {
                                    head: None,
                                    requested: block_needed,
                                })
                            }
                        };

                        return Ok(OpenRequestResult::Lagged(Box::pin(synced_f)));
                    }
                }
            }
        }

        let now = Instant::now();
        let retry_at = self.next_available(now);
        if retry_at > now {
            return Ok(OpenRequestResult::RetryAt(retry_at));
        }

        match self.request_permits.try_acquire() {
            Ok(permit) => Ok(OpenRequestHandle::new(
                web3_request.clone(),
                self.clone(),
                error_handler,
                allow_unhealthy,
                permit,
            )
            .into()),
            Err(TryAcquireError::NoPermits) => {
                let rpc = self.clone();
                let request = web3_request.clone();
                Ok(OpenRequestResult::Busy(Box::pin(async move {
                    let mut timing =
                        crate::perf::Stage::new(request.perf_sample, "capacity_wait", &rpc.name);
                    let permit = rpc.request_permits.acquire().await?;
                    timing.finish();
                    drop(timing);
                    Ok(OpenRequestHandle::new(
                        request,
                        rpc,
                        error_handler,
                        allow_unhealthy,
                        permit,
                    ))
                })))
            }
            Err(TryAcquireError::Closed) => Ok(OpenRequestResult::Failed),
        }
    }

    pub async fn internal_request<P: JsonRpcParams, R: JsonRpcResultData>(
        self: &Arc<Self>,
        method: Cow<'static, str>,
        params: &P,
        error_handler: Option<RequestErrorHandler>,
        max_wait: Option<Duration>,
    ) -> Web3ProxyResult<R> {
        // TODO: should this be the app, or this RPC's head block? i think we want None so that "latest" gets left alone
        let head_block = None;

        let web3_request =
            ValidatedRequest::new_internal(method, params, head_block, max_wait).await?;

        // TODO: if we are inside the health checks and we aren't healthy yet. we need some sort of flag to force try_handle to not error

        let response = self
            .authorized_request(&web3_request, error_handler, true)
            .await;

        match &response {
            Ok(x) => {
                // TODO: this is not efficient :(
                let x = json!(x);
                web3_request.set_response(&x)
            }
            Err(e) => web3_request.set_error_response(e),
        }

        response
    }

    pub async fn authorized_request<R: JsonRpcResultData>(
        self: &Arc<Self>,
        web3_request: &Arc<ValidatedRequest>,
        error_handler: Option<RequestErrorHandler>,
        allow_unhealthy: bool,
    ) -> Web3ProxyResult<R> {
        let handle = self
            .wait_for_request_handle(web3_request, error_handler, allow_unhealthy)
            .await?;

        let response = handle.request().await?;
        let parsed = response.parsed().await?;
        match parsed.payload {
            jsonrpc::ResponsePayload::Success { result } => Ok(result),
            jsonrpc::ResponsePayload::Error { error } => Err(error.into()),
        }
    }
}

impl Hash for Web3Rpc {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // do not include automatic block limit because it can change
        // do not include tier because it can change

        self.backup.hash(state);
        self.created_at.hash(state);
        self.display_name.hash(state);
        self.name.hash(state);

        self.http_url.hash(state);
        self.ws_url.hash(state);

        // TODO: don't include soft_limit if we change them to be dynamic
        self.soft_limit.hash(state);
    }
}

impl Eq for Web3Rpc {}

impl Ord for Web3Rpc {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.name.cmp(&other.name)
    }
}

impl PartialOrd for Web3Rpc {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Web3Rpc {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Serialize for Web3Rpc {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut state = serializer.serialize_struct("Web3Rpc", 26)?;

        // the url is excluded because it likely includes private information. just show the name that we use in keys
        state.serialize_field("name", &self.name)?;
        state.serialize_field(
            "ipc_pool_size",
            &self
                .ipc_provider
                .load()
                .as_ref()
                .map_or(0, |pool| pool.size()),
        )?;
        state.serialize_field(
            "ipc_subscription_connections",
            &usize::from(self.ipc_provider.load().is_some()),
        )?;
        state.serialize_field(
            "ws_query_pool_size",
            &self
                .ws_query_pool
                .load()
                .as_ref()
                .map_or(0, |pool| pool.size()),
        )?;
        state.serialize_field(
            "ws_subscription_connections",
            &usize::from(self.ws_provider.load().is_some()),
        )?;
        state.serialize_field(
            "ipc_query_inflight",
            &self
                .ipc_provider
                .load()
                .as_ref()
                .map(|pool| pool.in_flight()),
        )?;
        state.serialize_field(
            "ws_query_inflight",
            &self
                .ws_query_pool
                .load()
                .as_ref()
                .map(|pool| pool.in_flight()),
        )?;
        // a longer name for display to users
        state.serialize_field("display_name", &self.display_name)?;

        state.serialize_field("backup", &self.backup)?;

        state.serialize_field(
            "web3_clientVersion",
            &self
                .client_version
                .read()
                .expect("RPC client version lock poisoned")
                .as_ref(),
        )?;

        match self.block_data_limit.load(atomic::Ordering::SeqCst) {
            u64::MAX => {
                state.serialize_field("block_data_limit", &None::<()>)?;
            }
            block_data_limit => {
                state.serialize_field("block_data_limit", &block_data_limit)?;
            }
        }

        match self.log_data_limit.load(atomic::Ordering::SeqCst) {
            u64::MAX => {
                state.serialize_field("log_data_limit", &None::<()>)?;
            }
            log_data_limit => {
                state.serialize_field("log_data_limit", &log_data_limit)?;
            }
        }

        state.serialize_field("proof_history", &self.proof_history())?;
        state.serialize_field(
            "supports_simulate",
            &self.supports_simulate.load(atomic::Ordering::SeqCst),
        )?;

        state.serialize_field(
            "trace_method_support",
            &*self
                .trace_method_support
                .read()
                .expect("RPC trace capability lock poisoned"),
        )?;

        state.serialize_field(
            "latency_queues",
            &(
                self.peak_latency.as_ref().map(|x| x.queue_stats()),
                self.median_latency.as_ref().map(|x| x.queue_stats()),
            ),
        )?;

        if let Some(batch_peak_latency) = &self.batch_peak_latency {
            let peak_ms = batch_peak_latency.latency().as_secs_f32() * 1000.0;
            let weighted_ms = self.weighted_peak_latency_for(true).as_secs_f32() * 1000.0;
            if self.batch_peak_ewma_per_item {
                state.serialize_field("batch_peak_service_time_per_item_ms", &peak_ms)?;
                state.serialize_field("batch_weighted_service_time_per_item_ms", &weighted_ms)?;
            } else {
                state.serialize_field("batch_peak_latency_ms", &peak_ms)?;
                state.serialize_field("batch_weighted_latency_ms", &weighted_ms)?;
            }
            state.serialize_field("batch_latency_queue", &batch_peak_latency.queue_stats())?;
        }

        state.serialize_field("tier", &self.tier)?;

        state.serialize_field("soft_limit", &self.soft_limit)?;

        // TODO: maybe this is too much data. serialize less?
        {
            let head_block = self.head_block_sender.as_ref().unwrap();
            let head_block = head_block.borrow();
            let head_block = head_block.as_ref();
            state.serialize_field("head_block", &head_block)?;
        }

        state.serialize_field(
            "total_requests",
            &self.total_requests.load(atomic::Ordering::Relaxed),
        )?;

        state.serialize_field("requests_by_block", &self.requests_by_block)?;
        state.serialize_field(
            "backend_batch_requests",
            &self.backend_batch_requests.load(atomic::Ordering::Relaxed),
        )?;

        state.serialize_field(
            "active_requests",
            &self.active_requests.load(atomic::Ordering::SeqCst),
        )?;

        {
            let head_delay_ms = self
                .head_delay
                .read()
                .expect("RPC head delay lock poisoned")
                .latency()
                .as_secs_f32()
                * 1000.0;
            state.serialize_field("head_delay_ms", &(head_delay_ms))?;
        }

        {
            let median_latency_ms = self
                .median_latency
                .as_ref()
                .unwrap()
                .latency()
                .as_secs_f32()
                * 1000.0;
            state.serialize_field("median_latency_ms", &(median_latency_ms))?;
        }

        {
            let peak_latency_ms =
                self.peak_latency.as_ref().unwrap().latency().as_secs_f32() * 1000.0;
            state.serialize_field("peak_latency_ms", &peak_latency_ms)?;
        }
        {
            let weighted_latency_ms = self.weighted_peak_latency().as_secs_f32() * 1000.0;
            state.serialize_field("weighted_latency_ms", &weighted_latency_ms)?;
        }
        {
            let healthy = self.healthy.load(atomic::Ordering::SeqCst);
            state.serialize_field("healthy", &healthy)?;
        }

        state.end()
    }
}

impl fmt::Debug for Web3Rpc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut f = f.debug_struct("Web3Rpc");

        f.field("name", &self.name);

        let block_data_limit = self.block_data_limit.load(atomic::Ordering::SeqCst);
        if block_data_limit == u64::MAX {
            f.field("blocks", &"all");
        } else {
            f.field("blocks", &block_data_limit);
        }

        let log_data_limit = self.log_data_limit.load(atomic::Ordering::SeqCst);
        if log_data_limit == u64::MAX {
            f.field("logs", &"all");
        } else {
            f.field("logs", &log_data_limit);
        }

        f.field("backup", &self.backup);

        f.field(
            "supports_simulate",
            &self.supports_simulate.load(atomic::Ordering::SeqCst),
        );

        f.field(
            "trace_method_support",
            &*self
                .trace_method_support
                .read()
                .expect("RPC trace capability lock poisoned"),
        );

        f.field("tier", &self.tier.load(atomic::Ordering::SeqCst));

        f.field("weighted_ms", &self.weighted_peak_latency().as_millis());

        if let Some(head_block_watch) = self.head_block_sender.as_ref() {
            if let Some(head_block) = head_block_watch.borrow().as_ref() {
                f.field("head_num", &head_block.number());
                f.field("head_hash", head_block.hash());
            } else {
                f.field("head_num", &None::<()>);
                f.field("head_hash", &None::<()>);
            }
        }

        f.finish_non_exhaustive()
    }
}

impl fmt::Display for Web3Rpc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

#[cfg(test)]
mod tests {
    #![allow(unused_imports)]
    use super::*;
    use crate::rpcs::many::{Web3Rpcs, Web3RpcsSpawnConfig};
    use alloy::primitives::{B256, U256};
    use alloy::rpc::types::{Block, Header};
    use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
    use axum::extract::State;
    use axum::response::IntoResponse;
    use axum::{routing::get, Router};
    use futures::SinkExt;
    use sentry::test::with_captured_envelopes_options;
    use std::sync::Mutex;
    use tokio::net::TcpListener;
    use tokio::sync::{mpsc, Notify, Semaphore};
    use tracing_subscriber::{layer::SubscriberExt, Layer};

    #[test]
    fn health_failures_report_once_then_remind_and_reset_on_recovery() {
        let now = Instant::now();
        let envelopes = with_captured_envelopes_options(
            || {
                tracing::subscriber::with_default(
                    tracing_subscriber::registry().with(
                        sentry_tracing::ErrorLayer::new()
                            .with_filter(tracing_subscriber::filter::LevelFilter::WARN),
                    ),
                    || {
                        for backup in [false, true] {
                            let rpc = Arc::new(Web3Rpc {
                                backup,
                                ..Default::default()
                            });
                            let reconnected = rpc.clone();
                            for elapsed in [
                                Duration::ZERO,
                                Duration::from_secs(10),
                                HEALTH_REPORT_INTERVAL - Duration::from_secs(1),
                                HEALTH_REPORT_INTERVAL,
                            ] {
                                assert!(!reconnected.observe_health_check(
                                    Err(anyhow!("backend unavailable").into()),
                                    now + elapsed
                                ));
                            }
                            assert!(rpc.observe_health_check(
                                Ok(()),
                                now + HEALTH_REPORT_INTERVAL + Duration::from_secs(1)
                            ));
                            assert!(!reconnected.observe_health_check(
                                Err(anyhow!("new outage").into()),
                                now + HEALTH_REPORT_INTERVAL + Duration::from_secs(2)
                            ));
                        }
                    },
                )
            },
            sentry::ClientOptions::default(),
        );
        assert_eq!(
            envelopes.len(),
            6,
            "each backend reports first failure, hourly reminder and new outage"
        );
    }

    #[derive(Clone)]
    struct WebSocketStubState {
        full_block: Arc<Mutex<serde_json::Value>>,
        header: Header,
        hydration_release: Arc<Semaphore>,
        hydration_sent: Arc<Notify>,
        hydration_started: Arc<Notify>,
        latest_block: serde_json::Value,
        head_updates: tokio::sync::broadcast::Sender<()>,
        requests: Arc<Mutex<Vec<serde_json::Value>>>,
    }

    async fn websocket_stub_upgrade(
        State(state): State<WebSocketStubState>,
        upgrade: WebSocketUpgrade,
    ) -> impl IntoResponse {
        upgrade.on_upgrade(move |socket| websocket_stub(socket, state))
    }

    async fn websocket_stub(mut socket: WebSocket, state: WebSocketStubState) {
        let mut head_updates = state.head_updates.subscribe();
        let mut subscribed = false;
        loop {
            let request = tokio::select! {
                message = socket.next() => match message {
                    Some(Ok(WsMessage::Text(request))) => request,
                    _ => break,
                },
                Ok(()) = head_updates.recv(), if subscribed => {
                    let notification = serde_json::json!({"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"0x1","result":&state.header}});
                    for _ in 0..2 {
                        socket.send(WsMessage::Text(notification.to_string().into())).await.unwrap();
                    }
                    continue;
                }
            };
            let request: serde_json::Value = serde_json::from_str(request.as_str()).unwrap();
            let method = request["method"].as_str().unwrap();

            state.requests.lock().unwrap().push(request.clone());

            let response = match method {
                "eth_subscribe" => serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": request["id"],
                    "result": "0x1",
                }),
                "eth_getBlockByNumber" => serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": request["id"],
                    "result": &state.latest_block,
                }),
                "eth_getBlockByHash" => {
                    state.hydration_started.notify_one();
                    let permit = state.hydration_release.acquire().await.unwrap();
                    permit.forget();
                    let full_block = state.full_block.lock().unwrap().clone();
                    if full_block == "rpc-error" {
                        serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": request["id"],
                            "error": {"code": -32000, "message": "hydration failed"},
                        })
                    } else {
                        serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": request["id"],
                            "result": full_block,
                        })
                    }
                }
                _ => serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": request["id"],
                    "error": {"code": -32601, "message": "method not found"},
                }),
            };

            socket
                .send(WsMessage::Text(response.to_string().into()))
                .await
                .unwrap();

            if method == "eth_getBlockByHash" {
                state.hydration_sent.notify_one();
            }

            if method == "eth_subscribe" {
                subscribed = true;
            }
            if method == "eth_getBlockByNumber" {
                let _ = state.head_updates.send(());
            }
        }
    }

    fn header(number: u64, timestamp: u64) -> Header {
        let mut header: Header = Header {
            hash: B256::with_last_byte(number as u8),
            ..Default::default()
        };
        header.inner.number = number;
        header.inner.timestamp = timestamp;
        header
    }

    struct HydrationStub {
        rpc: Arc<Web3Rpc>,
        full_block: Arc<Mutex<serde_json::Value>>,
        hydration_release: Arc<Semaphore>,
        hydration_sent: Arc<Notify>,
        hydration_started: Arc<Notify>,
        requests: Arc<Mutex<Vec<serde_json::Value>>>,
        server: tokio::task::JoinHandle<()>,
    }

    impl HydrationStub {
        fn hydration_request_count(&self) -> usize {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request["method"] == "eth_getBlockByHash")
                .count()
        }
    }

    impl Drop for HydrationStub {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    async fn hydration_stub(name: &str, full_block: serde_json::Value) -> HydrationStub {
        let full_block = Arc::new(Mutex::new(full_block));
        let hydration_release = Arc::new(Semaphore::new(0));
        let hydration_sent = Arc::new(Notify::new());
        let hydration_started = Arc::new(Notify::new());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let state = WebSocketStubState {
            full_block: full_block.clone(),
            header: Header::default(),
            hydration_release: hydration_release.clone(),
            hydration_sent: hydration_sent.clone(),
            hydration_started: hydration_started.clone(),
            head_updates: tokio::sync::broadcast::channel(8).0,
            latest_block: serde_json::Value::Null,
            requests: requests.clone(),
        };
        let router = Router::new()
            .route("/", get(websocket_stub_upgrade))
            .with_state(state);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let provider = connect_query_ws_pool(format!("ws://{address}").parse().unwrap(), false)
            .await
            .unwrap();
        let (hard_limit_until, _) = watch::channel(Instant::now());
        let (head_block_sender, _) = watch::channel(None);
        let (disconnect_watch, _) = watch::channel(false);
        let rpc = Arc::new(Web3Rpc {
            name: name.into(),
            created_at: Some(Instant::now()),
            hard_limit_until: Some(hard_limit_until),
            head_block_sender: Some(head_block_sender),
            peak_latency: Some(PeakEwmaLatency::spawn(
                Duration::from_secs(1),
                4,
                Duration::from_secs(1),
            )),
            median_latency: Some(RollingQuantileLatency::spawn_median(4).await),
            disconnect_watch: Some(disconnect_watch),
            ..Default::default()
        });
        rpc.ws_provider.store(Some(provider.subscription()));
        rpc.ws_query_pool.store(Some(Arc::new(provider)));

        HydrationStub {
            rpc,
            full_block,
            hydration_release,
            hydration_sent,
            hydration_started,
            requests,
            server,
        }
    }

    fn full_block(block_hash: B256, source: &str) -> serde_json::Value {
        serde_json::json!({
            "hash": block_hash,
            "number": "0x2a",
            "transactions": [{
                "hash": B256::with_last_byte(0x11),
                "source": source,
            }],
            "uncles": [],
            "source": source,
        })
    }

    async fn wait_for_cached_block(
        cache: &BlockResponseCache,
        block_hash: B256,
        full_transactions: bool,
    ) -> serde_json::Value {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(block) = cache
                    .get(&BlockResponseCacheKey::new(block_hash, full_transactions))
                    .await
                {
                    break serde_json::from_str(&sonic_rs::to_string(&block.result()).unwrap())
                        .unwrap();
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the hydration race must cache a block")
    }

    #[test_log::test(tokio::test)]
    async fn block_header_hash_miss_fetches_and_populates_cache() {
        let requested_header = header(42, 1_700_000_000);
        let block_hash = requested_header.hash;
        let block: Block = Block::empty(requested_header);
        let stub = hydration_stub(
            "block-header-cache-through",
            serde_json::to_value(block).unwrap(),
        )
        .await;
        stub.rpc.healthy.store(true, atomic::Ordering::SeqCst);

        let (rpcs, _handle, _) = Web3Rpcs::spawn(
            Web3RpcsSpawnConfig::new(1, None, 0, 0, 1_000_000),
            "block-header-cache-through".into(),
            tokio_util::task::TaskTracker::new(),
            watch::channel(false).1,
            None,
            None,
        )
        .await
        .unwrap();
        rpcs.by_name
            .write()
            .unwrap()
            .insert(stub.rpc.name.clone(), stub.rpc.clone());

        assert_eq!(rpcs.blocks_by_hash.get(&block_hash).await, None);

        stub.hydration_release.add_permits(1);
        let fetched = rpcs.block_header_by_hash(block_hash).await.unwrap();

        assert_eq!(*fetched.hash(), block_hash);
        assert_eq!(fetched.number(), U64::from(42));
        let cached = rpcs.blocks_by_hash.get(&block_hash).await.unwrap();
        assert_eq!(*cached.hash(), block_hash);
        assert_eq!(cached.number(), U64::from(42));

        let fetched_again = tokio::time::timeout(
            Duration::from_secs(1),
            rpcs.block_header_by_hash(block_hash),
        )
        .await
        .expect("the cached lookup must not wait for another RPC response")
        .unwrap();
        assert_eq!(*fetched_again.hash(), block_hash);

        let requests = stub.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["method"], "eth_getBlockByHash");
        assert_eq!(
            requests[0]["params"],
            serde_json::json!([block_hash, false])
        );
    }

    #[test_log::test(tokio::test)]
    async fn faster_announcer_wins_shared_hydration_race() {
        let block_hash = B256::with_last_byte(0x42);
        let cache = moka::future::Cache::new(16);
        let coordinator = BlockHydrationCoordinator::new(cache.clone(), std::sync::Weak::new());
        let slow = hydration_stub("slow", full_block(block_hash, "slow")).await;
        let fast = hydration_stub("fast", full_block(block_hash, "fast")).await;

        coordinator.announce(slow.rpc.clone(), block_hash).await;
        slow.hydration_started.notified().await;
        coordinator.announce(slow.rpc.clone(), block_hash).await;
        tokio::task::yield_now().await;
        assert_eq!(slow.hydration_request_count(), 1);
        assert_eq!(slow.rpc.total_requests.load(atomic::Ordering::Relaxed), 1);
        assert_eq!(fast.hydration_request_count(), 0);
        assert_eq!(fast.rpc.total_requests.load(atomic::Ordering::Relaxed), 0);

        coordinator.announce(fast.rpc.clone(), block_hash).await;
        fast.hydration_started.notified().await;
        fast.hydration_release.add_permits(1);

        let cached_full = wait_for_cached_block(&cache, block_hash, true).await;
        let cached_hashes = wait_for_cached_block(&cache, block_hash, false).await;
        assert_eq!(cached_full["source"], "fast");
        assert_eq!(cached_hashes["source"], "fast");
        assert_eq!(fast.hydration_request_count(), 1);
        assert_eq!(fast.rpc.total_requests.load(atomic::Ordering::Relaxed), 1);

        slow.hydration_release.add_permits(1);
        slow.hydration_sent.notified().await;
        tokio::task::yield_now().await;
        let cached_after_loser = wait_for_cached_block(&cache, block_hash, true).await;
        assert_eq!(cached_after_loser["source"], "fast");
    }

    #[test_log::test(tokio::test)]
    async fn invalid_hydration_results_do_not_cancel_a_valid_announcer() {
        let block_hash = B256::with_last_byte(0x42);
        let cache = moka::future::Cache::new(16);
        let coordinator = BlockHydrationCoordinator::new(cache.clone(), std::sync::Weak::new());
        let valid = hydration_stub("valid", full_block(block_hash, "valid")).await;
        let invalid_results = [
            serde_json::Value::Null,
            serde_json::json!("rpc-error"),
            serde_json::json!({"hash": block_hash, "number": "0x2a"}),
            full_block(B256::with_last_byte(0x99), "wrong-hash"),
        ];
        let mut invalid = Vec::new();
        for (index, result) in invalid_results.into_iter().enumerate() {
            invalid.push(hydration_stub(&format!("invalid-{index}"), result).await);
        }

        coordinator.announce(valid.rpc.clone(), block_hash).await;
        valid.hydration_started.notified().await;
        for stub in &invalid {
            coordinator.announce(stub.rpc.clone(), block_hash).await;
            stub.hydration_started.notified().await;
            stub.hydration_release.add_permits(1);
            stub.hydration_sent.notified().await;
        }
        tokio::task::yield_now().await;
        assert!(cache
            .get(&BlockResponseCacheKey::new(block_hash, true))
            .await
            .is_none());

        valid.hydration_release.add_permits(1);
        let cached = wait_for_cached_block(&cache, block_hash, true).await;
        assert_eq!(cached["source"], "valid");
        for stub in &invalid {
            assert_eq!(stub.hydration_request_count(), 1);
            assert_eq!(stub.rpc.total_requests.load(atomic::Ordering::Relaxed), 1);
        }
    }

    #[test_log::test(tokio::test)]
    async fn failed_announcer_can_retry_after_another_announcement() {
        let block_hash = B256::with_last_byte(0x42);
        let cache = moka::future::Cache::new(16);
        let coordinator = BlockHydrationCoordinator::new(cache.clone(), std::sync::Weak::new());
        let retrying = hydration_stub("retrying", serde_json::Value::Null).await;

        coordinator.announce(retrying.rpc.clone(), block_hash).await;
        retrying.hydration_started.notified().await;
        retrying.hydration_release.add_permits(1);
        retrying.hydration_sent.notified().await;
        *retrying.full_block.lock().unwrap() = full_block(block_hash, "retry");

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                coordinator.announce(retrying.rpc.clone(), block_hash).await;
                if retrying.hydration_request_count() == 2 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a failed announcer must be allowed to retry");
        retrying.hydration_release.add_permits(1);

        let cached = wait_for_cached_block(&cache, block_hash, true).await;
        assert_eq!(cached["source"], "retry");
        assert_eq!(retrying.hydration_request_count(), 2);
        assert_eq!(
            retrying.rpc.total_requests.load(atomic::Ordering::Relaxed),
            2
        );
    }

    #[tokio::test]
    async fn health_checks_request_transport_despite_fresh_head_and_allows_recovery() {
        super::super::test_support::with_cleanup(async {
            let mut fresh = header(
                42,
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs(),
            );
            fresh.hash = B256::with_last_byte(42);
            let mut node = super::super::batch_tests::Harness::configured("health", 4, 64, |rpc| {
                rpc.max_head_block_age = Duration::from_secs(60);
                rpc.head_block_sender =
                    Some(watch::channel(Some(BlockHeader::new(Arc::new(fresh)))).0);
            })
            .await;
            for healthy in [true, false, true] {
                let rpc = node.rpc.clone();
                let check = super::super::test_support::spawn(async move {
                    rpc.check_health(false, None).await
                });
                let request = node.next().await;
                assert_eq!(request.body["method"], "eth_blockNumber");
                if healthy {
                    let id = request.body["id"].clone();
                    request.respond(serde_json::json!({"jsonrpc":"2.0", "id":id, "result":"0x2a"}));
                } else {
                    request
                        .reply
                        .send(
                            axum::http::Response::builder()
                                .status(axum::http::StatusCode::SERVICE_UNAVAILABLE)
                                .body(axum::body::Body::from("unavailable"))
                                .unwrap(),
                        )
                        .unwrap();
                }
                assert_eq!(check.await.unwrap().is_ok(), healthy);
            }
            assert_eq!(node.rpc.active_requests.load(atomic::Ordering::SeqCst), 0);
        })
        .await;
    }

    #[test]
    fn block_data_limit_is_part_of_health_status() {
        let rpc = Web3Rpc {
            block_data_limit: 0.into(),
            ..Default::default()
        };

        assert!(!rpc.health_status(true));

        rpc.block_data_limit.store(32, atomic::Ordering::SeqCst);

        assert!(rpc.health_status(true));
        assert!(!rpc.health_status(false));
    }

    #[test_log::test(tokio::test)]
    async fn first_provider_check_records_simulate_support() {
        super::super::test_support::with_cleanup(async {
            for supports_simulate in [true, false] {
                let mut node = super::super::batch_tests::Harness::named(
                    if supports_simulate {
                        "simulate-supported"
                    } else {
                        "simulate-unsupported"
                    },
                    4,
                    64,
                )
                .await;
                let rpc = node.rpc.clone();
                let check =
                    super::super::test_support::spawn(async move { rpc.check_provider().await });

                let client_version = node.next().await;
                assert_eq!(client_version.body["method"], "web3_clientVersion");
                let id = client_version.body["id"].clone();
                client_version
                    .respond(serde_json::json!({"jsonrpc":"2.0", "id":id, "result":"test-client"}));

                let chain_id = node.next().await;
                assert_eq!(chain_id.body["method"], "eth_chainId");
                let id = chain_id.body["id"].clone();
                chain_id.respond(serde_json::json!({"jsonrpc":"2.0", "id":id, "result":"0x0"}));

                let simulate = node.next().await;
                assert_eq!(simulate.body["method"], "eth_simulateV1");
                assert_eq!(
                    simulate.body["params"],
                    serde_json::json!([{
                        "blockStateCalls": [{
                            "calls": [{
                                "to": "0x0000000000000000000000000000000000000000"
                            }]
                        }],
                        "traceTransfers": false,
                        "validation": false,
                        "returnFullTransactions": false
                    }, "latest"])
                );
                let id = simulate.body["id"].clone();
                if supports_simulate {
                    simulate.respond(serde_json::json!({"jsonrpc":"2.0", "id":id, "result":[]}));
                } else {
                    simulate.respond(serde_json::json!({
                        "jsonrpc":"2.0",
                        "id":id,
                        "error":{
                            "code":-32601,
                            "message":"rpc method is not whitelisted"
                        }
                    }));
                }

                for (index, method) in TRACE_METHODS.into_iter().enumerate() {
                    let trace = node.next().await;
                    assert_eq!(trace.body["method"], method);
                    assert_eq!(trace.body["params"], serde_json::json!([]));
                    let id = trace.body["id"].clone();
                    let code = if index % 2 == 0 { -32602 } else { -32601 };
                    trace.respond(serde_json::json!({"jsonrpc":"2.0", "id":id,
                        "error":{"code":code,"message":"probe response"}}));
                }
                check.await.unwrap().unwrap();
                for (index, method) in TRACE_METHODS.into_iter().enumerate() {
                    assert_eq!(
                        node.rpc.trace_method_support.read().unwrap()[method],
                        index % 2 == 0
                    );
                }
                assert_eq!(
                    node.rpc.supports_simulate.load(atomic::Ordering::SeqCst),
                    supports_simulate
                );
            }
        })
        .await;
    }

    #[tokio::test]
    async fn proof_probe_keeps_recent_history_when_archive_proofs_are_unavailable() {
        super::super::test_support::with_cleanup(async {
            let mut node = super::super::batch_tests::Harness::new(4, 64).await;
            let rpc = node.rpc.clone();
            let check =
                super::super::test_support::spawn(async move { rpc.probe_proof_history().await });
            let head = node.next().await;
            assert_eq!(head.body["method"], "eth_blockNumber");
            let id = head.body["id"].clone();
            head.respond(serde_json::json!({"jsonrpc":"2.0","id":id,"result":"0x1000"}));
            for block in ["latest", "0xfff", "0xff0", "0xfe0"] {
                let probe = node.next().await;
                assert_eq!(probe.body["method"], "eth_getProof");
                assert_eq!(probe.body["params"][2], block);
                let id = probe.body["id"].clone();
                if block == "0xfe0" {
                    probe.respond(serde_json::json!({"jsonrpc":"2.0","id":id,"error":{
                        "code": -32000,
                        "message": "State proofs at historical block 4064 are not supported"
                    }}));
                } else {
                    let proof = EIP1186AccountProofResponse::default();
                    probe.respond(serde_json::json!({"jsonrpc":"2.0","id":id,"result":proof}));
                }
            }
            assert_eq!(check.await.unwrap().unwrap(), ProofHistory::Depth(16));
        })
        .await;
    }

    #[test_log::test(tokio::test)]
    async fn unsupported_simulate_request_cannot_reserve_a_backend() {
        let rpc = Arc::new(Web3Rpc {
            name: "simulate-unsupported".to_owned(),
            healthy: AtomicBool::new(true),
            ..Default::default()
        });
        let request = ValidatedRequest::new_internal(
            "eth_simulateV1".into(),
            &json!([{"blockStateCalls": [{"calls": []}]}, "latest"]),
            None,
            Some(Duration::from_secs(1)),
        )
        .await
        .unwrap();

        assert!(matches!(
            rpc.try_request_handle(&request, None, false).await.unwrap(),
            OpenRequestResult::Failed
        ));

        rpc.supports_simulate.store(true, atomic::Ordering::SeqCst);
        assert!(matches!(
            rpc.try_request_handle(&request, None, false).await.unwrap(),
            OpenRequestResult::Handle(_)
        ));
    }

    #[test_log::test(tokio::test)]
    async fn mixed_batch_cannot_send_simulate_to_unsupported_backend() {
        super::super::test_support::with_cleanup(async {
            let mut node =
                super::super::batch_tests::Harness::named("simulate-unsupported", 4, 64).await;
            let ordinary_request = ValidatedRequest::new_internal(
                "eth_call".into(),
                &json!([{"to": Address::ZERO}, "latest"]),
                None,
                Some(Duration::from_secs(1)),
            )
            .await
            .unwrap();
            let simulate_request = ValidatedRequest::new_internal(
                "eth_simulateV1".into(),
                &json!([{"blockStateCalls": [{"calls": []}]}, "latest"]),
                None,
                Some(Duration::from_secs(1)),
            )
            .await
            .unwrap();
            let handle = match node
                .rpc
                .try_request_handle(&ordinary_request, None, false)
                .await
                .unwrap()
            {
                OpenRequestResult::Handle(handle) => handle,
                _ => panic!("ordinary request should reserve the backend"),
            };

            let error = handle
                .request_batch(&[ordinary_request, simulate_request])
                .await
                .unwrap_err();

            assert!(matches!(error, Web3ProxyError::NoHandleReady));
            node.quiet().await;
            assert_eq!(node.rpc.active_requests.load(atomic::Ordering::SeqCst), 0);
        })
        .await;
    }

    #[test_log::test(tokio::test)]
    async fn websocket_new_head_starts_one_background_block_hydration() {
        let expected_hash = B256::with_last_byte(0x42);
        let expected_parent_hash = B256::with_last_byte(0x41);
        let expected_number = 42;
        let expected_timestamp = 1_234;

        let mut expected_header = header(expected_number, expected_timestamp);
        expected_header.hash = expected_hash;
        expected_header.inner.parent_hash = expected_parent_hash;

        let transaction_hashes = [B256::with_last_byte(0x11), B256::with_last_byte(0x12)];
        let uncle_hash = B256::with_last_byte(0x33);
        let full_block = serde_json::json!({
            "hash": expected_hash,
            "number": "0x2a",
            "transactions": [
                {"hash": transaction_hashes[0], "providerTxField": "first"},
                {"hash": transaction_hashes[1], "providerTxField": "second"},
            ],
            "uncles": [uncle_hash],
            "withdrawals": [{"index": "0x1", "amount": "0x2"}],
            "providerBlockField": {"preserved": true},
        });

        let requests = Arc::new(Mutex::new(Vec::new()));
        let hydration_release = Arc::new(Semaphore::new(0));
        let hydration_started = Arc::new(Notify::new());
        let stub_full_block = Arc::new(Mutex::new(full_block.clone()));
        let state = WebSocketStubState {
            full_block: stub_full_block.clone(),
            header: expected_header,
            hydration_release: hydration_release.clone(),
            hydration_sent: Arc::new(Notify::new()),
            hydration_started: hydration_started.clone(),
            head_updates: tokio::sync::broadcast::channel(8).0,
            latest_block: serde_json::Value::Null,
            requests: requests.clone(),
        };
        let router = Router::new()
            .route("/", get(websocket_stub_upgrade))
            .with_state(state);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

        let provider = connect_query_ws_pool(format!("ws://{address}").parse().unwrap(), false)
            .await
            .unwrap();
        let (hard_limit_until, _) = watch::channel(Instant::now());
        let (head_block_sender, _) = watch::channel(None);
        let (disconnect_watch, _) = watch::channel(false);
        let (head_observation_sender, mut head_observation_receiver) = mpsc::unbounded_channel();
        let head_observation_publisher = HeadObservationPublisher::new(head_observation_sender);
        let block_response_cache = moka::future::Cache::new(16);
        let block_hydration =
            BlockHydrationCoordinator::new(block_response_cache.clone(), std::sync::Weak::new());
        let rpc = Arc::new(Web3Rpc {
            name: "websocket-stub".into(),
            block_map: Some(moka::future::Cache::new(16)),
            block_number_map: Some(moka::future::Cache::new(16)),
            block_response_cache: Some(block_response_cache.clone()),
            created_at: Some(Instant::now()),
            hard_limit_until: Some(hard_limit_until),
            head_observation_publisher: Some(head_observation_publisher),
            block_hydration: Some(block_hydration),
            head_block_sender: Some(head_block_sender),
            peak_latency: Some(PeakEwmaLatency::spawn(
                Duration::from_secs(1),
                4,
                Duration::from_secs(1),
            )),
            median_latency: Some(RollingQuantileLatency::spawn_median(4).await),
            disconnect_watch: Some(disconnect_watch),
            ..Default::default()
        });
        rpc.ws_provider.store(Some(provider.subscription()));
        rpc.ws_query_pool.store(Some(Arc::new(provider)));

        let rpc_for_subscription = rpc.clone();
        let subscription =
            tokio::spawn(async move { rpc_for_subscription.subscribe_new_heads().await });

        let observation =
            tokio::time::timeout(Duration::from_secs(5), head_observation_receiver.recv())
                .await
                .expect("new head must arrive before the test timeout")
                .expect("new head channel must stay open");
        let new_head = observation
            .block
            .expect("the pushed head must not be empty");

        assert!(Arc::ptr_eq(&observation.rpc, &rpc));
        assert_eq!(*new_head.hash(), expected_hash);
        assert_eq!(*new_head.parent_hash(), expected_parent_hash);
        assert_eq!(new_head.number(), U64::from(expected_number));
        assert_eq!(new_head.timestamp(), expected_timestamp);

        tokio::time::timeout(Duration::from_secs(5), hydration_started.notified())
            .await
            .expect("hydration must start after the head is sent");
        assert!(block_response_cache
            .get(&BlockResponseCacheKey::new(expected_hash, true))
            .await
            .is_none());

        let duplicate_observation =
            tokio::time::timeout(Duration::from_secs(5), head_observation_receiver.recv())
                .await
                .expect("duplicate pushed head must arrive before hydration finishes")
                .expect("new head channel must stay open");
        assert_eq!(duplicate_observation.block.unwrap().hash(), &expected_hash);

        hydration_release.add_permits(1);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let has_full = block_response_cache
                    .get(&BlockResponseCacheKey::new(expected_hash, true))
                    .await
                    .is_some();
                let has_hashes = block_response_cache
                    .get(&BlockResponseCacheKey::new(expected_hash, false))
                    .await
                    .is_some();
                if has_full && has_hashes {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("deduplicated hydration must finish");

        let cached_full = block_response_cache
            .get(&BlockResponseCacheKey::new(expected_hash, true))
            .await
            .expect("full block response must be cached");
        let cached_hashes = block_response_cache
            .get(&BlockResponseCacheKey::new(expected_hash, false))
            .await
            .expect("hash-only block response must be cached");
        let cached_full: serde_json::Value =
            serde_json::from_str(&sonic_rs::to_string(&cached_full.result()).unwrap()).unwrap();
        let cached_hashes: serde_json::Value =
            serde_json::from_str(&sonic_rs::to_string(&cached_hashes.result()).unwrap()).unwrap();

        assert_eq!(cached_full, full_block);
        assert_eq!(
            cached_hashes["transactions"],
            serde_json::json!(transaction_hashes)
        );
        assert_eq!(cached_hashes["uncles"], full_block["uncles"]);
        assert_eq!(cached_hashes["withdrawals"], full_block["withdrawals"]);
        assert_eq!(
            cached_hashes["providerBlockField"],
            full_block["providerBlockField"]
        );

        let initial_methods = {
            let requests = requests.lock().unwrap();
            assert_eq!(requests[0]["params"], serde_json::json!(["newHeads"]));
            assert_eq!(requests[1]["params"], serde_json::json!(["latest", false]));
            requests
                .iter()
                .map(|request| request["method"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            initial_methods,
            [
                "eth_subscribe",
                "eth_getBlockByNumber",
                "eth_getBlockByHash"
            ]
        );

        rpc.healthy.store(true, atomic::Ordering::SeqCst);
        for bad_result in [
            serde_json::Value::Null,
            serde_json::json!({"hash": expected_hash, "number": "0x2a"}),
            serde_json::json!("rpc-error"),
        ] {
            block_response_cache
                .invalidate(&BlockResponseCacheKey::new(expected_hash, true))
                .await;
            block_response_cache
                .invalidate(&BlockResponseCacheKey::new(expected_hash, false))
                .await;
            *stub_full_block.lock().unwrap() = bad_result;
            hydration_release.add_permits(1);

            assert!(rpc.fetch_full_block(expected_hash).await.is_err());
            assert!(block_response_cache
                .get(&BlockResponseCacheKey::new(expected_hash, true))
                .await
                .is_none());
            assert!(block_response_cache
                .get(&BlockResponseCacheKey::new(expected_hash, false))
                .await
                .is_none());
            assert!(rpc.healthy.load(atomic::Ordering::SeqCst));
        }

        let hydration_requests = requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request["method"] == "eth_getBlockByHash")
            .count();
        assert_eq!(hydration_requests, 4);

        subscription.abort();
        server.abort();
        let _ = subscription.await;
        let _ = server.await;
    }

    #[test_log::test(tokio::test)]
    async fn latest_hash_only_block_seeds_the_response_cache() {
        let expected_hash = B256::with_last_byte(0x42);
        let mut expected_header = header(42, 1_234);
        expected_header.hash = expected_hash;
        expected_header.inner.parent_hash = B256::with_last_byte(0x41);
        let mut latest_block = serde_json::to_value(&expected_header).unwrap();
        let latest_block_object = latest_block.as_object_mut().unwrap();
        latest_block_object.insert("transactions".into(), serde_json::json!([]));
        latest_block_object.insert("uncles".into(), serde_json::json!([]));
        latest_block_object.insert("withdrawals".into(), serde_json::json!([]));
        latest_block_object.insert("providerBlockField".into(), serde_json::json!("kept"));

        let requests = Arc::new(Mutex::new(Vec::new()));
        let state = WebSocketStubState {
            full_block: Arc::new(Mutex::new(serde_json::Value::Null)),
            header: expected_header,
            hydration_release: Arc::new(Semaphore::new(0)),
            hydration_sent: Arc::new(Notify::new()),
            hydration_started: Arc::new(Notify::new()),
            head_updates: tokio::sync::broadcast::channel(8).0,
            latest_block: latest_block.clone(),
            requests: requests.clone(),
        };
        let router = Router::new()
            .route("/", get(websocket_stub_upgrade))
            .with_state(state);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

        let provider = connect_query_ws_pool(format!("ws://{address}").parse().unwrap(), false)
            .await
            .unwrap();
        let (hard_limit_until, _) = watch::channel(Instant::now());
        let (disconnect_watch, _) = watch::channel(false);
        let block_response_cache = moka::future::Cache::new(16);
        let rpc = Arc::new(Web3Rpc {
            name: "latest-block-stub".into(),
            block_map: Some(moka::future::Cache::new(16)),
            block_number_map: Some(moka::future::Cache::new(16)),
            block_response_cache: Some(block_response_cache.clone()),
            created_at: Some(Instant::now()),
            hard_limit_until: Some(hard_limit_until),
            peak_latency: Some(PeakEwmaLatency::spawn(
                Duration::from_secs(1),
                4,
                Duration::from_secs(1),
            )),
            median_latency: Some(RollingQuantileLatency::spawn_median(4).await),
            disconnect_watch: Some(disconnect_watch),
            ..Default::default()
        });
        rpc.ws_provider.store(Some(provider.subscription()));
        rpc.ws_query_pool.store(Some(Arc::new(provider)));

        let latest_header = rpc.latest_block_header(None).await.unwrap().unwrap();

        assert_eq!(latest_header.hash, expected_hash);
        let cached = block_response_cache
            .get(&BlockResponseCacheKey::new(expected_hash, false))
            .await
            .expect("latest hash-only block must be cached");
        let cached: serde_json::Value =
            serde_json::from_str(&sonic_rs::to_string(&cached.result()).unwrap()).unwrap();
        assert_eq!(cached, latest_block);
        assert!(block_response_cache
            .get(&BlockResponseCacheKey::new(expected_hash, true))
            .await
            .is_none());
        {
            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0]["method"], "eth_getBlockByNumber");
            assert_eq!(requests[0]["params"], serde_json::json!(["latest", false]));
        }

        server.abort();
        let _ = server.await;
    }

    #[test]
    fn test_archive_node_has_block_data() {
        let now = u64::try_from(jiff::Timestamp::now().as_second()).unwrap();

        let random_block = header(1_000_000, now);

        let random_block = Arc::new(random_block);

        let head_block = BlockHeader::new(random_block);
        let block_data_limit = u64::MAX;

        let (tx, _) = watch::channel(Some(head_block.clone()));

        let x = Web3Rpc {
            name: "name".to_string(),
            soft_limit: 1_000,
            automatic_block_limit: false,
            backup: false,
            block_data_limit: block_data_limit.into(),
            head_block_sender: Some(tx),
            ..Default::default()
        };

        assert!(x.has_block_data(U64::ZERO));
        assert!(x.has_block_data(U64::from(1)));
        assert!(x.has_block_data(head_block.number()));
        assert!(!x.has_block_data(head_block.number() + U64::from(1)));
        assert!(!x.has_block_data(head_block.number() + U64::from(1000)));
    }

    #[test]
    fn test_pruned_node_has_block_data() {
        let now = u64::try_from(jiff::Timestamp::now().as_second()).unwrap();

        let head_block = BlockHeader::new(Arc::new(header(1_000_000, now)));

        let block_data_limit = 64;

        let (tx, _rx) = watch::channel(Some(head_block.clone()));

        let x = Web3Rpc {
            name: "name".to_string(),
            soft_limit: 1_000,
            automatic_block_limit: false,
            backup: false,
            block_data_limit: block_data_limit.into(),
            head_block_sender: Some(tx),
            ..Default::default()
        };

        assert!(!x.has_block_data(U64::ZERO));
        assert!(!x.has_block_data(U64::from(1)));
        assert!(
            !x.has_block_data(head_block.number() - U64::from(block_data_limit) - U64::from(1),)
        );
        assert!(!x.has_block_data(head_block.number() - U64::from(block_data_limit),));
        let last_safe_block = head_block.number() - U64::from(block_data_limit) + U64::from(1);
        assert!(x.has_block_data(last_safe_block));
        assert!(x.has_block_data(head_block.number()));
        assert!(!x.has_block_data(head_block.number() + U64::from(1)));
        assert!(!x.has_block_data(head_block.number() + U64::from(1000)));

        x.head_block_sender
            .as_ref()
            .unwrap()
            .send_replace(Some(BlockHeader::new(Arc::new(header(
                1_000_001,
                now + 12,
            )))));
        assert!(!x.has_block_data(last_safe_block));
    }

    #[test_log::test(tokio::test)]
    async fn pruned_node_does_not_wait_for_an_old_max_block() {
        let now = u64::try_from(jiff::Timestamp::now().as_second()).unwrap();
        let head_block = BlockHeader::new(Arc::new(header(1_000, now)));
        let (head_block_sender, _) = watch::channel(Some(head_block.clone()));
        let (head_observation_sender, head_observation_receiver) = mpsc::unbounded_channel();
        let head_observation_publisher = HeadObservationPublisher::new(head_observation_sender);
        drop(head_observation_receiver);
        let rpc = Arc::new(Web3Rpc {
            name: "pruned".to_owned(),
            healthy: AtomicBool::new(true),
            block_data_limit: 128.into(),
            head_observation_publisher: Some(head_observation_publisher),
            head_block_sender: Some(head_block_sender),
            ..Default::default()
        });
        let request = ValidatedRequest::new_internal(
            "eth_getBlockByNumber".into(),
            &("0x320", false),
            Some(head_block),
            Some(Duration::from_secs(1)),
        )
        .await
        .unwrap();

        assert_eq!(request.max_block_needed(), Some(U64::from(800)));
        assert!(matches!(
            rpc.try_request_handle(&request, None, false).await.unwrap(),
            OpenRequestResult::Failed
        ));
    }

    #[test_log::test(tokio::test)]
    async fn temporarily_unhealthy_node_requests_a_retry() {
        let rpc = Arc::new(Web3Rpc {
            name: "temporarily-unhealthy".to_owned(),
            ..Default::default()
        });
        let request = ValidatedRequest::new_internal(
            "eth_blockNumber".into(),
            &[(); 0],
            None,
            Some(Duration::from_secs(2)),
        )
        .await
        .unwrap();

        assert!(matches!(
            rpc.try_request_handle(&request, None, false).await.unwrap(),
            OpenRequestResult::RetryAt(_)
        ));
    }

    /*
    // TODO: think about how to bring the concept of a "lagged" node back
    #[test]
    fn test_lagged_node_not_has_block_data() {
        let now = jiff::Timestamp::now().as_second().into();

        // head block is an hour old
        let head_block = Block {
            hash: Some(H256::random()),
            number: Some(1_000_000.into()),
            timestamp: now - 3600,
            ..Default::default()
        };

        let head_block = Arc::new(head_block);

        let head_block = Web3ProxyBlock::new(head_block);
        let block_data_limit = u64::MAX;

        let metrics = OpenRequestHandleMetrics::default();

        let x = Web3Rpc {
            name: "name".to_string(),
            display_name: None,
            url: "ws://example.com".to_string(),
            http_client: None,
            active_requests: 0.into(),
            frontend_requests: 0.into(),
            internal_requests: 0.into(),
            provider_state: AsyncRwLock::new(ProviderState::None),
            hard_limit: None,
            soft_limit: 1_000,
            automatic_block_limit: false,
            backup: false,
            block_data_limit: block_data_limit.into(),
            tier: 0,
            head_block: AsyncRwLock::new(Some(head_block.clone())),
        };

        assert!(!x.has_block_data(0.into()));
        assert!(!x.has_block_data(1.into()));
        assert!(!x.has_block_data(head_block.number());
        assert!(!x.has_block_data(head_block.number() + 1));
        assert!(!x.has_block_data(head_block.number() + 1000));
    }
    */
}

#[cfg(test)]
#[path = "log_probe_tests.rs"]
mod log_probe_tests;

#[cfg(test)]
mod trace_probe_tests {
    use super::super::batch_tests::Harness;
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn reconnect_probe_refreshes_each_trace_method_independently() {
        super::super::test_support::with_cleanup(async {
            let mut node = Harness::named("changing-client", 1, 64).await;
            for generation in [0, 1] {
                let rpc = node.rpc.clone();
                let check =
                    super::super::test_support::spawn(
                        async move { rpc.check_trace_support().await },
                    );
                for (index, method) in TRACE_METHODS.into_iter().enumerate() {
                    let probe = node.next().await;
                    assert_eq!(probe.body["method"], method);
                    assert_eq!(probe.body["params"], json!([]));
                    let id = probe.body["id"].clone();
                    let code = if index % 2 == generation {
                        -32602
                    } else {
                        -32601
                    };
                    probe.respond(json!({"jsonrpc":"2.0","id":id,
                        "error":{"code":code,"message":"capability response"}}));
                }
                check.await.unwrap().unwrap();
                for (index, method) in TRACE_METHODS.into_iter().enumerate() {
                    assert_eq!(
                        node.rpc.trace_method_support.read().unwrap()[method],
                        index % 2 == generation
                    );
                }
            }
            node.idle();
        })
        .await;
    }

    #[tokio::test]
    async fn failed_probe_does_not_publish_partial_or_false_capabilities() {
        for transport_error in [false, true] {
            super::super::test_support::with_cleanup(async {
                let mut node = Harness::named("transient-failure", 1, 64).await;
                let original: HashMap<_, _> = TRACE_METHODS
                    .into_iter()
                    .map(|method| (method, true))
                    .collect();
                *node.rpc.trace_method_support.write().unwrap() = original.clone();
                let rpc = node.rpc.clone();
                let check =
                    super::super::test_support::spawn(
                        async move { rpc.check_trace_support().await },
                    );
                let first = node.next().await;
                let id = first.body["id"].clone();
                first.respond(json!({"jsonrpc":"2.0","id":id,
                    "error":{"code":-32601,"message":"disabled"}}));
                let second = node.next().await;
                if transport_error {
                    second
                        .reply
                        .send(
                            axum::http::Response::builder()
                                .status(503)
                                .body(axum::body::Body::empty())
                                .unwrap(),
                        )
                        .unwrap();
                } else {
                    let id = second.body["id"].clone();
                    second.respond(json!({"jsonrpc":"2.0","id":id,
                        "error":{"code":-32603,"message":"temporary failure"}}));
                }
                assert!(check.await.unwrap().is_err());
                assert_eq!(*node.rpc.trace_method_support.read().unwrap(), original);
                node.quiet().await;
                node.idle();
            })
            .await;
        }
    }
}
