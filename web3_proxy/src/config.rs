use crate::app::Web3ProxyJoinHandle;
use crate::rpcs::blockchain::{
    BlockHydrationCoordinator, BlockResponseCache, BlocksByHashCache, BlocksByNumberCache,
    HeadObservationPublisher,
};
use crate::rpcs::one::Web3Rpc;
use alloy::primitives::{TxHash, U256, U64};
use deduped_broadcast::DedupedBroadcaster;
use hashbrown::HashMap;
use sentry::types::Dsn;
use serde::{de, Deserialize, Deserializer};
use serde_inline_default::serde_inline_default;
use std::fmt;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;
use tracing::warn;

pub(crate) const DEFAULT_MAX_CONCURRENT_REQUESTS: usize = 448;
pub(crate) const DEFAULT_MAX_BACKEND_BATCH_ITEMS: usize = 64;
pub(crate) const DEFAULT_FASTEST_RPCS: usize = 2;
pub(crate) const DEFAULT_IPC_QUERY_CONNECTIONS: usize = 2;
pub(crate) const MAX_IPC_QUERY_CONNECTIONS: usize = 32;

#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct TopConfig {
    pub app: AppConfig,
    pub balanced_rpcs: HashMap<String, Web3RpcConfig>,
    #[serde(default = "Default::default")]
    pub private_rpcs: HashMap<String, Web3RpcConfig>,
    #[serde(default = "Default::default")]
    pub bundler_4337_rpcs: HashMap<String, Web3RpcConfig>,
    /// Independent Beacon monitors and private Engine targets, never RPC routing candidates.
    pub block_relay: Option<crate::block_relay::config::Config>,
    /// unknown config options get put here
    #[serde(flatten, default = "HashMap::default")]
    pub extra: HashMap<String, toml::Value>,
}

impl TopConfig {
    pub fn from_toml_str(input: &str) -> anyhow::Result<Self> {
        Self::from_toml_str_with_env(input, |name| std::env::var(name).map(Some))
    }

    fn from_toml_str_with_env<F>(input: &str, env: F) -> anyhow::Result<Self>
    where
        F: FnMut(&str) -> Result<Option<String>, std::env::VarError>,
    {
        let expanded = shellexpand::env_with_context(input, env)?;
        let config: Self = toml::from_str(&expanded)?;
        if let Some(relay) = &config.block_relay {
            relay.validate()?;
        }
        Ok(config)
    }

    /// TODO: this should probably be part of Deserialize
    pub fn clean(&mut self) {
        if !self.extra.is_empty() {
            warn!(
                extra=?self.extra.keys(),
                "unknown TopConfig fields!",
            );
        }

        self.app.clean();
    }
}

/// shared configuration between Web3Rpcs
// TODO: no String, only &str
#[serde_inline_default]
#[derive(Clone, Debug, Deserialize, PartialEq)]
pub struct AppConfig {
    /// Concurrent backends used by /fastest. Zero selects all synced eligible nodes.
    #[serde_inline_default(DEFAULT_FASTEST_RPCS)]
    pub fastest_rpcs: usize,

    /// Use successful items per unit of service time to rank balanced backends
    /// for client batches. Changing this option requires a restart.
    #[serde(default)]
    pub batch_peak_ewma_per_item: bool,

    /// erigon defaults to pruning beyond 90,000 blocks
    #[serde_inline_default(90_000u64)]
    pub archive_depth: u64,

    /// Maximum combined size of cached block responses.
    #[serde_inline_default(268_435_456u64)]
    pub block_cache_max_bytes: u64,

    /// EVM chain id. 1 for ETH
    /// TODO: better type for chain_id? max of `u64::MAX / 2 - 36` <https://github.com/ethereum/EIPs/issues/2294>
    #[serde_inline_default(1u64)]
    pub chain_id: u64,

    /// minimum amount to increase eth_estimateGas results
    pub gas_increase_min: Option<U256>,

    /// percentage to increase eth_estimateGas results. 100 == 100%
    pub gas_increase_percent: Option<U256>,

    /// Maximum primary consensus lag behind the newest observed head. The boundary
    /// is inclusive. Older healthy nodes can still serve historical requests.
    pub max_head_block_lag: Option<U64>,

    /// The soft limit prevents thundering herds as new blocks are seen.
    #[serde_inline_default(1u32)]
    pub min_sum_soft_limit: u32,

    /// Another knob for preventing thundering herds as new blocks are seen.
    #[serde_inline_default(1usize)]
    pub min_synced_rpcs: usize,

    /// the stats page url for an anonymous user.
    pub redirect_public_url: Option<String>,

    /// IPv4 address for the HTTP and WebSocket listener. Defaults to 0.0.0.0.
    pub frontend_bind_ip: Option<Ipv4Addr>,

    /// Optional Unix socket for HTTP from a same-host ingress.
    /// Its directory and socket path are owned by this proxy.
    pub frontend_unix_socket: Option<PathBuf>,

    /// optional script to run before shutting the frontend down.
    /// this is useful for keeping load balancers happy.
    pub shutdown_script: Option<String>,

    /// optional arguments for your shutdown script.
    #[serde_inline_default(vec![])]
    pub shutdown_script_args: Vec<String>,

    /// optional script to run before shutting the frontend down.
    /// this is useful for keeping load balancers happy.
    pub start_script: Option<String>,

    /// optional arguments for your shutdown script.
    #[serde_inline_default(vec![])]
    pub start_script_args: Vec<String>,

    /// Optionally send errors to <https://sentry.io>
    pub sentry_url: Option<Dsn>,

    /// unknown config options get put here
    #[serde(flatten, default = "HashMap::default")]
    pub extra: HashMap<String, toml::Value>,
}

impl Default for AppConfig {
    fn default() -> Self {
        sonic_rs::from_str("{}").unwrap()
    }
}

impl AppConfig {
    pub(crate) fn frontend_tcp_addr(&self, port: u16) -> SocketAddr {
        SocketAddr::from((self.frontend_bind_ip.unwrap_or(Ipv4Addr::UNSPECIFIED), port))
    }

    /// TODO: this should probably be part of Deserialize
    fn clean(&mut self) {
        if !self.extra.is_empty() {
            warn!(
                extra=?self.extra.keys(),
                "unknown Web3ProxyAppConfig fields!",
            );
        }
    }
}

/// TODO: we can't query a provider because we need this to create a provider
/// TODO: cache this
pub fn average_block_interval(chain_id: u64) -> Duration {
    match chain_id {
        // ethereum
        1 => Duration::from_secs(12),
        // ethereum-goerli
        5 => Duration::from_secs(12),
        // optimism
        10 => Duration::from_secs(2),
        // binance
        56 => Duration::from_secs(3),
        // polygon
        137 => Duration::from_secs(2),
        // fantom
        250 => Duration::from_secs(1),
        // zkevm polygon
        1101 => Duration::from_secs(7),
        // base
        8453 => Duration::from_secs(2),
        // development
        31337 => Duration::from_secs(10),
        // arbitrum
        42161 => Duration::from_millis(500),
        // web3-proxy tests
        999_001_999 => Duration::from_secs(10),
        // anything else
        _ => {
            let default = 10;
            warn!(
                "unknown chain_id ({}). defaulting average_block_interval to {} seconds",
                chain_id, default
            );
            Duration::from_secs(default)
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum BlockDataLimit {
    /// archive nodes can return all data
    Archive,
    /// prune nodes don't have all the data
    /// some devs will argue about what "prune" means but we use it to mean that any of the data is gone.
    /// TODO: this is too simple. erigon can prune the different types of data differently
    Set(u64),
    /// Automatically detect the limit
    #[default]
    Unknown,
}

impl<'de> Deserialize<'de> for BlockDataLimit {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct BlockDataLimitVisitor;

        impl<'de> de::Visitor<'de> for BlockDataLimitVisitor {
            type Value = BlockDataLimit;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a string 'archive', 'unknown' or an positive signed 64-bit integer. 0 means automatically detect")
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
                match value.to_ascii_lowercase().as_str() {
                    "archive" => Ok(BlockDataLimit::Archive),
                    "unknown" => Ok(BlockDataLimit::Unknown),
                    _ => Err(de::Error::custom(format!("Unexpected value {}", value))),
                }
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                if v < 0 {
                    Err(de::Error::custom("Negative values are not allowed"))
                } else {
                    Ok(BlockDataLimit::Set(v as u64))
                }
            }
        }

        deserializer.deserialize_any(BlockDataLimitVisitor)
    }
}

impl From<BlockDataLimit> for AtomicU64 {
    fn from(value: BlockDataLimit) -> Self {
        match value {
            BlockDataLimit::Archive => AtomicU64::new(u64::MAX),
            BlockDataLimit::Set(limit) => AtomicU64::new(limit),
            BlockDataLimit::Unknown => AtomicU64::new(0),
        }
    }
}

/// Configuration for a backend web3 RPC server
#[serde_inline_default]
#[derive(Clone, Deserialize, PartialEq)]
pub struct Web3RpcConfig {
    /// Standby for client requests and full-block cache fetches. Prefer suitable
    /// primaries, including their available capacity, while retaining backup
    /// head observations and consensus votes.
    #[serde(default = "Default::default")]
    pub backup: bool,
    /// State-history limit. If unknown, the proxy queries it.
    #[serde(default = "Default::default")]
    pub block_data_limit: BlockDataLimit,
    /// log history limit. If unknown, the proxy queries it independently.
    #[serde(default = "Default::default")]
    pub log_data_limit: BlockDataLimit,
    /// simple way to disable a connection without deleting the row
    #[serde(default = "Default::default")]
    pub disabled: bool,
    /// a name used in /status and other user facing messages
    pub display_name: Option<String>,
    /// while not absolutely required, a http:// or https:// connection will allow erigon to stream JSON
    pub http_url: Option<String>,
    /// while not absolutely required, a ipc connection should be fastest
    pub ipc_path: Option<PathBuf>,
    /// Persistent IPC query streams, excluding the separate subscription stream.
    /// All streams share this backend's request admission budget.
    #[serde_inline_default(DEFAULT_IPC_QUERY_CONNECTIONS)]
    pub ipc_query_connections: usize,
    /// Permit JSON-RPC request arrays on this backend's IPC query streams.
    #[serde(default)]
    pub ipc_native_batches: bool,
    /// Permit JSON-RPC request arrays on WebSocket-only backend query streams.
    #[serde(default)]
    pub ws_native_batches: bool,
    /// Track requests from client batch envelopes in a separate Peak EWMA.
    #[serde(default)]
    pub split_batch_peak_ewma: bool,
    /// Restrict IPC to the modules available on the backend's public RPC endpoint.
    pub ipc_allowed_modules: Option<Vec<String>>,
    /// Maximum concurrent backend slots. A native IPC batch uses one slot per call.
    /// An HTTP batch uses one slot for its entire packet.
    #[serde_inline_default(448usize)]
    pub max_concurrent_requests: usize,
    /// maximum number of calls grouped into one backend JSON-RPC batch packet
    #[serde_inline_default(64usize)]
    pub max_backend_batch_items: usize,
    /// the requests per second at which the server starts slowing down
    #[serde_inline_default(1u32)]
    pub soft_limit: u32,
    /// Subscribe to the firehose of pending transactions
    /// Don't do this with free rpcs
    #[serde(default = "Default::default")]
    pub subscribe_txs: bool,
    /// while not absolutely required, a ws:// or wss:// connection will be able to subscribe to head blocks
    pub ws_url: Option<String>,
    /// unknown config options get put here
    #[serde(flatten, default = "HashMap::default")]
    pub extra: HashMap<String, toml::Value>,
}

impl Default for Web3RpcConfig {
    fn default() -> Self {
        sonic_rs::from_str("{}").unwrap()
    }
}

impl fmt::Debug for Web3RpcConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Web3RpcConfig")
            .field("backup", &self.backup)
            .field("block_data_limit", &self.block_data_limit)
            .field("log_data_limit", &self.log_data_limit)
            .field("disabled", &self.disabled)
            .field("display_name", &self.display_name)
            .field("http_url", &self.http_url.as_ref().map(|_| "[REDACTED]"))
            .field("ipc_path", &self.ipc_path)
            .field("ipc_query_connections", &self.ipc_query_connections)
            .field("ipc_native_batches", &self.ipc_native_batches)
            .field("ws_native_batches", &self.ws_native_batches)
            .field("ipc_allowed_modules", &self.ipc_allowed_modules)
            .field("max_concurrent_requests", &self.max_concurrent_requests)
            .field("max_backend_batch_items", &self.max_backend_batch_items)
            .field("soft_limit", &self.soft_limit)
            .field("subscribe_txs", &self.subscribe_txs)
            .field("ws_url", &self.ws_url.as_ref().map(|_| "[REDACTED]"))
            .field("extra", &self.extra)
            .finish()
    }
}

impl Web3RpcConfig {
    /// Create a Web3Rpc from config
    /// TODO: move this into Web3Rpc? (just need to make things pub(crate))
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn(
        self,
        name: String,
        chain_id: u64,
        block_interval: Duration,
        http_client: Option<reqwest::Client>,
        blocks_by_hash_cache: BlocksByHashCache,
        blocks_by_number_cache: BlocksByNumberCache,
        block_response_cache: BlockResponseCache,
        head_observation_publisher: Option<HeadObservationPublisher>,
        block_hydration: Option<Arc<BlockHydrationCoordinator>>,
        pending_txid_firehouse: Option<Arc<DedupedBroadcaster<TxHash>>>,
        max_head_block_age: Duration,
        batch_peak_ewma_per_item: bool,
    ) -> anyhow::Result<(Arc<Web3Rpc>, Web3ProxyJoinHandle<()>)> {
        if !self.extra.is_empty() {
            // TODO: move this to a `clean` function
            warn!(extra=?self.extra.keys(), "unknown Web3RpcConfig fields!");
        }

        Web3Rpc::spawn(
            self,
            name,
            chain_id,
            http_client,
            block_interval,
            blocks_by_hash_cache,
            blocks_by_number_cache,
            block_response_cache,
            head_observation_publisher,
            block_hydration,
            pending_txid_firehouse,
            max_head_block_age,
            batch_peak_ewma_per_item,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AppConfig, TopConfig, Web3RpcConfig, DEFAULT_MAX_BACKEND_BATCH_ITEMS,
        DEFAULT_MAX_CONCURRENT_REQUESTS,
    };
    use sonic_rs::json;

    #[test]
    fn expected_app_defaults() {
        // a is from serde
        let a: AppConfig = sonic_rs::from_value(&json!({
            "chain_id": 1,
        }))
        .unwrap();

        assert!(!a.batch_peak_ewma_per_item);
        assert_eq!(a.min_synced_rpcs, 1);
        assert_eq!(a.block_cache_max_bytes, 268_435_456);

        // b is from Default
        let b = AppConfig::default();

        assert_eq!(b.min_synced_rpcs, 1);
        assert_eq!(b.block_cache_max_bytes, 268_435_456);

        assert_eq!(a, b);
    }

    #[test]
    fn expected_rpc_defaults() {
        let a: Web3RpcConfig = sonic_rs::from_str("{}").unwrap();

        assert_eq!(a.soft_limit, 1);
        assert_eq!(
            a.ipc_query_connections,
            super::DEFAULT_IPC_QUERY_CONNECTIONS
        );
        assert_eq!(a.max_concurrent_requests, DEFAULT_MAX_CONCURRENT_REQUESTS);
        assert_eq!(a.max_backend_batch_items, DEFAULT_MAX_BACKEND_BATCH_ITEMS);

        let b: Web3RpcConfig = Default::default();

        assert_eq!(b.soft_limit, 1);
        assert_eq!(
            b.ipc_query_connections,
            super::DEFAULT_IPC_QUERY_CONNECTIONS
        );
        assert_eq!(b.max_concurrent_requests, DEFAULT_MAX_CONCURRENT_REQUESTS);
        assert_eq!(b.max_backend_batch_items, DEFAULT_MAX_BACKEND_BATCH_ITEMS);

        assert_eq!(a, b);
    }

    #[test]
    fn ipc_pool_configuration_is_not_an_unknown_option() {
        let config: Web3RpcConfig = toml::from_str("ipc_query_connections = 8").unwrap();
        assert_eq!(config.ipc_query_connections, 8);
        assert!(config.extra.is_empty());
    }

    #[test]
    fn rpc_debug_output_redacts_urls() {
        let config = Web3RpcConfig {
            http_url: Some("https://example.com/http-secret".to_string()),
            ws_url: Some("wss://example.com/ws-secret".to_string()),
            ..Default::default()
        };

        assert_eq!(
            format!("{config:?}"),
            "Web3RpcConfig { backup: false, block_data_limit: Unknown, log_data_limit: Unknown, disabled: false, display_name: None, http_url: Some(\"[REDACTED]\"), ipc_path: None, ipc_query_connections: 2, ipc_native_batches: false, ws_native_batches: false, ipc_allowed_modules: None, max_concurrent_requests: 448, max_backend_batch_items: 64, soft_limit: 1, subscribe_txs: false, ws_url: Some(\"[REDACTED]\"), extra: {} }"
        );
    }

    #[test]
    fn top_config_expands_environment_variables() {
        const VARIABLE: &str = "WEB3_PROXY_TEST_RPC_URL";

        let config = TopConfig::from_toml_str_with_env(
            r#"
                [app]
                chain_id = 1

                [balanced_rpcs.local]
                http_url = "${WEB3_PROXY_TEST_RPC_URL}"
            "#,
            |name| match name {
                VARIABLE => Ok(Some("http://127.0.0.1:8545".to_string())),
                _ => Err(std::env::VarError::NotPresent),
            },
        )
        .unwrap();

        assert_eq!(
            config.balanced_rpcs["local"].http_url.as_deref(),
            Some("http://127.0.0.1:8545")
        );
    }

    #[test]
    fn top_config_rejects_missing_environment_variables() {
        let error = TopConfig::from_toml_str_with_env(
            r#"
                [app]
                chain_id = 1

                [balanced_rpcs.local]
                http_url = "${WEB3_PROXY_TEST_MISSING_RPC_URL}"
            "#,
            |_| Err(std::env::VarError::NotPresent),
        )
        .unwrap_err();

        assert_eq!(
            error.to_string(),
            "error looking key 'WEB3_PROXY_TEST_MISSING_RPC_URL' up: environment variable not found"
        );
    }
}
