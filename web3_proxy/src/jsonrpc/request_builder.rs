use super::{JsonRpcParams, LooseId, SingleRequest};
use crate::{
    app::App,
    block_number::RequestBlocks,
    errors::{Web3ProxyError, Web3ProxyResult},
    frontend::rpc_proxy_ws::ProxyMode,
    globals::APP,
    rpcs::{blockchain::BlockHeader, one::Web3Rpc},
};
use alloy::primitives::U64;
use derivative::Derivative;
use derive_more::From;
use jiff::Timestamp;
use serde::{ser::SerializeStruct, Serialize};
use sonic_rs::{json, OwnedLazyValue, Value};
use std::time::Duration;
use std::{borrow::Cow, sync::Arc};
use std::{
    fmt::{self, Display},
    sync::{
        atomic::{AtomicBool, Ordering},
        Mutex, OnceLock,
    },
};
use tokio::time::Instant;

#[derive(Clone, Debug, Default, From, Serialize)]
pub enum RequestOrMethod {
    Request(SingleRequest),
    Method(Cow<'static, str>, usize),
    #[default]
    None,
}

impl RequestOrMethod {
    pub fn id(&self) -> OwnedLazyValue {
        match self {
            Self::Request(request) => request.id.clone(),
            Self::Method(_, _) | Self::None => Default::default(),
        }
    }

    pub fn method(&self) -> &str {
        match self {
            Self::Request(request) => request.method.as_ref(),
            Self::Method(method, _) => method,
            Self::None => "unknown",
        }
    }

    pub fn params(&self) -> &Value {
        static NULL: OnceLock<Value> = OnceLock::new();

        match self {
            Self::Request(request) => &request.params,
            Self::Method(..) | Self::None => NULL.get_or_init(Value::default),
        }
    }

    pub fn jsonrpc_request(&self) -> Option<&SingleRequest> {
        match self {
            Self::Request(request) => Some(request),
            Self::Method(..) | Self::None => None,
        }
    }

    pub fn num_bytes(&self) -> usize {
        match self {
            Self::Request(request) => request.num_bytes(),
            Self::Method(_, num_bytes) => *num_bytes,
            Self::None => 0,
        }
    }
}

#[derive(From)]
pub(crate) enum ResponseOrBytes<'a> {
    Json(&'a Value),
    Response(&'a super::SingleResponse),
    Error(&'a Web3ProxyError),
    Bytes(u64),
}

impl ResponseOrBytes<'_> {
    fn num_bytes(&self) -> u64 {
        match self {
            Self::Json(value) => sonic_rs::to_string(value)
                .expect("JSON values must serialize")
                .len() as u64,
            Self::Response(response) => response.num_bytes(),
            Self::Bytes(num_bytes) => *num_bytes,
            Self::Error(error) => error
                .as_response_parts(None::<crate::errors::RequestForError>)
                .1
                .num_bytes(),
        }
    }
}

#[derive(Debug, Default)]
/// todo: better name.
/// the inside bits for ValidatedRequest. It's usually in an Arc, so it's not mutable
pub struct ValidatedResponse {
    /// RPC servers used by this request.
    pub backend_rpcs: Vec<Arc<Web3Rpc>>,

    /// The number of times the request got stuck waiting because no servers were synced
    pub no_servers: u64,

    /// If handling the request hit an application error
    /// This does not count things like a transcation reverting or a malformed request
    /// TODO: this will need more thought once we support other ProxyMode
    pub error_response: bool,

    /// Size in bytes of the JSON response. Does not include headers or things like that.
    pub response_bytes: u64,

    /// How many milliseconds it took to respond to the request
    pub response_millis: u64,

    /// What time the client response was finalized. Later Versus attempts do not change it.
    pub response_timestamp: i64,

    /// If the request is invalid or received a jsonrpc error response (excluding reverts)
    pub user_error_response: bool,
}

/// TODO:
/// TODO: instead of a bunch of atomics, this should probably use a RwLock. need to think more about how parallel requests are going to work though
#[derive(Debug, Derivative)]
#[derivative(Default)]
pub struct ValidatedRequest {
    pub request_blocks: RequestBlocks,

    /// TODO: this should probably be in a global config. although maybe if we run multiple chains in one process this will be useful
    pub chain_id: u64,

    pub head_block: Option<BlockHeader>,

    pub response: Mutex<ValidatedResponse>,

    /// The transaction retry can require full history for this request.
    pub archive_request: AtomicBool,

    pub inner: RequestOrMethod,

    pub proxy_mode: ProxyMode,

    /// This request came from a client JSON-RPC array, even if sent alone.
    pub(crate) batch_item: bool,

    /// Internal sampled timing identity. Never taken from client input.
    pub perf_sample: Option<std::num::NonZeroU64>,

    // TODO: everything under here should be behind a single lock. all these atomics need to be updated together!
    /// Instant that the request was received (or at least close to it)
    /// We use Instant and not timestamps to avoid problems with leap seconds and similar issues
    #[derivative(Default(value = "Instant::now()"))]
    pub start_instant: Instant,

    /// How long to spend waiting for an rpc that can serve this request
    pub connect_timeout: Duration,
    /// How long to spend waiting for an rpc to respond to this request
    /// TODO: this should start once the connection is established
    pub expire_timeout: Duration,

    /// RequestId from x-amzn-trace-id or generated
    pub request_id: Option<String>,
}

impl Display for ValidatedRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}({})",
            self.inner.method(),
            sonic_rs::to_string(self.inner.params()).expect("this should always serialize")
        )
    }
}

impl Serialize for ValidatedRequest {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let mut state = serializer.serialize_struct("request", 6)?;

        state.serialize_field("chain_id", &self.chain_id)?;

        state.serialize_field("head_block", &self.head_block)?;
        state.serialize_field("request", &self.inner)?;

        state.serialize_field("elapsed", &self.start_instant.elapsed().as_secs_f32())?;

        state.serialize_field("archive_request", &self.requires_archive_history())?;

        let response_lock = self.response.lock().expect("response lock poisoned");

        {
            let backend_names = response_lock
                .backend_rpcs
                .iter()
                .map(|x| x.name.as_str())
                .collect::<Vec<_>>();

            state.serialize_field("backend_requests", &backend_names)?;
        }

        state.serialize_field("response_bytes", &response_lock.response_bytes)?;

        drop(response_lock);

        state.end()
    }
}

impl ValidatedRequest {
    #[inline]
    pub fn requires_simulate(&self) -> bool {
        self.inner.method() == "eth_simulateV1"
    }

    #[inline]
    pub fn requires_log_history(&self) -> bool {
        self.inner.method() == "eth_getLogs"
    }

    #[allow(clippy::too_many_arguments)]
    async fn new_with_options(
        app: Option<&App>,
        chain_id: u64,
        head_block: Option<BlockHeader>,
        max_wait: Option<Duration>,
        mut request: RequestOrMethod,
        request_id: Option<String>,
        proxy_mode: ProxyMode,
        start_instant: Instant,
        batch_item: bool,
    ) -> Web3ProxyResult<Arc<Self>> {
        let connect_timeout = Duration::from_secs(10);
        let expire_timeout = max_wait
            .unwrap_or_else(|| Duration::from_secs(60))
            .max(connect_timeout);
        if Instant::now() >= start_instant + expire_timeout {
            return Err(Web3ProxyError::Timeout(None));
        }
        let perf_sample = crate::perf::sample();
        let mut validation =
            crate::perf::Stage::since(perf_sample, start_instant, "validation", "");
        let request_blocks = if head_block.is_none() {
            RequestBlocks::None
        } else {
            // TODO: wait for a future block if one is requested and update head_block too.
            match &mut request {
                RequestOrMethod::Request(x) => {
                    tokio::time::timeout_at(
                        start_instant + expire_timeout,
                        RequestBlocks::new(x, head_block.as_ref(), app),
                    )
                    .await??
                }
                _ => RequestBlocks::None,
            }
        };

        let x = Self {
            response: Mutex::new(Default::default()),
            archive_request: AtomicBool::new(false),
            request_blocks,
            chain_id,
            connect_timeout,
            expire_timeout,
            head_block: head_block.clone(),
            inner: request,
            proxy_mode,
            batch_item,
            perf_sample,
            start_instant,
            request_id,
        };

        validation.finish();
        Ok(Arc::new(x))
    }

    pub async fn new_with_app(
        app: &App,
        proxy_mode: ProxyMode,
        max_wait: Option<Duration>,
        request: RequestOrMethod,
        head_block: Option<BlockHeader>,
        request_id: Option<String>,
    ) -> Web3ProxyResult<Arc<Self>> {
        Self::new_with_options(
            Some(app),
            app.config.chain_id,
            head_block,
            max_wait,
            request,
            request_id,
            proxy_mode,
            Instant::now(),
            false,
        )
        .await
    }

    pub(crate) async fn new_batch_item(
        app: &App,
        proxy_mode: ProxyMode,
        request: SingleRequest,
        head_block: Option<BlockHeader>,
        request_id: Option<String>,
        started_at: Instant,
    ) -> Web3ProxyResult<Arc<Self>> {
        Self::new_with_options(
            Some(app),
            app.config.chain_id,
            head_block,
            None,
            request.into(),
            request_id,
            proxy_mode,
            started_at,
            true,
        )
        .await
    }

    pub async fn new_internal<P: JsonRpcParams>(
        method: Cow<'static, str>,
        params: &P,
        head_block: Option<BlockHeader>,
        max_wait: Option<Duration>,
    ) -> Web3ProxyResult<Arc<Self>> {
        // todo!(we need a real id! increment a counter on the app or websocket-only providers are going to have a problem)
        let id = LooseId::Number(1);

        // TODO: this seems inefficient
        let request = SingleRequest::new(id, method, json!(params)).unwrap();

        if let Some(app) = APP.get() {
            Self::new_with_app(
                app,
                ProxyMode::Best,
                max_wait,
                request.into(),
                head_block,
                None,
            )
            .await
        } else {
            Self::new_with_options(
                None,
                0,
                head_block,
                max_wait,
                request.into(),
                None,
                ProxyMode::Best,
                Instant::now(),
                false,
            )
            .await
        }
    }

    #[inline]
    pub fn backend_rpcs_used(&self) -> Vec<Arc<Web3Rpc>> {
        let response_lock = self.response.lock().expect("response lock poisoned");

        response_lock.backend_rpcs.clone()
    }

    #[inline]
    pub fn id(&self) -> OwnedLazyValue {
        self.inner.id()
    }

    #[inline]
    pub fn max_block_needed(&self) -> Option<U64> {
        if let Some(to_block) = self.request_blocks.to_block() {
            Some(to_block.num())
        } else {
            self.head_block
                .as_ref()
                .map(|head_block| head_block.number())
        }
    }

    #[inline]
    pub fn min_block_needed(&self) -> Option<U64> {
        self.request_blocks
            .from_block()
            .map(|block| block.num())
            .or_else(|| self.requires_archive_history().then_some(U64::ZERO))
    }

    pub(crate) fn requires_archive_history(&self) -> bool {
        self.archive_request.load(Ordering::Relaxed)
    }

    pub(crate) fn require_archive_history(&self) {
        // The flag carries no response state and is only set, never cleared.
        self.archive_request.store(true, Ordering::Relaxed);
    }

    #[inline]
    pub fn connect_timeout_at(&self) -> Instant {
        self.start_instant + self.connect_timeout
    }

    #[inline]
    pub fn connect_timeout(&self) -> bool {
        self.connect_timeout_at() <= Instant::now()
    }

    #[inline]
    pub fn expire_at(&self) -> Instant {
        // TODO: get from config
        // erigon's timeout is 5 minutes so we want it shorter than that
        self.start_instant + self.expire_timeout
    }

    #[inline]
    pub fn expired(&self) -> bool {
        self.expire_at() <= Instant::now()
    }

    pub fn set_error_response(&self, _err: &Web3ProxyError) {
        {
            let mut response_lock = self.response.lock().expect("response lock poisoned");

            response_lock.error_response = true;
            response_lock.user_error_response = false;
        }

        // TODO: add the actual response size
        self.set_response(0);
    }

    pub(crate) fn set_response<'a, R: Into<ResponseOrBytes<'a>>>(&'a self, response: R) {
        // TODO: fetch? set? should it be None in a Mutex? or a OnceCell?
        let response = response.into();

        let num_bytes = response.num_bytes();

        let response_millis = self.start_instant.elapsed().as_millis() as u64;

        let now = Timestamp::now().as_second();

        {
            let mut response_lock = self.response.lock().expect("response lock poisoned");

            // TODO: set user_error_response and error_response here instead of outside this function

            response_lock.response_bytes = num_bytes;

            response_lock.response_millis = response_millis;

            response_lock.response_timestamp = now;
        }
    }

    #[inline]
    pub fn proxy_mode(&self) -> ProxyMode {
        self.proxy_mode
    }

    // TODO: helper function to duplicate? needs to clear request_bytes, and all the atomics tho...
}

#[cfg(test)]
mod tests {
    use super::ValidatedRequest;
    use crate::block_number::{BlockNumOrHash, RequestBlocks};
    use alloy::primitives::U64;

    #[test]
    fn archive_retry_keeps_the_requested_bounds() {
        let point = ValidatedRequest {
            request_blocks: RequestBlocks::Point {
                block_needed: BlockNumOrHash::Num(U64::from(20)),
            },
            ..Default::default()
        };
        assert_eq!(point.min_block_needed(), None);
        assert_eq!(
            serde_json::to_value(&point).unwrap()["archive_request"],
            false
        );
        point.require_archive_history();
        assert_eq!(point.min_block_needed(), Some(U64::ZERO));
        assert_eq!(point.max_block_needed(), Some(U64::from(20)));
        assert_eq!(
            serde_json::to_value(&point).unwrap()["archive_request"],
            true
        );

        let range = ValidatedRequest {
            request_blocks: RequestBlocks::Range {
                from_block: BlockNumOrHash::Num(U64::from(10)),
                to_block: BlockNumOrHash::Num(U64::from(20)),
            },
            ..Default::default()
        };
        range.require_archive_history();
        assert_eq!(range.min_block_needed(), Some(U64::from(10)));
        assert_eq!(range.max_block_needed(), Some(U64::from(20)));
    }
}
