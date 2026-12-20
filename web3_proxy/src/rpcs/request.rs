use super::one::{RequestsByBlock, Web3Rpc};
use crate::errors::{Web3ProxyError, Web3ProxyResult};
use crate::jsonrpc::{
    self, JsonRpcErrorData, JsonRpcResultData, ParsedResponse, ResponsePayload, ValidatedRequest,
};
use alloy::providers::Provider;
use alloy::rpc::json_rpc::{Request as AlloyRequest, ResponsePayload as AlloyResponsePayload};
use anyhow::Context;
use derive_more::From;
use reqwest::StatusCode;
use sonic_rs::JsonValueTrait;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic;
use std::sync::Arc;
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::{timeout_at, Duration, Instant};
use tracing::{debug, error, info, trace, warn, Level};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BackendTransportFailure {
    HttpTimeout,
    HttpConnect,
    HttpStatus(StatusCode),
    HttpBody,
    HttpDecode,
    HttpRequest,
    HttpOther,
    Io {
        kind: std::io::ErrorKind,
        os_code: Option<i32>,
    },
    Alloy,
}

impl fmt::Display for BackendTransportFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HttpTimeout => formatter.write_str("http_timeout"),
            Self::HttpConnect => formatter.write_str("http_connect"),
            Self::HttpStatus(status) => write!(formatter, "http_status_{}", status.as_u16()),
            Self::HttpBody => formatter.write_str("http_body"),
            Self::HttpDecode => formatter.write_str("http_decode"),
            Self::HttpRequest => formatter.write_str("http_request"),
            Self::HttpOther => formatter.write_str("http_other"),
            Self::Io { kind, os_code } => {
                write!(formatter, "io_{kind:?}")?;
                if let Some(os_code) = os_code {
                    write!(formatter, "_{os_code}")?;
                }
                Ok(())
            }
            Self::Alloy => formatter.write_str("alloy_transport"),
        }
    }
}

fn backend_transport_failure(error: &Web3ProxyError) -> Option<BackendTransportFailure> {
    match error {
        Web3ProxyError::Reqwest(error) if error.is_timeout() => {
            Some(BackendTransportFailure::HttpTimeout)
        }
        Web3ProxyError::Reqwest(error) if error.is_connect() => {
            Some(BackendTransportFailure::HttpConnect)
        }
        Web3ProxyError::Reqwest(error) if error.is_status() => Some(
            BackendTransportFailure::HttpStatus(error.status().expect("status error has a status")),
        ),
        Web3ProxyError::Reqwest(error) if error.is_body() => {
            Some(BackendTransportFailure::HttpBody)
        }
        Web3ProxyError::Reqwest(error) if error.is_decode() => {
            Some(BackendTransportFailure::HttpDecode)
        }
        Web3ProxyError::Reqwest(error) if error.is_request() => {
            Some(BackendTransportFailure::HttpRequest)
        }
        Web3ProxyError::Reqwest(_) => Some(BackendTransportFailure::HttpOther),
        Web3ProxyError::Io(error) => Some(BackendTransportFailure::Io {
            kind: error.kind(),
            os_code: error.raw_os_error(),
        }),
        Web3ProxyError::AlloyTransport(_) => Some(BackendTransportFailure::Alloy),
        _ => None,
    }
}

fn history_error_for_request(
    request: &ValidatedRequest,
    error: &JsonRpcErrorData,
) -> Option<Web3ProxyError> {
    let unavailable_state = (error.message.starts_with("historical state ")
        && error.message.ends_with(" is not available"))
        || error
            .message
            .strip_prefix("state not available: historical state 0x")
            .is_some_and(|hash| {
                hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
            });
    if request.requires_log_history()
        && error.code == 4444
        && error.message == "pruned history unavailable"
    {
        Some(Web3ProxyError::LogHistoryRequired {
            min: request.min_block_needed(),
            max: request.max_block_needed(),
        })
    } else if (error.code == -32000 && unavailable_state)
        || (request.inner.method() == "eth_getProof"
            && ((error.code == -32000
                && error
                    .message
                    .starts_with("State proofs at historical block ")
                && error.message.ends_with(" are not supported"))
                || (error.code == 4444
                    && error.message == "distance to target block exceeds maximum proof window")))
    {
        Some(Web3ProxyError::ArchiveRequired {
            min: request.min_block_needed(),
            max: request.max_block_needed(),
        })
    } else {
        None
    }
}

#[derive(From)]
pub enum OpenRequestResult {
    Handle(OpenRequestHandle),
    /// An eligible backend has no free slot. Poll only after checking other backends.
    Busy(Pin<Box<dyn Future<Output = Web3ProxyResult<OpenRequestHandle>> + Send>>),
    /// Unable to start a request. Retry at the given time.
    RetryAt(Instant),
    /// The rpc are not synced, but they should be soon.
    /// You should wait for the given block number.
    /// TODO: should this return an OpenRequestHandle? that might recurse
    Lagged(Pin<Box<dyn Future<Output = Web3ProxyResult<Arc<Web3Rpc>>> + Send>>),
    /// Unable to start a request because no servers are synced or the necessary data has been pruned
    Failed,
}

/// Make RPC requests through this handle and drop it when you are done.
/// Opening this handle checks rate limits. Developers, try to keep opening a handle and using it as close together as possible
pub struct OpenRequestHandle {
    request: BackendRequest,
    permit: OwnedSemaphorePermit,
}

/// Request metadata and shared response checks, independent of slot ownership.
struct BackendRequest {
    web3_request: Arc<ValidatedRequest>,
    error_handler: RequestErrorHandler,
    rpc: Arc<Web3Rpc>,
    allow_unhealthy: bool,
}

/// Holds backend slots through the complete response body.
#[derive(Debug)]
pub(crate) struct ActiveRequestGuard {
    rpc: Arc<Web3Rpc>,
    _permit: OwnedSemaphorePermit,
}

impl ActiveRequestGuard {
    fn new(rpc: &Arc<Web3Rpc>, permit: OwnedSemaphorePermit) -> Self {
        rpc.active_requests
            .fetch_add(permit.num_permits(), atomic::Ordering::SeqCst);
        Self {
            rpc: rpc.clone(),
            _permit: permit,
        }
    }
}

impl Drop for ActiveRequestGuard {
    fn drop(&mut self) {
        self.rpc
            .active_requests
            .fetch_sub(self._permit.num_permits(), atomic::Ordering::SeqCst);
    }
}

/// Depending on the context, RPC errors require different handling.
#[derive(Copy, Clone, Debug, Default)]
pub enum RequestErrorHandler {
    /// Log at the trace level. Use when errors are expected.
    #[default]
    TraceLevel,
    /// Log at the debug level. Use when errors are expected.
    DebugLevel,
    /// Log at the info level. Use when errors are expected.
    InfoLevel,
    /// Log at the error level. Use when errors are bad.
    ErrorLevel,
    /// Log at the warn level. Use when errors do not cause problems.
    WarnLevel,
}

impl std::fmt::Debug for BackendRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackendRequest")
            .field("method", &self.web3_request.inner.method())
            .field("rpc", &self.rpc.name)
            .finish_non_exhaustive()
    }
}

impl From<Level> for RequestErrorHandler {
    fn from(level: Level) -> Self {
        match level {
            Level::DEBUG => RequestErrorHandler::DebugLevel,
            Level::ERROR => RequestErrorHandler::ErrorLevel,
            Level::INFO => RequestErrorHandler::InfoLevel,
            Level::TRACE => RequestErrorHandler::TraceLevel,
            Level::WARN => RequestErrorHandler::WarnLevel,
        }
    }
}

impl BackendRequest {
    fn delay_reuse_for(&self, duration: Duration) {
        self.delay_reuse_until(Instant::now() + duration);
    }

    fn delay_reuse_until(&self, retry_at: Instant) {
        self.rpc
            .hard_limit_until
            .as_ref()
            .unwrap()
            .send_if_modified(|current| {
                if *current >= retry_at {
                    false
                } else {
                    *current = retry_at;
                    true
                }
            });
    }

    fn check_submission(&self) -> Web3ProxyResult<()> {
        self.check_item_submission(&self.web3_request)
    }

    fn check_item_submission(&self, request: &ValidatedRequest) -> Web3ProxyResult<()> {
        if request.expired() {
            return Err(Web3ProxyError::Timeout(None));
        }
        if self.rpc.ipc_path.is_some() {
            if let Some(allowed) = &self.rpc.ipc_allowed_modules {
                let method = request.inner.method();
                if !method
                    .split_once('_')
                    .is_some_and(|(module, _)| allowed.iter().any(|allowed| allowed == module))
                {
                    return Err(Web3ProxyError::MethodNotFound(method.to_owned().into()));
                }
            }
        }
        if !self.rpc.can_submit(request, self.allow_unhealthy) {
            return Err(Web3ProxyError::NoHandleReady);
        }
        Ok(())
    }

    fn record_failover_cooldown(&self, duration: Duration) {
        let retry_at = Instant::now() + duration;
        {
            let mut current = self
                .rpc
                .failover_until
                .lock()
                .expect("failover cooldown lock poisoned");
            *current = Some(current.map_or(retry_at, |prior| prior.max(retry_at)));
        }
        self.delay_reuse_until(retry_at);
    }

    pub fn rate_limit_for(&self, duration: Duration) {
        if self.rpc.backup {
            debug!(?duration, "rate limited on {}!", self.rpc);
        } else {
            warn!(?duration, "rate limited on {}!", self.rpc);
        }
        self.record_failover_cooldown(duration);
    }

    /// Just get the response from the provider without any extra handling.
    /// This lets us use the try operator which makes it much easier to read
    async fn _request<R: JsonRpcResultData + serde::Serialize>(
        &self,
    ) -> Web3ProxyResult<jsonrpc::SingleResponse<R>> {
        self.record_attempts(std::iter::once(self.web3_request.as_ref()));
        let response = if self.rpc.ipc_path.is_some() {
            let provider = self
                .rpc
                .ipc_provider
                .load_full()
                .context("IPC provider is not connected")?;
            let query = provider.query();
            self.pubsub_request(&query).await
        } else if let (Some(url), Some(client)) = (self.rpc.http_url.clone(), &self.rpc.http_client)
        {
            // second, prefer the http provider
            let request = self
                .web3_request
                .inner
                .jsonrpc_request()
                .context("there should always be a request here")?;

            let body = sonic_rs::to_vec(request)?;
            let mut request_builder = client
                .post(url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body);
            if request.method == "eth_sendRawTransaction" {
                if let Some(ref request_id) = self.web3_request.request_id {
                    let mut headers = reqwest::header::HeaderMap::with_capacity(1);
                    let request_id = reqwest::header::HeaderValue::from_str(request_id)
                        .expect("request id should be a valid header");
                    headers.insert("x-amzn-trace-id", request_id);

                    // TODO: more headers for the various rpc protection modes

                    request_builder = request_builder.headers(headers);
                }
            }
            let response = request_builder.send().await?;

            if response.status() == StatusCode::TOO_MANY_REQUESTS {
                // TODO: how much should we actually rate limit?
                self.rate_limit_for(Duration::from_secs(1));
            }

            let response = response.error_for_status()?;

            let bytes = response.bytes().await?;
            let response: ParsedResponse<R> = sonic_rs::from_slice(&bytes)?;
            Ok(response.into())
        } else if let Some(pool) = self.rpc.ws_query_pool.load_full() {
            let query = pool.query();
            self.pubsub_request(&query).await
        } else {
            // this must be a test
            Err(anyhow::anyhow!("no provider configured!").into())
        };
        response
    }

    fn record_attempts<'a>(&self, requests: impl ExactSizeIterator<Item = &'a ValidatedRequest>) {
        let total = requests.len();
        let mut counts = RequestsByBlock::default();

        for request in requests {
            let mut response = request.response.lock().expect("response lock poisoned");
            response.backend_rpcs.push(self.rpc.clone());

            // A range ending at the head can still need historical data.
            if response.archive_request {
                counts.historical += 1;
            } else {
                let oldest = request
                    .request_blocks
                    .from_block()
                    .or_else(|| request.request_blocks.to_block());
                match oldest.zip(request.head_block.as_ref()) {
                    Some((oldest, head)) if oldest.num() < head.number() => counts.historical += 1,
                    Some((oldest, head)) if oldest.num() == head.number() => counts.latest += 1,
                    _ => counts.unknown += 1,
                }
            }
        }

        self.rpc.requests_by_block.add(counts);
        self.rpc
            .total_requests
            .fetch_add(total, atomic::Ordering::Relaxed);
    }

    fn record_batch(&self, requests: &[Arc<ValidatedRequest>]) {
        self.record_attempts(requests.iter().map(Arc::as_ref));
        self.rpc
            .backend_batch_requests
            .fetch_add(1, atomic::Ordering::Relaxed);
    }

    async fn pubsub_batch(
        &self,
        requests: &[Arc<ValidatedRequest>],
    ) -> Web3ProxyResult<Vec<ParsedResponse>> {
        let pool = if self.rpc.ipc_native_batches {
            self.rpc.ipc_provider.load_full()
        } else {
            self.rpc.ws_query_pool.load_full()
        }
        .context("pubsub query pool is not connected")?;
        let query = pool.query_weighted(requests.len());
        let client = query.client();
        // Reuse the first call's sample to correlate all three stages.
        let sample = self
            .rpc
            .ipc_native_batches
            .then_some(self.web3_request.perf_sample)
            .flatten();
        let backend = &self.rpc.name;
        let mut encoding = crate::perf::Stage::new(sample, "ipc_batch_encode", backend);
        let mut positions = hashbrown::HashMap::with_capacity(requests.len());
        let mut calls = Vec::with_capacity(requests.len());
        for (index, item) in requests.iter().enumerate() {
            let request = item
                .inner
                .jsonrpc_request()
                .context("batch item lacks JSON-RPC data")?;
            let encoded_params = sonic_rs::to_string(&request.params)?;
            let params: &serde_json::value::RawValue =
                serde_json::from_str(&encoded_params).map_err(anyhow::Error::from)?;
            let id = client.next_id();
            positions.insert(id.clone(), index);
            calls.push(
                AlloyRequest::new(request.method.clone(), id, params)
                    .serialize()
                    .map_err(anyhow::Error::from)?,
            );
        }
        encoding.finish();
        drop(encoding);
        let frontend = client
            .pubsub_frontend()
            .context("IPC pubsub service is not connected")?;
        self.record_batch(requests);
        let mut exchange = crate::perf::Stage::new(sample, "ipc_batch_exchange", backend);
        let replies = frontend.send_wire_batch(calls).await?;
        exchange.finish();
        drop(exchange);
        let mut decoding = crate::perf::Stage::new(sample, "ipc_batch_decode", backend);
        let mut ordered: Vec<Option<ParsedResponse>> = (0..requests.len()).map(|_| None).collect();
        for reply in replies {
            let index = positions
                .remove(&reply.id)
                .context("unknown or duplicate pubsub batch reply ID")?;
            let id = Default::default();
            let parsed = match reply.payload {
                AlloyResponsePayload::Success(result) => {
                    ParsedResponse::from_result(sonic_rs::from_str(result.get())?, id)
                }
                AlloyResponsePayload::Failure(error) => ParsedResponse::from_error(
                    JsonRpcErrorData {
                        code: error.code,
                        message: error.message,
                        data: error
                            .data
                            .map(|value| sonic_rs::from_str(value.get()))
                            .transpose()?,
                    },
                    id,
                ),
            };
            ordered[index] = Some(parsed);
        }
        let responses = ordered
            .into_iter()
            .map(|item| {
                item.context("missing pubsub batch reply")
                    .map_err(Into::into)
            })
            .collect::<Web3ProxyResult<Vec<_>>>()?;
        decoding.finish();
        Ok(responses)
    }

    fn check_batch_responses(
        &self,
        responses: impl IntoIterator<Item = ParsedResponse>,
        requests: &[Arc<ValidatedRequest>],
        started_at: Instant,
    ) -> Vec<Web3ProxyResult<ParsedResponse>> {
        let completed_at = Instant::now();
        let mut successful_items = 0;
        let results = responses
            .into_iter()
            .zip(requests)
            .map(|(mut response, item)| {
                response.id = item.id();
                let handle = BackendRequest {
                    web3_request: item.clone(),
                    error_handler: self.error_handler,
                    rpc: self.rpc.clone(),
                    allow_unhealthy: self.allow_unhealthy,
                };
                match handle.check_response(Ok(response.into()), started_at, completed_at, false) {
                    Ok(jsonrpc::SingleResponse::Parsed(response)) => {
                        successful_items += usize::from(matches!(
                            response.payload,
                            ResponsePayload::Success { .. }
                        ));
                        Ok(response)
                    }
                    Err(error) => Err(error),
                }
            })
            .collect();

        // Every item shares the same backend exchange and contributes its
        // real latency to the per-call median. Repeating the normalized sample
        // for each successful item with one completion time adds no EWMA weight.
        if successful_items != 0 {
            let elapsed = completed_at.duration_since(started_at);
            let observation = if self.rpc.batch_peak_ewma_per_item {
                elapsed
                    .div_f64(successful_items as f64)
                    .max(Duration::from_nanos(1))
            } else {
                elapsed
            };
            let sample = requests.iter().find_map(|item| item.perf_sample);
            let mut timing =
                crate::perf::Stage::new(sample, "batch_peak_ewma_enqueue", &self.rpc.name);
            self.rpc
                .peak_latency_for(true)
                .unwrap()
                .report_at(observation, completed_at);
            timing.finish();
        }
        results
    }

    async fn pubsub_request<R: JsonRpcResultData>(
        &self,
        provider: &alloy::providers::RootProvider,
    ) -> Web3ProxyResult<jsonrpc::SingleResponse<R>> {
        let method = self.web3_request.inner.method();
        let params = self.web3_request.inner.params();
        let params = sonic_rs::to_string(params)?;
        let params =
            serde_json::value::RawValue::from_string(params).map_err(anyhow::Error::from)?;

        let response = match provider
            .raw_request_dyn(method.to_string().into(), &params)
            .await
        {
            Ok(value) => {
                let value = match (
                    method,
                    self.rpc.ipc_path.as_ref(),
                    self.rpc.ipc_allowed_modules.as_ref(),
                ) {
                    ("rpc_modules", Some(_), Some(allowed)) => {
                        let mut modules: hashbrown::HashMap<String, String> =
                            sonic_rs::from_str(value.get())?;
                        modules.retain(|module, _| allowed.contains(module));
                        sonic_rs::from_str::<R>(&sonic_rs::to_string(&modules)?)?
                    }
                    _ => sonic_rs::from_str::<R>(value.get())?,
                };
                jsonrpc::ParsedResponse::from_result(value, self.web3_request.id())
            }
            Err(transport_error) => match JsonRpcErrorData::try_from(&transport_error) {
                Ok(x) => jsonrpc::ParsedResponse::from_error(x, self.web3_request.id()),
                Err(err) => {
                    warn!(?err, "error from {}", self.rpc);

                    return Err(transport_error.into());
                }
            },
        };

        Ok(response.into())
    }

    fn check_transport_error(&self, error: &Web3ProxyError, start: Instant) {
        if let Some(transport_failure) = backend_transport_failure(error) {
            warn!(rpc = %self.rpc, method = %self.web3_request.inner.method(),
                transport_failure = %transport_failure, elapsed_ms = start.elapsed().as_millis(),
                "backend transport failed; delaying reuse");
            if matches!(
                transport_failure,
                BackendTransportFailure::HttpConnect
                    | BackendTransportFailure::Io {
                        kind: std::io::ErrorKind::ConnectionRefused
                            | std::io::ErrorKind::NotConnected,
                        ..
                    }
            ) {
                self.record_failover_cooldown(Duration::from_secs(1));
            } else {
                self.delay_reuse_for(Duration::from_secs(1));
            }
        }
    }

    fn check_response<R: JsonRpcResultData>(
        &self,
        mut response: Web3ProxyResult<jsonrpc::SingleResponse<R>>,
        start: Instant,
        completed_at: Instant,
        report_peak: bool,
    ) -> Web3ProxyResult<jsonrpc::SingleResponse<R>> {
        if let Err(error) = &response {
            self.check_transport_error(error, start);
        }
        // Validate identity before recording a successful backend timing.
        response = response.and_then(|response| {
            let jsonrpc::SingleResponse::Parsed(parsed) = &response;
            let actual: sonic_rs::Value = sonic_rs::from_str(&sonic_rs::to_string(&parsed.id)?)?;
            let expected: sonic_rs::Value =
                sonic_rs::from_str(&sonic_rs::to_string(&self.web3_request.id())?)?;
            if actual != expected {
                return Err(anyhow::anyhow!("backend response ID mismatch").into());
            }
            Ok(response)
        });
        if self.web3_request.expired() {
            return Err(Web3ProxyError::Timeout(None));
        }
        let latency = completed_at.duration_since(start);

        trace!(
            "response from {} for {}: {:?}",
            self.rpc,
            self.web3_request,
            response,
        );

        // TODO: move this to a helper function?
        // true if we got a jsonrpc result. a jsonrpc error or other error is false.
        // TODO: counters for errors vs jsonrpc vs success?
        let response_is_success = match &response {
            Ok(jsonrpc::SingleResponse::Parsed(x, ..)) => {
                matches!(&x.payload, ResponsePayload::Success { .. })
            }
            Err(_) => false,
        };

        if response_is_success {
            // Both reporters enqueue without waiting. Their existing workers process
            // the samples; another task per response only delays that submission.
            let mut timing = crate::perf::Stage::new(
                self.web3_request.perf_sample,
                "latency_report_enqueue",
                &self.rpc.name,
            );
            if report_peak {
                self.rpc
                    .peak_latency_for(self.web3_request.batch_item)
                    .unwrap()
                    .report_at(latency, completed_at);
            }
            self.rpc.median_latency.as_ref().unwrap().record(latency);
            timing.finish();
        } else {
            // only save reverts for some types of calls
            // we do **NOT** use self.error_handler here because it might have been modified
            let error_handler = self.error_handler;

            enum ResponseType {
                Error,
                Revert,
                RateLimited,
            }

            let response_type: ResponseType = match &response {
                Ok(jsonrpc::SingleResponse::Parsed(x, ..)) => match &x.payload {
                    ResponsePayload::Success { .. } => unreachable!(),
                    ResponsePayload::Error { error } => {
                        trace!(?error, "jsonrpc error data");

                        if self.web3_request.inner.method() == "eth_sendRawTransaction"
                            && error.is_known_transaction()
                        {
                            // Preserve the reply for App's decoded transaction hash
                            // and pending notification, without a success sample.
                            ResponseType::Error
                        } else if error.code == -32601 {
                            // JSON-RPC defines this code independently of the
                            // backend's wording, casing, or localization.
                            response = Err(Web3ProxyError::MethodNotFound(
                                self.web3_request.inner.method().to_string().into(),
                            ));
                            ResponseType::Error
                        } else if let Some(history_error) =
                            history_error_for_request(&self.web3_request, error)
                        {
                            response = Err(history_error);
                            ResponseType::Error
                        } else if error.is_execution_revert() {
                            ResponseType::Revert
                        } else if error.code == StatusCode::TOO_MANY_REQUESTS.as_u16() as i64 {
                            response = Err(Web3ProxyError::JsonRpcErrorData(error.clone()));
                            ResponseType::RateLimited
                        } else {
                            // TODO! THIS HAS TOO MANY FALSE POSITIVES! Theres another spot in the code that checks for things.
                            // if error.message.contains("limit") || error.message.contains("request") {
                            //     self.rate_limit_for(Duration::from_secs(1));
                            // }

                            match error.code {
                                -32603 => {
                                    response = Err(Web3ProxyError::JsonRpcErrorData(error.clone()));
                                    ResponseType::Error
                                }
                                -32000 => {
                                    if error.message.contains("MDBX_PANIC:") {
                                        response = Err(Web3ProxyError::MdbxPanic(
                                            self.rpc.name.clone(),
                                            error.message.clone(),
                                        ));
                                    } else {
                                        // TODO: regex?
                                        let archive_prefixes = [
                                            "header not found",
                                            "header for hash not found",
                                            "missing trie node",
                                        ];
                                        for prefix in archive_prefixes {
                                            if error.message.starts_with(prefix) {
                                                // TODO: what error?
                                                response = Err(Web3ProxyError::ArchiveRequired {
                                                    min: self.web3_request.min_block_needed(),
                                                    max: self.web3_request.max_block_needed(),
                                                });
                                                break;
                                            }
                                        }
                                    }

                                    ResponseType::Error
                                }
                                -32001 => {
                                    if error.message == "Exceeded the quota usage" {
                                        response =
                                            Err(Web3ProxyError::JsonRpcErrorData(error.clone()));
                                        ResponseType::RateLimited
                                    } else {
                                        ResponseType::Error
                                    }
                                }
                                -32005 => {
                                    if error.message == "rate limit exceeded" {
                                        response =
                                            Err(Web3ProxyError::JsonRpcErrorData(error.clone()));
                                        ResponseType::RateLimited
                                    } else {
                                        ResponseType::Error
                                    }
                                }
                                _ => ResponseType::Error,
                            }
                        }
                    }
                },
                Err(_) => ResponseType::Error,
            };

            if matches!(response_type, ResponseType::RateLimited) {
                // TODO: how long?
                self.rate_limit_for(Duration::from_secs(1));
            }

            match error_handler {
                RequestErrorHandler::DebugLevel => {
                    // TODO: think about this revert check more. sometimes we might want reverts logged so this needs a flag
                    if matches!(response_type, ResponseType::Revert) {
                        trace!(
                            rpc=%self.rpc,
                            %self.web3_request,
                            ?response,
                            "revert",
                        );
                    } else {
                        debug!(
                            rpc=%self.rpc,
                            %self.web3_request,
                            ?response,
                            "bad response",
                        );
                    }
                }
                RequestErrorHandler::InfoLevel => {
                    info!(
                        rpc=%self.rpc,
                        %self.web3_request,
                        ?response,
                        "bad response",
                    );
                }
                RequestErrorHandler::TraceLevel => {
                    trace!(
                        rpc=%self.rpc,
                        %self.web3_request,
                        ?response,
                        "bad response",
                    );
                }
                RequestErrorHandler::ErrorLevel => {
                    // TODO: only include params if not running in release mode
                    error!(
                        rpc=%self.rpc,
                        %self.web3_request,
                        ?response,
                        "bad response",
                    );
                }
                RequestErrorHandler::WarnLevel => {
                    // TODO: only include params if not running in release mode
                    warn!(
                        rpc=%self.rpc,
                        %self.web3_request,
                        ?response,
                        "bad response",
                    );
                }
            }
        }

        response
    }
}

impl OpenRequestHandle {
    pub(super) fn new(
        web3_request: Arc<ValidatedRequest>,
        rpc: Arc<Web3Rpc>,
        error_handler: Option<RequestErrorHandler>,
        allow_unhealthy: bool,
        permit: OwnedSemaphorePermit,
    ) -> Self {
        Self {
            request: BackendRequest {
                web3_request,
                rpc,
                error_handler: error_handler.unwrap_or_default(),
                allow_unhealthy,
            },
            permit,
        }
    }

    pub fn connection_name(&self) -> String {
        self.request.rpc.name.clone()
    }
    pub fn clone_connection(&self) -> Arc<Web3Rpc> {
        self.request.rpc.clone()
    }
    pub fn batch_capacity(&self) -> usize {
        self.request.rpc.request_permits.max_concurrent_requests()
    }
    pub fn reserve_batch_size(&mut self, desired: usize) -> usize {
        if !self.supports_batch() {
            return 1;
        }
        let permits = &self.request.rpc.request_permits;
        let size = desired.min(permits.max_backend_batch_items());
        if !self.request.rpc.supports_pubsub_batch() {
            return size;
        }
        // Keep the pubsub admission budget in logical calls even when several
        // calls share a frame. A partial reservation can still be dispatched.
        if let Some(additional) = permits.try_reserve_additional(size.saturating_sub(1)) {
            self.permit.merge(additional);
        }
        self.permit.num_permits()
    }
    pub fn supports_batch(&self) -> bool {
        self.request.rpc.supports_batch()
    }

    /// Hold the backend permit through the complete body read and validation.
    pub async fn request<R: JsonRpcResultData>(
        self,
    ) -> Web3ProxyResult<jsonrpc::SingleResponse<R>> {
        let Self { request, permit } = self;
        request.check_submission()?;
        let _active = ActiveRequestGuard::new(&request.rpc, permit);
        let mut timing = crate::perf::Stage::new(
            request.web3_request.perf_sample,
            "backend",
            &request.rpc.name,
        );
        let start = Instant::now();
        let response = timeout_at(request.web3_request.expire_at(), request._request())
            .await
            .unwrap_or_else(|error| Err(error.into()));
        let result = request.check_response(response, start, Instant::now(), true);
        timing.finish();
        result
    }

    /// Send one physical request, batching calls when the transport supports it.
    /// Failures leave unfinished calls in the scheduler's queue for recovery.
    pub async fn request_batch(
        self,
        requests: &[Arc<ValidatedRequest>],
    ) -> Web3ProxyResult<Vec<Web3ProxyResult<ParsedResponse>>> {
        let deadline = requests
            .iter()
            .map(|request| request.expire_at())
            .min()
            .context("backend packet must contain requests")?;
        let Self {
            mut request,
            mut permit,
        } = self;
        request.web3_request = requests[0].clone();
        if request.rpc.supports_pubsub_batch() {
            let reserved = permit.num_permits();
            if requests.len() > reserved {
                return Err(Web3ProxyError::NoHandleReady);
            }
            if requests.len() < reserved {
                drop(permit.split(reserved - requests.len()));
            }
        }
        if !request.rpc.supports_batch()
            || (request.rpc.supports_pubsub_batch() && requests.len() == 1)
        {
            if requests.len() != 1 {
                return Err(
                    anyhow::anyhow!("backend transport requires one call per request").into(),
                );
            }
            return match (Self { request, permit }).request().await? {
                jsonrpc::SingleResponse::Parsed(response) => Ok(vec![Ok(response)]),
            };
        }
        request.check_submission()?;
        for item in &requests[1..] {
            request.check_item_submission(item)?;
        }
        if Instant::now() >= deadline {
            return Err(Web3ProxyError::Timeout(None));
        }
        let _active = ActiveRequestGuard::new(&request.rpc, permit);
        let started_at = Instant::now();
        let result = timeout_at(deadline, async {
            if request.rpc.supports_pubsub_batch() {
                let responses = request.pubsub_batch(requests).await?;
                return Ok(request.check_batch_responses(responses, requests, started_at));
            }
            let client = request
                .rpc
                .http_client
                .as_ref()
                .context("backend batch requires HTTP")?;
            let url = request
                .rpc
                .http_url
                .clone()
                .context("backend batch requires HTTP URL")?;
            // A packet can wait behind another request until its deadline.
            if Instant::now() >= deadline {
                return Err(Web3ProxyError::Timeout(None));
            }
            let packet = requests
                .iter()
                .enumerate()
                .map(|(index, request)| {
                    let mut call = request
                        .inner
                        .jsonrpc_request()
                        .expect("batch request contains JSON-RPC data")
                        .clone();
                    call.id =
                        sonic_rs::to_lazyvalue(&(index as u64 + 1)).expect("numeric IDs serialize");
                    call
                })
                .collect::<Vec<_>>();
            let body = sonic_rs::to_vec(&packet)?;
            request.record_batch(requests);
            let response = client
                .post(url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body)
                .send()
                .await?;
            if response.status() == StatusCode::TOO_MANY_REQUESTS {
                request.rate_limit_for(Duration::from_secs(1));
            }
            let bytes = response.error_for_status()?.bytes().await?;
            let responses: Vec<ParsedResponse> = sonic_rs::from_slice(&bytes)?;
            let mut matched: Vec<Option<ParsedResponse>> =
                (0..requests.len()).map(|_| None).collect();
            for response in responses {
                let id = response
                    .id
                    .as_u64()
                    .context("invalid backend batch response ID")?;
                let slot = id
                    .checked_sub(1)
                    .and_then(|id| usize::try_from(id).ok())
                    .and_then(|index| matched.get_mut(index))
                    .context("unknown backend batch response ID")?;
                if slot.replace(response).is_some() {
                    return Err(anyhow::anyhow!("duplicate backend batch response ID").into());
                }
            }
            if matched.iter().any(Option::is_none) {
                return Err(anyhow::anyhow!("missing backend batch response ID").into());
            }
            let responses = matched
                .into_iter()
                .map(|reply| reply.expect("all IDs were matched"));
            Ok(request.check_batch_responses(responses, requests, started_at))
        })
        .await;
        let result = match result {
            Ok(result) => result,
            Err(error) => Err(error.into()),
        };
        if Instant::now() >= deadline {
            return Err(Web3ProxyError::Timeout(None));
        }
        if let Err(error) = &result {
            request.check_transport_error(error, started_at);
            if !matches!(error, Web3ProxyError::Timeout(_)) {
                // Invalid IDs and rejected batch bodies are backend protocol failures too.
                request.delay_reuse_for(Duration::from_secs(1));
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::{backend_transport_failure, history_error_for_request, BackendRequest};
    use crate::block_number::{BlockNumOrHash, RequestBlocks};
    use crate::errors::Web3ProxyError;
    use crate::jsonrpc::{JsonRpcErrorData, RequestOrMethod, SingleRequest, ValidatedRequest};
    use crate::rpcs::blockchain::BlockHeader;
    use crate::rpcs::one::{RequestPermits, Web3Rpc};
    use alloy::primitives::U64;
    use alloy::rpc::types::Header;
    use axum::extract::State;
    use axum::http::header::CONTENT_TYPE;
    use axum::{routing::post, Router};
    use sonic_rs::{json, OwnedLazyValue};
    use std::sync::Arc;
    use tokio::net::TcpListener;
    use tokio::sync::{mpsc, watch, Semaphore};
    use tokio::time::{timeout, Duration, Instant};

    #[derive(Clone)]
    struct HeldRequestState {
        started: mpsc::UnboundedSender<()>,
        release: Arc<Semaphore>,
    }

    async fn held_json_rpc_request(
        State(state): State<HeldRequestState>,
    ) -> ([(axum::http::HeaderName, &'static str); 1], &'static str) {
        state.started.send(()).unwrap();
        state.release.acquire().await.unwrap().forget();

        (
            [(CONTENT_TYPE, "application/json")],
            r#"{"jsonrpc":"2.0","id":1,"result":"0x1"}"#,
        )
    }

    async fn held_json_rpc_batch(
        State(state): State<HeldRequestState>,
    ) -> ([(axum::http::HeaderName, &'static str); 1], &'static str) {
        state.started.send(()).unwrap();
        state.release.acquire().await.unwrap().forget();

        (
            [(CONTENT_TYPE, "application/json")],
            r#"[{"jsonrpc":"2.0","id":1,"result":"0x1"},{"jsonrpc":"2.0","id":2,"result":"0x1"}]"#,
        )
    }

    fn request(method: &'static str) -> Arc<ValidatedRequest> {
        Arc::new(ValidatedRequest {
            inner: RequestOrMethod::Method(method.into(), 0),
            ..Default::default()
        })
    }

    #[tokio::test]
    async fn backend_attempt_stats_distinguish_latest_and_historical_blocks() {
        let mut header: Header = Default::default();
        header.inner.number = 200;
        let head = BlockHeader::new(Arc::new(header));
        let latest = Arc::new(ValidatedRequest {
            request_blocks: RequestBlocks::Point {
                block_needed: (&head).into(),
            },
            head_block: Some(head.clone()),
            ..Default::default()
        });
        let historical = Arc::new(ValidatedRequest {
            request_blocks: RequestBlocks::Range {
                from_block: BlockNumOrHash::Num(U64::from(50)),
                to_block: (&head).into(),
            },
            head_block: Some(head),
            ..Default::default()
        });
        let unknown = request("eth_getTransactionByHash");
        let rpc = Arc::new(Web3Rpc {
            head_block_sender: Some(watch::channel(None).0),
            median_latency: Some(latency::RollingQuantileLatency::spawn_median(1).await),
            peak_latency: Some(latency::PeakEwmaLatency::spawn(
                Duration::from_secs(15),
                1,
                Duration::from_secs(1),
            )),
            ..Default::default()
        });
        let backend = BackendRequest {
            web3_request: latest.clone(),
            rpc: rpc.clone(),
            error_handler: Default::default(),
            allow_unhealthy: false,
        };

        // An attempt counts even when the backend fails to return a response.
        assert!(backend._request::<Arc<OwnedLazyValue>>().await.is_err());
        backend.record_batch(&[unknown.clone(), historical, latest]);
        unknown.response.lock().unwrap().archive_request = true;
        backend.record_attempts(std::iter::once(unknown.as_ref()));

        let status = serde_json::to_value(&*rpc).unwrap();
        assert_eq!(status["total_requests"], 5);
        assert_eq!(status["backend_batch_requests"], 1);
        assert_eq!(
            status["requests_by_block"],
            serde_json::json!({"latest": 2, "historical": 2, "unknown": 1})
        );
    }

    #[test]
    fn geth_pruned_log_history_error_retries_only_log_requests() {
        let error = JsonRpcErrorData {
            code: 4444,
            message: "pruned history unavailable".into(),
            data: None,
        };

        assert!(matches!(
            history_error_for_request(&request("eth_getLogs"), &error),
            Some(Web3ProxyError::LogHistoryRequired { .. })
        ));
        assert!(history_error_for_request(&request("eth_getCode"), &error).is_none());

        let different_error = JsonRpcErrorData {
            code: 4444,
            message: "different backend error".into(),
            data: None,
        };
        assert!(history_error_for_request(&request("eth_getLogs"), &different_error).is_none());
    }

    #[test]
    fn geth_unavailable_historical_state_preserves_point_block() {
        let block = U64::from(42);
        let request = ValidatedRequest {
            request_blocks: RequestBlocks::Point {
                block_needed: BlockNumOrHash::Num(block),
            },
            inner: RequestOrMethod::Method("eth_call".into(), 0),
            ..Default::default()
        };
        for message in [
            "historical state d6997db457c1dea1a45c5913d6edb6d92dd81851615ae86c410484b28cd0ef51 is not available",
            "historical state is not available",
            "state not available: historical state 0x6e5d11f01800eeb8114a2bf55958935a632bc2b4702f0390004ecee3b1949e47",
        ] {
            let error = JsonRpcErrorData {
                code: -32000,
                message: message.into(),
                data: None,
            };
            assert!(matches!(
                history_error_for_request(&request, &error),
                Some(Web3ProxyError::ArchiveRequired { min, max })
                    if min.is_none() && max == Some(block)
            ));
        }
    }

    #[test]
    fn other_historical_state_errors_do_not_request_archive() {
        for (code, message) in [
            (-32602, "historical state is not available"),
            (-32603, "historical state is not available"),
            (3, "historical state is not available"),
            (-32000, "historical state is corrupt"),
            (-32000, "unauthorized: historical state is not available"),
            (-32000, "state not available: historical state corrupt"),
            (-32000, "state not available: historical state 0x1234"),
            (
                3,
                "state not available: historical state 0x6e5d11f01800eeb8114a2bf55958935a632bc2b4702f0390004ecee3b1949e47",
            ),
            (
                -32000,
                "state not available: historical state 0x6e5d11f01800eeb8114a2bf55958935a632bc2b4702f0390004ecee3b1949e47: execution reverted",
            ),
            (
                -32000,
                "historical state is not available: execution reverted",
            ),
        ] {
            let error = JsonRpcErrorData {
                code,
                message: message.into(),
                data: None,
            };
            assert!(history_error_for_request(&request("eth_call"), &error).is_none());
        }
    }

    #[tokio::test]
    async fn backend_rate_limit_is_returned_as_a_retryable_request_error() {
        let router = Router::new().route(
            "/",
            post(|| async {
                (
                    [(CONTENT_TYPE, "application/json")],
                    r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"rate limit exceeded"}}"#,
                )
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let (hard_limit_until, _) = watch::channel(Instant::now());
        let rpc = Arc::new(Web3Rpc {
            name: "rate-limited".into(),
            http_client: Some(reqwest::Client::new()),
            http_url: Some(format!("http://{address}").parse().unwrap()),
            hard_limit_until: Some(hard_limit_until),
            ..Default::default()
        });
        let request = ValidatedRequest::new_internal("eth_getLogs".into(), &json!([]), None, None)
            .await
            .unwrap();

        let response = rpc
            .wait_for_request_handle(&request, None, true)
            .await
            .unwrap()
            .request::<Arc<OwnedLazyValue>>()
            .await;

        assert!(matches!(
            response,
            Err(Web3ProxyError::JsonRpcErrorData(error))
                if error.code == -32005 && error.message == "rate limit exceeded"
        ));
        server.abort();
    }

    #[tokio::test]
    async fn backend_transport_failure_temporarily_limits_the_backend() {
        let (hard_limit_until, hard_limit_receiver) = watch::channel(Instant::now());
        let rpc = Arc::new(Web3Rpc {
            name: "unreachable".into(),
            http_client: Some(reqwest::Client::new()),
            http_url: Some("http://127.0.0.1:1".parse().unwrap()),
            hard_limit_until: Some(hard_limit_until),
            ..Default::default()
        });
        let request = ValidatedRequest::new_internal("eth_call".into(), &json!([]), None, None)
            .await
            .unwrap();

        let response = rpc
            .wait_for_request_handle(&request, None, true)
            .await
            .unwrap()
            .request::<Arc<OwnedLazyValue>>()
            .await;

        assert!(response.is_err());
        assert!(
            *hard_limit_receiver.borrow() > Instant::now(),
            "a transport failure should delay reuse of the failing backend"
        );
    }

    #[tokio::test]
    async fn backend_transport_diagnostic_classifies_connect_without_exposing_the_url() {
        let secret_url = "http://127.0.0.1:1/private-backend-token";
        let error = reqwest::Client::new()
            .get(secret_url)
            .send()
            .await
            .expect_err("the closed local port must refuse the connection");

        let diagnostic = backend_transport_failure(&Web3ProxyError::Reqwest(error))
            .expect("reqwest failures must have transport diagnostics")
            .to_string();

        assert_eq!(diagnostic, "http_connect");
        assert!(!diagnostic.contains("private-backend-token"));
    }

    #[tokio::test]
    async fn response_latency_submission_is_immediate_and_bounded() {
        let rpc = Arc::new(Web3Rpc {
            name: "latency-submission".into(),
            peak_latency: Some(latency::PeakEwmaLatency::spawn(
                Duration::from_secs(15),
                1,
                Duration::from_secs(1),
            )),
            median_latency: Some(latency::RollingQuantileLatency::spawn_median(1).await),
            ..Default::default()
        });
        let web3_request =
            ValidatedRequest::new_internal("eth_call".into(), &json!([]), None, None)
                .await
                .unwrap();
        let backend = super::BackendRequest {
            web3_request,
            error_handler: Default::default(),
            rpc: rpc.clone(),
            allow_unhealthy: false,
        };
        // Do not yield on this current-thread runtime. A completed response must
        // enqueue its sample even before another Tokio task can be scheduled.
        for _ in 0..2 {
            let response = crate::jsonrpc::ParsedResponse::from_result(
                sonic_rs::to_lazyvalue(&"0x1").unwrap(),
                backend.web3_request.id(),
            );
            backend
                .check_response(Ok(response.into()), Instant::now(), Instant::now(), true)
                .unwrap();
        }
        let mismatch = crate::jsonrpc::ParsedResponse::from_result(
            sonic_rs::to_lazyvalue(&"0x1").unwrap(),
            sonic_rs::to_lazyvalue(&"wrong-id").unwrap(),
        );
        assert!(backend
            .check_response(Ok(mismatch.into()), Instant::now(), Instant::now(), true)
            .is_err());
        let peak = rpc.peak_latency.as_ref().unwrap().queue_stats();
        assert_eq!(peak.used_capacity, 1);
        assert_eq!(peak.dropped_full, 1);
        assert_eq!(peak.dropped_closed, 0);
        // The median's separate burst queue can still accept both samples.
        let median = rpc.median_latency.as_ref().unwrap().queue_stats();
        assert_eq!(median.used_capacity, 2);
        assert_eq!(median.dropped_full, 0);
        assert_eq!(median.dropped_closed, 0);
    }

    #[tokio::test]
    async fn peak_ewma_records_one_sample_per_successful_batch_exchange() {
        #[derive(Clone)]
        struct Writer(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Writer {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let rpc = Arc::new(Web3Rpc {
            peak_latency: Some(latency::PeakEwmaLatency::spawn(
                Duration::from_secs(15),
                1,
                Duration::from_secs(1),
            )),
            median_latency: Some(latency::RollingQuantileLatency::spawn_median(8).await),
            ..Default::default()
        });
        let request = ValidatedRequest::new_internal("eth_call".into(), &json!([]), None, None)
            .await
            .unwrap();
        let mut requests = vec![request.clone()];
        for id in [10, 11] {
            let mut item =
                ValidatedRequest::new_internal("eth_call".into(), &json!([]), None, None)
                    .await
                    .unwrap();
            Arc::get_mut(&mut item).unwrap().perf_sample = std::num::NonZeroU64::new(id);
            requests.push(item);
        }
        let backend = super::BackendRequest {
            web3_request: request.clone(),
            error_handler: Default::default(),
            rpc: rpc.clone(),
            allow_unhealthy: false,
        };
        let success = || {
            crate::jsonrpc::ParsedResponse::from_result(
                Arc::new(sonic_rs::to_lazyvalue(&"0x1").unwrap()),
                request.id(),
            )
        };

        let output = Arc::new(std::sync::Mutex::new(Vec::new()));
        let writer = Writer(output.clone());
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(move || writer.clone())
            .finish();
        let _subscriber = tracing::subscriber::set_default(subscriber);
        let responses = backend.check_batch_responses(
            [success(), success(), success()],
            &requests,
            Instant::now(),
        );
        assert!(responses.iter().all(Result::is_ok));
        let peak = rpc.peak_latency.as_ref().unwrap().queue_stats();
        assert_eq!(peak.used_capacity, 1);
        assert_eq!(peak.dropped_full, 0);
        let median = rpc.median_latency.as_ref().unwrap().queue_stats();
        assert_eq!(median.used_capacity, 3);

        let revert = || {
            crate::jsonrpc::ParsedResponse::from_error(
                JsonRpcErrorData {
                    code: 3,
                    message: "execution reverted".into(),
                    data: None,
                },
                request.id(),
            )
        };
        let responses = backend.check_batch_responses(
            [revert(), revert(), revert()],
            &requests,
            Instant::now(),
        );
        assert!(responses.iter().all(Result::is_ok));
        let peak = rpc.peak_latency.as_ref().unwrap().queue_stats();
        assert_eq!(peak.used_capacity, 1);
        assert_eq!(peak.dropped_full, 0);
        assert_eq!(
            rpc.median_latency
                .as_ref()
                .unwrap()
                .queue_stats()
                .used_capacity,
            3
        );
        assert!(latency::flush_diagnostics(Duration::from_secs(2)));
        let output = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        let mut shared = output
            .lines()
            .filter(|line| line.contains("batch_peak_ewma_enqueue"));
        let event = shared
            .next()
            .expect("sampled batch must time its shared enqueue");
        assert!(event.contains("sample=10") && event.contains("complete=true"));
        assert!(shared.next().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn batch_throughput_score_uses_successful_items_and_leaves_single_score_alone() {
        let duration = Duration::from_millis;
        async fn observe(per_item: bool, milliseconds: u64, successes: usize) -> Duration {
            let peak =
                || latency::PeakEwmaLatency::spawn(Duration::from_secs(15), 8, Duration::ZERO);
            let rpc = Arc::new(Web3Rpc {
                peak_latency: Some(peak()),
                batch_peak_latency: Some(peak()),
                batch_peak_ewma_per_item: per_item,
                median_latency: Some(latency::RollingQuantileLatency::spawn_median(8).await),
                ..Default::default()
            });
            let request = ValidatedRequest::new_internal("eth_call".into(), &json!([]), None, None)
                .await
                .unwrap();
            let backend = super::BackendRequest {
                web3_request: request.clone(),
                error_handler: Default::default(),
                rpc: rpc.clone(),
                allow_unhealthy: false,
            };
            let requests = [request.clone(), request.clone(), request.clone()];
            let replies = (0..requests.len()).map(|index| {
                if index < successes {
                    crate::jsonrpc::ParsedResponse::from_result(
                        Arc::new(sonic_rs::to_lazyvalue(&"0x1").unwrap()),
                        request.id(),
                    )
                } else {
                    crate::jsonrpc::ParsedResponse::from_error(
                        JsonRpcErrorData {
                            code: 3,
                            message: "execution reverted".into(),
                            data: None,
                        },
                        request.id(),
                    )
                }
            });
            assert_eq!(
                backend
                    .check_batch_responses(
                        replies,
                        &requests,
                        Instant::now() - Duration::from_millis(milliseconds),
                    )
                    .len(),
                requests.len()
            );
            let batch_peak = rpc.peak_latency_for(true).unwrap();
            assert_eq!(
                batch_peak.queue_stats().used_capacity,
                usize::from(successes > 0)
            );
            while batch_peak.queue_stats().used_capacity != 0 {
                tokio::task::yield_now().await;
            }
            assert_eq!(rpc.weighted_peak_latency(), Duration::ZERO);
            batch_peak.latency()
        }

        let slow_packet = observe(true, 12, 3).await;
        let fast_packet = observe(true, 7, 1).await;
        assert!(slow_packet.abs_diff(duration(4)) < Duration::from_micros(1));
        assert!(fast_packet.abs_diff(duration(7)) < Duration::from_micros(1));
        assert!(slow_packet < fast_packet);
        assert!(observe(true, 12, 2).await.abs_diff(duration(6)) < Duration::from_micros(1));
        assert_eq!(observe(true, 12, 0).await, Duration::ZERO);
        assert!(observe(false, 12, 2).await.abs_diff(duration(12)) < Duration::from_micros(1));
    }

    #[tokio::test]
    async fn backend_request_concurrency_never_exceeds_its_permit_limit() {
        let (started_sender, mut started_receiver) = mpsc::unbounded_channel();
        let release = Arc::new(Semaphore::new(0));
        let router = Router::new()
            .route("/", post(held_json_rpc_request))
            .with_state(HeldRequestState {
                started: started_sender,
                release: release.clone(),
            });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let (hard_limit_until, _) = watch::channel(Instant::now());
        let rpc = Arc::new(Web3Rpc {
            name: "concurrency-limited".into(),
            http_client: Some(reqwest::Client::new()),
            http_url: Some(format!("http://{address}").parse().unwrap()),
            hard_limit_until: Some(hard_limit_until),
            request_permits: RequestPermits::new(2, 2),
            peak_latency: Some(latency::PeakEwmaLatency::spawn(
                Duration::from_secs(15),
                100,
                Duration::from_secs(1),
            )),
            median_latency: Some(latency::RollingQuantileLatency::spawn_median(100).await),
            ..Default::default()
        });

        let mut requests = Vec::new();
        for _ in 0..3 {
            let rpc = rpc.clone();
            let request = ValidatedRequest::new_internal("eth_call".into(), &json!([]), None, None)
                .await
                .unwrap();
            requests.push(tokio::spawn(async move {
                rpc.wait_for_request_handle(&request, None, true)
                    .await
                    .unwrap()
                    .request::<Arc<OwnedLazyValue>>()
                    .await
            }));
        }

        timeout(Duration::from_secs(1), started_receiver.recv())
            .await
            .expect("first backend request should start");
        timeout(Duration::from_secs(1), started_receiver.recv())
            .await
            .expect("second backend request should start");
        assert!(
            timeout(Duration::from_millis(100), started_receiver.recv())
                .await
                .is_err(),
            "a third backend request started without a permit"
        );

        release.add_permits(2);
        timeout(Duration::from_secs(1), started_receiver.recv())
            .await
            .expect("third backend request should start after a permit is released");
        release.add_permits(1);

        for request in requests {
            request.await.unwrap().unwrap();
        }
        server.abort();
    }

    #[tokio::test]
    async fn backend_batch_packets_fill_available_concurrency() {
        let (started_sender, mut started_receiver) = mpsc::unbounded_channel();
        let release = Arc::new(Semaphore::new(0));
        let router = Router::new()
            .route("/", post(held_json_rpc_batch))
            .with_state(HeldRequestState {
                started: started_sender,
                release: release.clone(),
            });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let (hard_limit_until, _) = watch::channel(Instant::now());
        let rpc = Arc::new(Web3Rpc {
            name: "batch-concurrency-limited".into(),
            http_client: Some(reqwest::Client::new()),
            http_url: Some(format!("http://{address}").parse().unwrap()),
            hard_limit_until: Some(hard_limit_until),
            request_permits: RequestPermits::new(2, 2),
            peak_latency: Some(latency::PeakEwmaLatency::spawn(
                Duration::from_secs(15),
                100,
                Duration::from_secs(1),
            )),
            median_latency: Some(latency::RollingQuantileLatency::spawn_median(100).await),
            ..Default::default()
        });
        let requests = (1..=4)
            .map(|id| {
                Arc::new(ValidatedRequest {
                    inner: RequestOrMethod::Request(
                        SingleRequest::new(id.into(), "eth_call".into(), json!([])).unwrap(),
                    ),
                    expire_timeout: Duration::from_secs(5),
                    ..Default::default()
                })
            })
            .collect::<Vec<_>>();

        let batch = tokio::spawn(async move {
            futures::future::join_all(requests.chunks(2).map(|chunk| {
                let rpc = rpc.clone();
                async move {
                    rpc.wait_for_request_handle(&chunk[0], None, true)
                        .await
                        .unwrap()
                        .request_batch(chunk)
                        .await
                }
            }))
            .await
        });

        timeout(Duration::from_secs(1), started_receiver.recv())
            .await
            .expect("first backend batch packet should start");
        timeout(Duration::from_secs(1), started_receiver.recv())
            .await
            .expect("second backend batch packet should use the remaining permits");
        release.add_permits(2);

        let responses = batch
            .await
            .unwrap()
            .into_iter()
            .flat_map(Result::unwrap)
            .collect::<Vec<_>>();
        assert_eq!(responses.len(), 4);
        for response in responses {
            let response = response.unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&sonic_rs::to_string(&response).unwrap())
                    .unwrap()["result"]
                    .as_str(),
                Some("0x1")
            );
        }
        server.abort();
    }
}
