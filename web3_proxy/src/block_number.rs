//! Helper functions for resolving Alloy block identifiers and updating incoming queries to match.
use crate::app::App;
use crate::jsonrpc::SingleRequest;
use crate::{
    errors::{Web3ProxyError, Web3ProxyResult},
    rpcs::blockchain::BlockHeader,
};
use alloy::primitives::{B256, U64};
use alloy::rpc::types::BlockNumberOrTag;
use derive_more::From;
use serde::Serialize;
use sonic_rs::{json, JsonContainerTrait, JsonValueMutTrait, JsonValueTrait, Value};
use tokio::time::Instant;
use tracing::{debug, error, trace, warn};

pub fn block_number_to_u64(block_num: BlockNumberOrTag, latest_block: U64) -> (U64, bool) {
    match block_num {
        BlockNumberOrTag::Earliest => (U64::ZERO, false),
        BlockNumberOrTag::Finalized => {
            warn!("finalized block requested! not yet implemented!");
            (latest_block - U64::from(10), false)
        }
        BlockNumberOrTag::Latest => {
            // change "latest" to a number
            (latest_block, true)
        }
        BlockNumberOrTag::Number(x) => {
            // we already have a number
            (U64::from(x), false)
        }
        BlockNumberOrTag::Pending => {
            // modified is false because we want the backend to see "pending"
            // TODO: think more about how to handle Pending
            (latest_block, false)
        }
        BlockNumberOrTag::Safe => {
            warn!("safe block requested! not yet implemented!");
            (latest_block - U64::from(3), false)
        }
    }
}

#[derive(Clone, Debug, Eq, From, Hash, PartialEq, Serialize)]
pub struct BlockNumAndHash(U64, B256);

impl BlockNumAndHash {
    #[inline]
    pub fn num(&self) -> U64 {
        self.0
    }
    #[inline]
    pub fn hash(&self) -> &B256 {
        &self.1
    }
}

impl From<&BlockHeader> for BlockNumAndHash {
    fn from(value: &BlockHeader) -> Self {
        let n = value.number();
        let h = *value.hash();

        Self(n, h)
    }
}

/// modify params to always have a block hash and not "latest"
/// TODO: it would be nice to replace "latest" with the hash, but not all methods support that
pub async fn clean_block_number<'a>(
    params: &'a mut Value,
    block_param_id: usize,
    head_block: &'a BlockHeader,
    app: Option<&'a App>,
) -> Web3ProxyResult<BlockNumOrHash> {
    match params.as_array_mut() {
        None => {
            // TODO: this needs the correct error code in the response
            Err(anyhow::anyhow!("params not an array").into())
        }
        Some(params) => match params.get_mut(block_param_id) {
            None => {
                if params.len() == block_param_id {
                    // add the latest block number to the end of the params
                    params.push(json!(head_block.number()));

                    Ok(head_block.into())
                } else {
                    // don't modify the request
                    Err(Web3ProxyError::BadRequest(
                        "unexpected params length".into(),
                    ))
                }
            }
            Some(selector) => normalize_block_selector(selector, head_block, app).await,
        },
    }
}

async fn normalize_block_selector(
    x: &mut Value,
    head_block: &BlockHeader,
    app: Option<&App>,
) -> Web3ProxyResult<BlockNumOrHash> {
    let (block, change) = if let Some(obj) = x.as_object_mut() {
        // it might be a Map like `{"blockHash": String("0xa5626dc20d3a0a209b1de85521717a3e859698de8ce98bca1b16822b7501f74b")}`
        match obj.get(&"blockHash").cloned() {
            Some(block_hash) => {
                let block_hash: B256 = sonic_rs::from_value(&block_hash)
                    .map_err(|_| Web3ProxyError::BadRequest("invalid blockHash".into()))?;

                if block_hash == *head_block.hash() {
                    (head_block.into(), false)
                } else if let Some(app) = app {
                    let block = app.balanced_rpcs.block_header_by_hash(block_hash).await?;

                    (BlockNumOrHash::from(&block), false)
                } else {
                    return Err(
                        anyhow::anyhow!("app missing. cannot find block number from hash").into(),
                    );
                }
            }
            _ => {
                return Err(Web3ProxyError::BadRequest("blockHash missing".into()));
            }
        }
    } else {
        // it might be a string like "latest" or a block number or a block hash
        // TODO: "BlockNumber" needs a better name
        // TODO: move this to a helper function?
        let (block_num, changed) = if let Some(block_num) = x.as_u64() {
            (U64::from(block_num), false)
        } else if let Ok(block_num) = sonic_rs::from_value::<U64>(x) {
            (block_num, false)
        } else if let Ok(block_number) = sonic_rs::from_value::<BlockNumberOrTag>(x) {
            block_number_to_u64(block_number, head_block.number())
        } else if let Ok(block_hash) = sonic_rs::from_value::<B256>(x) {
            if block_hash == *head_block.hash() {
                (head_block.number(), false)
            } else if let Some(app) = app {
                let block = app.balanced_rpcs.block_header_by_hash(block_hash).await?;

                (block.number(), false)
            } else {
                return Err(
                    anyhow::anyhow!("app missing. cannot find block number from hash").into(),
                );
            }
        } else {
            return Err(Web3ProxyError::BadRequest(
                "expected a block tag, number, or hash".into(),
            ));
        };

        let head_block_num = head_block.number();

        if block_num > head_block_num {
            // todo!(option to wait for the block here)
            return Err(Web3ProxyError::UnknownBlockNumber {
                known: head_block_num,
                unknown: block_num,
            });
        }

        if block_num == head_block_num {
            (head_block.into(), changed)
        } else if let Some(app) = app {
            // TODO: make a jsonrpc query here? cache rates will be better but it adds a network request
            if let Some(block_hash) = app.balanced_rpcs.blocks_by_number.get(&block_num).await {
                (BlockNumAndHash(block_num, block_hash).into(), changed)
            } else {
                (BlockNumOrHash::Num(block_num), changed)
            }
        } else {
            (BlockNumOrHash::Num(block_num), changed)
        }
    };

    // if we changed "latest" to an actual block, update the params to match
    // TODO: should we do hash or number? some functions work with either, but others need a number :cry:
    if change {
        trace!(block = %block.num(), "pinning block selector to head");
        *x = json!(block.num());
    }

    Ok(block)
}

async fn call_many_block(
    params: &mut Value,
    head_block: &BlockHeader,
    app: Option<&App>,
) -> Web3ProxyResult<BlockNumOrHash> {
    let params = params
        .as_array_mut()
        .ok_or_else(|| Web3ProxyError::BadRequest("expected eth_callMany params array".into()))?;
    let Some(context) = params.get_mut(1).filter(|context| !context.is_null()) else {
        return Ok(head_block.into());
    };
    if !context.is_object() {
        return Err(Web3ProxyError::BadRequest(
            "expected eth_callMany block context".into(),
        ));
    }
    // The simulation context wraps the selector and may carry a transaction index.
    if context.get("blockHash").is_some() {
        if context
            .get("blockNumber")
            .is_some_and(|number| !number.is_null())
        {
            return Err(Web3ProxyError::BadRequest(
                "eth_callMany block context specifies both a number and a hash".into(),
            ));
        }
        return normalize_block_selector(context, head_block, app).await;
    }
    match context
        .get_mut("blockNumber")
        .filter(|selector| !selector.is_null())
    {
        Some(selector) => normalize_block_selector(selector, head_block, app).await,
        None => Ok(head_block.into()),
    }
}

#[derive(Debug, From, Hash, Eq, PartialEq, Serialize)]
pub enum BlockNumOrHash {
    Num(U64),
    And(BlockNumAndHash),
}

impl BlockNumOrHash {
    pub fn num(&self) -> U64 {
        match self {
            Self::Num(x) => *x,
            Self::And(x) => x.num(),
        }
    }
}

impl From<&BlockHeader> for BlockNumOrHash {
    fn from(value: &BlockHeader) -> Self {
        Self::And(value.into())
    }
}

/// TODO: have another type that contains &mut Value of the block_needed or from_block+to_block. this will make it easier to modify the request
/// TODO: change this to also return the hash needed?
/// this replaces any "latest" identifiers in the JsonRpcRequest with the current block number which feels like the data is structured wrong
#[derive(Debug, Default, Hash, Eq, PartialEq)]
pub enum RequestBlocks {
    Point {
        block_needed: BlockNumOrHash,
    },
    Range {
        from_block: BlockNumOrHash,
        to_block: BlockNumOrHash,
    },
    #[default]
    None,
}

/// TODO: i don't like this. we should make an enum with all of these methods and their types
/// TODO: serde tagged enums should work since the tag is the method
fn get_block_param_id(method: &str) -> Option<usize> {
    match method {
        "debug_traceBlockByHash" => Some(0),
        "debug_traceBlockByNumber" => Some(0),
        "debug_traceCall" => Some(1),
        "debug_traceTransaction" => None,
        "eth_call" => Some(1),
        "eth_estimateGas" => Some(1),
        "eth_feeHistory" => Some(1),
        "eth_getAccountInfo" => Some(1),
        "eth_getBalance" => Some(1),
        "eth_getBlockByNumber" => Some(0),
        "eth_getBlockReceipts" => Some(0),
        "eth_getBlockTransactionCountByNumber" => Some(0),
        "eth_getCode" => Some(1),
        "eth_getProof" => Some(2),
        "eth_getStorageAt" => Some(2),
        "eth_getTransactionByBlockNumberAndIndex" => Some(0),
        "eth_getTransactionCount" => Some(1),
        "eth_getUncleByBlockNumberAndIndex" => Some(0),
        "eth_getUncleCountByBlockNumber" => Some(0),
        "eth_simulateV1" => Some(1),
        "trace_block" => Some(0),
        "trace_call" => Some(2),
        "trace_callMany" => Some(1),
        _ => None,
    }
}

impl RequestBlocks {
    /// Wait before resolving a future explicitly pinned selector against an old head.
    pub(crate) async fn for_routing(
        request: &mut SingleRequest,
        head_block: &mut Option<BlockHeader>,
        app: Option<&App>,
        connect_deadline: Instant,
    ) -> Web3ProxyResult<Self> {
        let mut blocks = Self::try_new(request, head_block.as_ref(), app).await;
        let omitted_log_end = request.method == "eth_getLogs"
            && request
                .params
                .get(0)
                .is_some_and(|filter| filter.get("toBlock").is_none());
        let requested = match &blocks {
            Err(Web3ProxyError::UnknownBlockNumber { unknown, .. }) => Some(*unknown),
            Ok(Self::Range { to_block, .. }) => Some(to_block.num()),
            // An omitted end means the accepted head. An explicit future
            // start can become a valid range once the local head catches up.
            Err(Web3ProxyError::RangeInvalid { from, .. }) if omitted_log_end => Some(from.num()),
            _ => None,
        };

        if let (Some(app), Some(pinned), Some(requested)) = (app, head_block.as_ref(), requested) {
            if let Some(accepted) = app
                .balanced_rpcs
                .wait_for_backup_first_head(pinned, requested, connect_deadline)
                .await?
            {
                if omitted_log_end {
                    if let Some(filter) = request
                        .params
                        .get_mut(0)
                        .and_then(|value| value.as_object_mut())
                    {
                        filter.insert("toBlock", json!(accepted.number()));
                    }
                }
                *head_block = Some(accepted);
                blocks = Self::try_new(request, head_block.as_ref(), Some(app)).await;
            }
        }

        Self::resolve(blocks, request, head_block.as_ref())
    }

    /// Find and normalize the block range that the request needs.
    /// Invalid or too-large ranges still return an error.
    pub async fn new<'a>(
        request: &'a mut SingleRequest,
        head_block: Option<&'a BlockHeader>,
        app: Option<&'a App>,
    ) -> Web3ProxyResult<Self> {
        let blocks = Self::try_new(request, head_block, app).await;
        Self::resolve(blocks, request, head_block)
    }

    fn resolve(
        blocks: Web3ProxyResult<Self>,
        request: &SingleRequest,
        head_block: Option<&BlockHeader>,
    ) -> Web3ProxyResult<Self> {
        match blocks {
            x @ Ok(_) => return x,
            Err(Web3ProxyError::UnhandledMethod(_)) => {
                debug!(method = %request.method, "RPC method has no block routing rule");
            }
            err @ Err(_) if request.method.as_ref() == "eth_callMany" => return err,
            Err(Web3ProxyError::NoBlocksKnown) => {
                warn!(method = %request.method, "no servers available to resolve the block");
            }
            err @ Err(Web3ProxyError::RangeTooLarge(..)) => return err,
            err @ Err(Web3ProxyError::RangeInvalid { .. }) => return err,
            Err(_) => {
                error!(method = %request.method, "could not resolve RPC block selector");
            }
        }

        let fallback = if let Some(head_block) = head_block {
            Self::Point {
                block_needed: head_block.into(),
            }
        } else {
            Self::None
        };

        Ok(fallback)
    }

    pub async fn try_new(
        request: &mut SingleRequest,
        head_block: Option<&BlockHeader>,
        app: Option<&App>,
    ) -> Web3ProxyResult<Self> {
        let params = &mut request.params;

        if head_block.is_none() {
            // We cannot resolve relative block parameters without a head block.
            return Ok(Self::None);
        }

        let head_block = head_block.expect("head_block was just checked above");

        if params.is_null() {
            // Route a request without parameters against the current head.
            return Ok(Self::Point {
                block_needed: head_block.into(),
            });
        }

        if let Some(params) = params.as_array() {
            if params.is_empty() {
                // Route a request without parameters against the current head.
                return Ok(Self::Point {
                    block_needed: head_block.into(),
                });
            }
        }

        match request.method.as_ref() {
            "eth_callMany" => Ok(Self::Point {
                block_needed: call_many_block(params, head_block, app).await?,
            }),
            "trace_transaction" | "debug_traceTransaction" => {
                // These methods identify a transaction by hash.
                Ok(Self::None)
            }
            "eth_blockNumber" => Ok(Self::Point {
                block_needed: head_block.into(),
            }),
            "eth_gasPrice" => Ok(Self::None),
            "eth_getBlockByHash" => {
                // TODO: double check that any node can serve this
                // TODO: can a block change? like what if it gets orphaned?
                // TODO: make sure re-orgs work properly!
                Ok(Self::None)
            }
            "eth_getBlockTransactionCountByHash" => {
                // TODO: double check that any node can serve this
                Ok(Self::None)
            }
            "eth_getLogs" => {
                // TODO: think about this more
                // TODO: jsonrpc has a specific code for this
                let obj = params
                    .get_mut(0)
                    .ok_or_else(|| Web3ProxyError::BadRequest("invalid format. no params".into()))?
                    .as_object_mut()
                    .ok_or_else(|| {
                        Web3ProxyError::BadRequest("invalid format. params not object".into())
                    })?;

                if obj.contains_key(&"blockHash") {
                    Ok(Self::None)
                } else {
                    let from_block = if let Some(x) = obj.get_mut(&"fromBlock") {
                        // TODO: use .take instead of clone
                        // what if its a hash?
                        let block_num: BlockNumberOrTag = sonic_rs::from_value(x)?;

                        let (block_num, _change) =
                            block_number_to_u64(block_num, head_block.number());

                        // TODO: double check this. it scares me
                        // we always change because some clients send U64 with padding and erigon doesn't like that
                        trace!("changing fromBlock in eth_getLogs. {} -> {}", x, block_num);
                        *x = json!(block_num);

                        BlockNumOrHash::Num(block_num)
                    } else {
                        BlockNumOrHash::Num(U64::ZERO)
                    };

                    let to_block = if let Some(x) = obj.get_mut(&"toBlock") {
                        // TODO: use .take instead of clone
                        // what if its a hash?
                        let block_num: BlockNumberOrTag = sonic_rs::from_value(x)?;

                        // sometimes people request `from_block=head+1, to_block="latest"`. latest becomes head and then theres a problem
                        // TODO: delay here until the app has this block?
                        let latest_block = head_block.number().max(from_block.num());

                        let (block_num, _change) = block_number_to_u64(block_num, latest_block);

                        // TODO: double check this. it scares me but i think we need it
                        trace!("changing toBlock in eth_getLogs. {} -> {}", x, block_num);
                        *x = json!(block_num);

                        if let Some(app) = app {
                            // TODO: make a jsonrpc query here? cache rates will be better but it adds a network request
                            if let Some(block_hash) =
                                app.balanced_rpcs.blocks_by_number.get(&block_num).await
                            {
                                BlockNumOrHash::And(BlockNumAndHash(block_num, block_hash))
                            } else {
                                BlockNumOrHash::Num(block_num)
                            }
                        } else {
                            BlockNumOrHash::Num(block_num)
                        }
                    } else {
                        BlockNumOrHash::And(head_block.into())
                    };

                    if let Some(range) = to_block.num().checked_sub(from_block.num()) {
                        if range.to::<u64>() > 200_000 {
                            return Err(Web3ProxyError::range_too_large(
                                from_block,
                                to_block,
                                range,
                                U64::from(200_000u32),
                            ));
                        }
                    } else {
                        return Err(Web3ProxyError::RangeInvalid {
                            from: from_block,
                            to: to_block,
                        });
                    }

                    Ok(Self::Range {
                        from_block,
                        to_block,
                    })
                }
            }
            "eth_getTransactionByBlockHashAndIndex" => {
                // TODO: check a Cache of recent hashes
                // try full nodes first. retry will use archive
                Ok(Self::None)
            }
            "eth_getTransactionByHash" => Ok(Self::None),
            "eth_getTransactionReceipt" => Ok(Self::None),
            "eth_getUncleByBlockHashAndIndex" => {
                // TODO: check a Cache of recent hashes
                // try full nodes first. retry will use archive
                // TODO: what happens if this block is uncled later?
                Ok(Self::None)
            }
            "eth_getUncleCountByBlockHash" => {
                // TODO: check a Cache of recent hashes
                // try full nodes first. retry will use archive
                // TODO: what happens if this block is uncled later?
                Ok(Self::None)
            }
            "eth_maxPriorityFeePerGas" => {
                // TODO: this might be too aggressive. i think it can change before a block is mined
                Ok(Self::None)
            }
            "eth_sendRawTransaction" => Ok(Self::None),
            "eth_subscribe" => Ok(Self::None),
            "net_listening" => Ok(Self::None),
            "net_version" => Ok(Self::None),
            method => match get_block_param_id(method) {
                Some(block_param_id) => {
                    let block_needed =
                        clean_block_number(params, block_param_id, head_block, app).await?;

                    Ok(Self::Point { block_needed })
                }
                None => Err(Web3ProxyError::UnhandledMethod(method.to_string().into())),
            },
        }
    }

    /// Returns None for a Point; a Point's block is in "to_block".
    #[inline]
    pub fn from_block(&self) -> Option<&BlockNumOrHash> {
        match self {
            Self::None | Self::Point { .. } => None,
            Self::Range { from_block, .. } => Some(from_block),
        }
    }

    #[inline]
    pub fn to_block(&self) -> Option<&BlockNumOrHash> {
        match self {
            Self::None => None,
            Self::Point { block_needed } => Some(block_needed),
            Self::Range { to_block, .. } => Some(to_block),
        }
    }
}

#[cfg(test)]
mod test {
    use super::{BlockNumOrHash, RequestBlocks};
    use crate::{
        errors::Web3ProxyError,
        jsonrpc::{LooseId, SingleRequest},
        rpcs::blockchain::BlockHeader,
    };
    use alloy::primitives::{B256, U64};
    use alloy::rpc::types::Header;
    use sonic_rs::{json, JsonValueTrait};
    use std::sync::Arc;

    fn block(number: u64) -> Header {
        let mut header: Header = Header {
            hash: B256::with_last_byte(number as u8),
            ..Default::default()
        };
        header.inner.number = number;
        header
    }

    #[test_log::test(tokio::test)]
    async fn transaction_hash_traces_preserve_params_without_pinning_to_head() {
        let head = BlockHeader::new(Arc::new(block(100)));
        let params = json!([B256::repeat_byte(0x42)]);
        for method in ["trace_transaction", "debug_traceTransaction"] {
            let mut request = SingleRequest::new(7.into(), method.into(), params.clone()).unwrap();
            let blocks = RequestBlocks::try_new(&mut request, Some(&head), None)
                .await
                .unwrap();
            assert_eq!(blocks, RequestBlocks::None);
            assert_eq!(request.params, params);
        }
    }

    #[test_log::test(tokio::test)]
    async fn account_info_uses_the_requested_historical_block() {
        let head = BlockHeader::new(Arc::new(block(100)));
        let params = json!(["0x7d2768dE32b0b80b7a3454c06BdAc94A69DDc7A9", "0x2a"]);
        let mut request =
            SingleRequest::new(7.into(), "eth_getAccountInfo".into(), params.clone()).unwrap();
        let blocks = RequestBlocks::try_new(&mut request, Some(&head), None)
            .await
            .unwrap();
        assert_eq!(
            blocks,
            RequestBlocks::Point {
                block_needed: BlockNumOrHash::Num(U64::from(42))
            }
        );
        assert_eq!(blocks.to_block().unwrap().num(), U64::from(42));
        assert_eq!(request.params, params);
    }

    #[test_log::test(tokio::test)]
    async fn account_info_preserves_the_canonical_hash_parameter() {
        let head = BlockHeader::new(Arc::new(block(100)));
        let params = json!(["0x7d2768dE32b0b80b7a3454c06BdAc94A69DDc7A9", {
            "blockHash": head.hash(), "requireCanonical": true
        }]);
        let mut request =
            SingleRequest::new(7.into(), "eth_getAccountInfo".into(), params.clone()).unwrap();
        let blocks = RequestBlocks::try_new(&mut request, Some(&head), None)
            .await
            .unwrap();
        assert_eq!(
            blocks,
            RequestBlocks::Point {
                block_needed: (&head).into()
            }
        );
        assert_eq!(request.params, params);
    }

    #[test_log::test(tokio::test)]
    async fn account_info_pins_latest_and_an_omitted_block() {
        let head = BlockHeader::new(Arc::new(block(100)));
        for params in [
            json!(["0x7d2768dE32b0b80b7a3454c06BdAc94A69DDc7A9", "latest"]),
            json!(["0x7d2768dE32b0b80b7a3454c06BdAc94A69DDc7A9"]),
        ] {
            let mut request =
                SingleRequest::new(7.into(), "eth_getAccountInfo".into(), params).unwrap();
            let blocks = RequestBlocks::try_new(&mut request, Some(&head), None)
                .await
                .unwrap();
            assert_eq!(
                blocks,
                RequestBlocks::Point {
                    block_needed: (&head).into()
                }
            );
            assert_eq!(request.params.get(1), Some(&json!(head.number())));
        }
    }

    #[test_log::test(tokio::test)]
    async fn test_fee_history() {
        let method = "eth_feeHistory";
        let params = json!([4, "latest", [25, 75]]);

        let head_block = block(1);

        let head_block = BlockHeader::new(Arc::new(head_block));

        let id = LooseId::Number(9);

        let mut request = SingleRequest::new(id, method.into(), params).unwrap();

        // TODO: instead of empty, check None?
        let x = RequestBlocks::try_new(&mut request, Some(&head_block), None)
            .await
            .unwrap();

        assert_eq!(
            x,
            RequestBlocks::Point {
                block_needed: (&head_block).into(),
            }
        );

        // "latest" should have been changed to the block number
        assert_eq!(request.params.get(1), Some(&json!(head_block.number())));
    }

    #[test_log::test(tokio::test)]
    async fn test_eth_call_latest() {
        let method = "eth_call";

        let params = json!([{"data": "0xdeadbeef", "to": "0x0000000000000000000000000000000000000000"}, "latest"]);

        let head_block = block(18_173_997);

        let head_block = BlockHeader::new(Arc::new(head_block));

        let id = LooseId::Number(99);

        let mut request = SingleRequest::new(id, method.into(), params).unwrap();

        let x = RequestBlocks::try_new(&mut request, Some(&head_block), None)
            .await
            .unwrap();

        // "latest" should have been changed to the block number
        assert_eq!(request.params.get(1), Some(&json!(head_block.number())));

        assert_eq!(
            x,
            RequestBlocks::Point {
                block_needed: (&head_block).into(),
            }
        );
    }

    #[test_log::test(tokio::test)]
    async fn test_eth_call_future() {
        let method = "eth_call";

        let head_block_num = 18173997u64;
        let future_block_num = head_block_num + 1;

        let params = json!([{"data": "0xdeadbeef", "to": "0x0000000000000000000000000000000000000000"}, future_block_num]);

        let head_block = block(head_block_num);

        let head_block = BlockHeader::new(Arc::new(head_block));

        let mut request = SingleRequest::new(99.into(), method.into(), params).unwrap();

        let x = RequestBlocks::try_new(&mut request, Some(&head_block), None)
            .await
            .unwrap_err();

        // future blocks should get an error
        match x {
            Web3ProxyError::UnknownBlockNumber { known, unknown } => {
                assert_eq!(known.to::<u64>(), head_block_num);
                assert_eq!(unknown.to::<u64>(), future_block_num);
            }
            x => panic!("{:?}", x),
        }

        let x = RequestBlocks::new(&mut request, Some(&head_block), None)
            .await
            .unwrap();

        assert!(matches!(x, RequestBlocks::Point { .. }));
    }

    #[test_log::test(tokio::test)]
    async fn test_eth_simulate_v1_block_hash() {
        let head_block = BlockHeader::new(Arc::new(block(18_173_997)));
        let params = json!([
            {
                "blockStateCalls": [{ "calls": [] }],
                "traceTransfers": false,
                "validation": false,
                "returnFullTransactions": false
            },
            {
                "blockHash": head_block.hash(),
                "requireCanonical": true
            }
        ]);
        let original_params = params.clone();
        let mut request = SingleRequest::new(99.into(), "eth_simulateV1".into(), params).unwrap();

        let request_blocks = RequestBlocks::try_new(&mut request, Some(&head_block), None)
            .await
            .unwrap();

        assert_eq!(
            request_blocks,
            RequestBlocks::Point {
                block_needed: (&head_block).into(),
            }
        );
        assert_eq!(request.params, original_params);
    }

    #[test_log::test(tokio::test)]
    async fn test_eth_simulate_v1_defaults_to_latest_block() {
        let head_block = BlockHeader::new(Arc::new(block(18_173_997)));
        let params = json!([{
            "blockStateCalls": [{ "calls": [] }],
            "traceTransfers": false,
            "validation": false,
            "returnFullTransactions": false
        }]);
        let mut request = SingleRequest::new(99.into(), "eth_simulateV1".into(), params).unwrap();

        let request_blocks = RequestBlocks::try_new(&mut request, Some(&head_block), None)
            .await
            .unwrap();

        assert_eq!(
            request_blocks,
            RequestBlocks::Point {
                block_needed: (&head_block).into(),
            }
        );
        assert_eq!(request.params.get(1), Some(&json!(head_block.number())));
    }

    #[test_log::test(tokio::test)]
    async fn call_many_resolves_nested_block_context() {
        let head = BlockHeader::new(Arc::new(block(100)));
        for (context, block_needed) in [
            (
                json!({"blockNumber": {"blockHash": head.hash(), "requireCanonical": true}, "transactionIndex": 1}),
                (&head).into(),
            ),
            (
                json!({"blockNumber": "0x40", "transactionIndex": 1}),
                BlockNumOrHash::Num(U64::from(64)),
            ),
        ] {
            let params = json!([[{"transactions": [{"data": "0x1234"}]}], context, {}, 5000]);
            let mut request =
                SingleRequest::new(7.into(), "eth_callMany".into(), params.clone()).unwrap();
            let blocks = RequestBlocks::try_new(&mut request, Some(&head), None)
                .await
                .unwrap();
            assert_eq!(blocks, RequestBlocks::Point { block_needed });
            assert_eq!(request.params, params);
        }
    }

    #[test_log::test(tokio::test)]
    async fn call_many_rejects_an_invalid_explicit_block() {
        let head = BlockHeader::new(Arc::new(block(100)));
        let params = json!([[], {"blockNumber": "0xff", "transactionIndex": 3}]);
        let mut request =
            SingleRequest::new(7.into(), "eth_callMany".into(), params.clone()).unwrap();
        let result = RequestBlocks::new(&mut request, Some(&head), None).await;
        assert!(matches!(
            result,
            Err(Web3ProxyError::UnknownBlockNumber { .. })
        ));
        assert_eq!(request.params, params);
    }

    #[test_log::test(tokio::test)]
    async fn call_many_rejects_malformed_block_context_as_bad_request() {
        let head = BlockHeader::new(Arc::new(block(100)));
        for context in [
            json!("invalid context"),
            json!({"blockNumber": "invalid selector"}),
            json!({"blockNumber": {"blockHash": "invalid hash", "requireCanonical": true}}),
            json!({"blockNumber": "0x40", "blockHash": head.hash()}),
        ] {
            let mut request =
                SingleRequest::new(7.into(), "eth_callMany".into(), json!([[], context])).unwrap();
            let result = RequestBlocks::new(&mut request, Some(&head), None).await;
            assert!(matches!(result, Err(Web3ProxyError::BadRequest(_))));
        }
    }

    #[test]
    fn test_serializing_padded_ints() {
        let x: U64 = "0x001234".parse().unwrap();

        let y: U64 = "0x1234".parse().unwrap();

        assert_eq!(x, y);
    }

    // TODO: tests for eth_getLogs
}
