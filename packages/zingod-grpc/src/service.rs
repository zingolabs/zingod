//! `CompactTxStreamer` service: the method registry ([`Method`]) and the one dispatch over it
//!
//! - By hand, not tonic's generated trait (decoded messages only: stored gRPC-framed records
//!   would be decoded to be re-encoded, usage.md "Stored bytes on the wire")
//! - one global [`GrpcSnapshot`](zingod_grpc_snapshot::GrpcSnapshot) per request or stream (G1),
//!   pinned for its life
//! - no height named = its served tip, height named = `IndexesAtBlock::answers_through`
//! - `Unavailable` (nothing served, no chain, no holder) = `UNAVAILABLE`, its message
//! - a method whose index `RouteDeps::indexes` lacks = `UNIMPLEMENTED`, naming the index
//! - an unknown path = `UNIMPLEMENTED`

use std::{
    num::NonZeroUsize,
    sync::{Arc, OnceLock},
    task::{Context, Poll},
};

use futures::future::BoxFuture;
use http::{Request, Response};
use tonic::{body::Body, Status};
use zcash_protocol::consensus::NetworkType;
use zingod_chainview::ChainView;
use zingod_grpc_snapshot::{GrpcSnapshots, Unavailable};
use zingod_persistence::PinnedView;
use zingod_source::ChainDataSource;
use zingod_sync::IndexKind;
use zingod_traffic::TrafficBalancer;

use crate::deadline;
use crate::read_pool::ReadPool;
#[cfg(feature = "verification")]
use crate::routes::verification;
use crate::routes::{
    blocks, deprecated_nullifiers, info, mempool, transactions, transparent_address, tree_state,
};
#[cfg(feature = "lcp-v2")]
use crate::routes::{tip_stream, v2};
use crate::wire;

/// Every method's path prefix (`/{service}/{method}`)
const SERVICE: &str = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/";

/// Light client protocol v2's path prefix: its methods = `v2.{method}` variants
#[cfg(feature = "lcp-v2")]
const V2_SERVICE: &str = "/zcash.lightclient.v2.IndexService/";

/// Variant name prefix of every [`V2_SERVICE`] method (= its `method` metric label's)
#[cfg(feature = "lcp-v2")]
const V2: &str = "v2.";

/// Index the four verification methods read
#[cfg(feature = "verification")]
const VERIFICATION: Option<IndexKind> = Some(IndexKind::VerificationV2);

/// Feature `verification` off: no index to wait on, `Wired::handle` refuses the four
#[cfg(all(feature = "lcp-v2", not(feature = "verification")))]
const VERIFICATION: Option<IndexKind> = None;

/// One served method (variant name = wire name = `method` metric label)
///
/// - new RPC = a variant, then its [`Method::route`] arm + its `Wired::handle` arm
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, strum::EnumString, strum::IntoStaticStr, strum::VariantArray,
)]
pub(crate) enum Method {
    GetLatestBlock,
    GetBlock,
    GetBlockRange,
    GetBlockRangeNullifiers,
    GetTreeState,
    GetLatestTreeState,
    GetSubtreeRoots,
    GetAddressUtxos,
    GetAddressUtxosStream,
    GetTaddressBalance,
    GetTaddressBalanceStream,
    GetTaddressTransactions,
    GetTaddressTxids,
    SendTransaction,
    GetMempoolTx,
    GetMempoolStream,
    GetTransaction,
    GetLightdInfo,
    GetStandardFee,
    #[cfg(feature = "lcp-v2")]
    #[strum(serialize = "v2.GetCompactBlockRange")]
    V2GetCompactBlockRange,
    #[cfg(feature = "lcp-v2")]
    #[strum(serialize = "v2.GetBlock")]
    V2GetBlock,
    #[cfg(feature = "lcp-v2")]
    #[strum(serialize = "v2.StreamTip")]
    V2StreamTip,
    #[cfg(feature = "lcp-v2")]
    #[strum(serialize = "v2.SendTransaction")]
    V2SendTransaction,
    #[cfg(feature = "lcp-v2")]
    #[strum(serialize = "v2.GetServerInfo")]
    V2GetServerInfo,
    #[cfg(feature = "lcp-v2")]
    #[strum(serialize = "v2.GetStandardFee")]
    V2GetStandardFee,
    #[cfg(feature = "lcp-v2")]
    #[strum(serialize = "v2.GetSubtreeRoots")]
    V2GetSubtreeRoots,
    #[cfg(feature = "lcp-v2")]
    #[strum(serialize = "v2.GetBlockAuth")]
    V2GetBlockAuth,
    #[cfg(feature = "lcp-v2")]
    #[strum(serialize = "v2.GetBlockRangeAuth")]
    V2GetBlockRangeAuth,
    #[cfg(feature = "lcp-v2")]
    #[strum(serialize = "v2.GetHistoryProof")]
    V2GetHistoryProof,
    #[cfg(feature = "lcp-v2")]
    #[strum(serialize = "v2.GetFilterHeaders")]
    V2GetFilterHeaders,
}

/// One method's policy: reply shape (its latency metric), the index whose view its handler reads
/// (`None` = reads none: always served)
#[derive(Clone, Copy, Debug)]
pub(crate) struct Route {
    pub(crate) reply: Reply,
    pub(crate) index: Option<IndexKind>,
}

/// The proto's response side (`returns (stream …)` = `Stream`; a client-streaming request with
/// one reply = `One`)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reply {
    One,
    Stream,
}

impl Method {
    /// The registry's policy columns: one arm per method
    pub(crate) const fn route(self) -> Route {
        use IndexKind::{CompactBlock, TransparentAddress, TreeState};
        use Method::*;
        use Reply::{One, Stream};

        let (reply, index) = match self {
            GetLatestBlock => (One, None),
            GetBlock => (One, Some(CompactBlock)),
            GetBlockRange => (Stream, Some(CompactBlock)),
            // TODO: REMOVE — deprecated alias of `GetBlockRange` (pepper-sync still calls it)
            GetBlockRangeNullifiers => (Stream, Some(CompactBlock)),
            GetTreeState => (One, Some(TreeState)),
            GetLatestTreeState => (One, Some(TreeState)),
            GetSubtreeRoots => (Stream, Some(TreeState)),
            GetAddressUtxos => (One, Some(TransparentAddress)),
            GetAddressUtxosStream => (Stream, Some(TransparentAddress)),
            GetTaddressBalance => (One, Some(TransparentAddress)),
            GetTaddressBalanceStream => (One, Some(TransparentAddress)),
            // index names the txs, a validator holds the bytes
            // (`book/src/contributors/architecture.md` §1)
            GetTaddressTransactions => (Stream, Some(TransparentAddress)),
            // TODO: REMOVE — deprecated alias of `GetTaddressTransactions` (pepper-sync calls it)
            GetTaddressTxids => (Stream, Some(TransparentAddress)),
            // one random entry per attempt, watched until it spreads
            // (`book/src/contributors/architecture.md` §6)
            SendTransaction => (One, None),
            GetMempoolTx => (Stream, None),
            GetMempoolStream => (Stream, None),
            GetTransaction => (One, None),
            GetLightdInfo => (One, None),
            GetStandardFee => (One, None),
            // genesis hash + tip off its records
            #[cfg(feature = "lcp-v2")]
            V2GetServerInfo => (One, Some(IndexKind::CompactBlockV2)),
            #[cfg(feature = "lcp-v2")]
            V2GetCompactBlockRange => (Stream, Some(IndexKind::CompactBlockV2)),
            // record (tree data, fees) + a validator's bytes
            #[cfg(feature = "lcp-v2")]
            V2GetBlock => (One, Some(IndexKind::CompactBlockV2)),
            #[cfg(feature = "lcp-v2")]
            V2StreamTip => (Stream, Some(IndexKind::CompactBlockV2)),
            #[cfg(feature = "lcp-v2")]
            V2SendTransaction | V2GetStandardFee => (One, None),
            // tree-state's roots through the v2 index's top (tree_state on wherever v2 is)
            #[cfg(feature = "lcp-v2")]
            V2GetSubtreeRoots => (Stream, Some(IndexKind::CompactBlockV2)),
            // verification (opt-in): its feature or its index off = `UNIMPLEMENTED` each
            #[cfg(feature = "lcp-v2")]
            V2GetBlockAuth | V2GetHistoryProof => (One, VERIFICATION),
            #[cfg(feature = "lcp-v2")]
            V2GetBlockRangeAuth | V2GetFilterHeaders => (Stream, VERIFICATION),
        };
        Route { reply, index }
    }

    /// A [`V2_SERVICE`] method
    #[cfg(feature = "lcp-v2")]
    pub(crate) fn is_v2(self) -> bool {
        self.name().starts_with(V2)
    }

    /// Wire name (= the `method` metric label)
    pub(crate) fn name(self) -> &'static str {
        self.into()
    }

    /// `/{service}/{method}` → its method (`None` = no such variant)
    #[cfg(not(feature = "lcp-v2"))]
    fn of(path: &str) -> Option<Self> {
        path.strip_prefix(SERVICE)?.parse().ok()
    }

    /// `/{service}/{method}` → its method (`None` = no such variant, or the other service's)
    ///
    /// - the one path lookup: the gRPC router's ([`Self::resolve`]) + call framing's
    #[cfg(feature = "lcp-v2")]
    pub(crate) fn of(path: &str) -> Option<Self> {
        use strum::VariantArray as _;
        if let Some(name) = path.strip_prefix(V2_SERVICE) {
            let v2 = |method: &&Self| method.name().strip_prefix(V2) == Some(name);
            return Self::VARIANTS.iter().find(v2).copied();
        }
        let method: Self = path.strip_prefix(SERVICE)?.parse().ok()?;
        (!method.is_v2()).then_some(method)
    }

    /// Once per request, by the outermost layer (`HealthRoute`): every inner layer reads it back
    pub(crate) fn resolve<B>(request: &mut Request<B>) {
        if let Some(method) = Self::of(request.uri().path()) {
            request.extensions_mut().insert(method);
        }
    }

    /// What [`Self::resolve`] named (`None` = no such method)
    pub(crate) fn of_request<B>(request: &Request<B>) -> Option<Self> {
        request.extensions().get::<Self>().copied()
    }

    /// Open until the served tip moves, idle between arrivals: no work slot, no latency to time
    #[cfg(not(feature = "lcp-v2"))]
    pub(crate) fn is_subscription(self) -> bool {
        matches!(self, Self::GetMempoolStream)
    }

    /// Idle between events (`StreamTip`: open for good): no work slot, no latency to time
    #[cfg(feature = "lcp-v2")]
    pub(crate) fn is_subscription(self) -> bool {
        matches!(self, Self::GetMempoolStream | Self::V2StreamTip)
    }

    #[cfg(all(test, not(feature = "lcp-v2")))]
    pub(crate) fn path(self) -> String {
        format!("{SERVICE}{}", self.name())
    }

    #[cfg(all(test, feature = "lcp-v2"))]
    pub(crate) fn path(self) -> String {
        match self.name().strip_prefix(V2) {
            Some(name) => format!("{V2_SERVICE}{name}"),
            None => format!("{SERVICE}{}", self.name()),
        }
    }
}

/// What one `GrpcService` answers from
///
/// - `grpc_snapshots` = every read (chain, indexes, mempool, validator facts)
/// - `chain_view` = `SendTransaction` only (validate, then broadcast)
/// - `validators` = `GetTransaction` + address tx bytes
/// - `network` = declared (zingod's `network` key), never read off a validator
/// - `version` = the serving daemon's (`GetLightdInfo`), not this crate's
/// - `max_address_rows` = receives one transparent-address request may walk
/// - `indexes` = the configured ones: a method needing another = `UNIMPLEMENTED`
/// - `tip_stream_depth` = how far below the served top a `StreamTip`'s `from` may be (time at the
///   target block spacing)
pub struct RouteDeps<S: ChainDataSource, V> {
    pub grpc_snapshots: GrpcSnapshots<V>,
    pub chain_view: Arc<ChainView<S>>,
    pub validators: TrafficBalancer<S>,
    pub network: NetworkType,
    pub version: &'static str,
    pub max_address_rows: NonZeroUsize,
    pub indexes: Vec<IndexKind>,
    #[cfg(feature = "lcp-v2")]
    pub tip_stream_depth: std::time::Duration,
}

/// Every method's answer before [`Routing::route`] (the listener serves health from bind on)
pub(crate) const STARTING: &str = "starting: not routed yet";

/// [`RouteDeps`] + what every request shares, one `Arc` (a request clones one pointer)
///
/// - `routes` set once, after bind (empty = every method `UNAVAILABLE` [`STARTING`])
/// - `reads` process-wide (every index read on a read thread: `read_pool.rs`)
struct Wired<S: ChainDataSource, V> {
    routes: OnceLock<RouteDeps<S, V>>,
    #[cfg(feature = "lcp-v2")]
    transports: OnceLock<Vec<zingod_proto::proto::lightclient_v2::TransportEndpoint>>,
    #[cfg(feature = "lcp-v2")]
    tip_log: OnceLock<Arc<crate::tip_log::TipLog>>,
    tree_states: Arc<tree_state::Memos<V>>,
    reads: ReadPool,
}

/// Every `CompactTxStreamer` method, dispatched by path (the tower service each connection runs;
/// [`Routing`] = its owner's handle on the same `Arc`)
pub(crate) struct Dispatch<S: ChainDataSource, V>(Arc<Wired<S, V>>);

impl<S: ChainDataSource, V> Clone for Dispatch<S, V> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<S: ChainDataSource, V: PinnedView> Dispatch<S, V> {
    pub(crate) fn new(reads: ReadPool) -> Self {
        Self(Arc::new(Wired {
            routes: OnceLock::new(),
            #[cfg(feature = "lcp-v2")]
            transports: OnceLock::new(),
            #[cfg(feature = "lcp-v2")]
            tip_log: OnceLock::new(),
            tree_states: Arc::default(),
            reads,
        }))
    }

    /// `GetServerInfoResponse.transports`, once, at bind (unset = none listed)
    #[cfg(feature = "lcp-v2")]
    pub(crate) fn advertise(
        &self,
        transports: Vec<zingod_proto::proto::lightclient_v2::TransportEndpoint>,
    ) {
        assert!(self.0.transports.set(transports).is_ok(), "transports advertised twice");
    }

    pub(crate) fn routing(&self) -> Routing<S, V> {
        Routing(Arc::clone(&self.0))
    }
}

/// Sets a server's [`RouteDeps`] once they exist (a server binds + answers health before its owner
/// has a chain to route to)
pub struct Routing<S: ChainDataSource, V>(Arc<Wired<S, V>>);

impl<S: ChainDataSource, V> Clone for Routing<S, V> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<S: ChainDataSource, V> Routing<S, V> {
    /// Every method answered from `routes` from here on
    ///
    /// - once per server (twice = a bug, panics)
    pub fn route(&self, routes: RouteDeps<S, V>) {
        assert!(self.0.routes.set(routes).is_ok(), "gRPC server routed twice");
    }
}

impl<S: ChainDataSource, V: PinnedView> Wired<S, V> {
    /// One request's response: every refusal folded into its status here, nowhere else
    async fn answer<B>(&self, method: Option<Method>, path: &str, body: B) -> Response<Body>
    where
        B: http_body::Body,
        B::Error: std::fmt::Display,
    {
        let answered = match (self.routes.get(), method) {
            (None, _) => Err(Status::unavailable(STARTING)),
            (Some(_), None) => Err(Status::unimplemented(format!("{path}: no such method"))),
            (Some(routes), Some(method)) => match method.route().index {
                Some(index) if !routes.indexes.contains(&index) => Err(disabled(method, index)),
                _ => self.handle(routes, method, body).await,
            },
        };
        // v2 errors = a code alone (draft ZIP "Errors": no message, no details), a method this
        // server does not know included
        #[cfg(feature = "lcp-v2")]
        let answered = match path.starts_with(V2_SERVICE) {
            true => answered.map_err(|status| Status::new(status.code(), "")),
            false => answered,
        };
        answered.unwrap_or_else(Status::into_http)
    }

    /// The registry's handler column: one arm per [`Method`], off one `GrpcSnapshot`
    ///
    /// - body collected once (its method's cap), decoded here to the handler's message
    async fn handle<B>(
        &self,
        routes: &RouteDeps<S, V>,
        method: Method,
        body: B,
    ) -> Result<Response<Body>, Status>
    where
        B: http_body::Body,
        B::Error: std::fmt::Display,
    {
        use wire::{decode, decode_each};
        use Method::*;

        let request = wire::collect_request(body, Some(method)).await?;
        let grpc_snapshot = routes.grpc_snapshots.load();
        let served = || grpc_snapshot.served().map_err(wire::unavailable);
        let compact_blocks = || {
            let served = served()?;
            let reader = view(served.views().compact_block(), method);
            Ok::<_, Status>(blocks::CompactBlocks { served, reader, reads: self.reads.clone() })
        };
        #[cfg(feature = "lcp-v2")]
        let compact_blocks_v2 = || {
            let served = served()?;
            let reader = view(served.views().compact_block_v2(), method);
            Ok::<_, Status>(v2::CompactBlocks { served, reader, reads: self.reads.clone() })
        };
        #[cfg(feature = "verification")]
        let verification = || {
            let served = served()?;
            let reader = view(served.views().verification_v2(), method);
            let reads = self.reads.clone();
            Ok::<_, Status>(verification::Verification { served, reader, reads })
        };
        let tree_states = || {
            // the NFS publish itself: memo identity (`served()` = its served tip)
            let nothing = || wire::unavailable(Unavailable::NothingServed);
            let indexed = grpc_snapshot.indexed().ok_or_else(nothing)?;
            let reader = view(indexed.served().views().tree_state(), method);
            let (indexed, memos) = (Arc::clone(indexed), Arc::clone(&self.tree_states));
            let reads = self.reads.clone();
            Ok::<_, Status>(tree_state::TreeStateReads { indexed, reader, memos, reads })
        };
        let address_index = || {
            let served = served()?;
            let reader = view(served.views().transparent_address(), method);
            let reader = reader.as_of(served.tip().height).with_max_rows(routes.max_address_rows);
            let (network, reads) = (served.params().network, self.reads.clone());
            Ok::<_, Status>(transparent_address::AddressIndex { reader, network, reads })
        };

        match method {
            GetLatestBlock => Ok(blocks::get_latest_block(served()?)),
            GetBlock => blocks::get_block(compact_blocks()?, decode(&request)?).await,
            GetBlockRange => blocks::get_block_range(compact_blocks()?, decode(&request)?),
            GetBlockRangeNullifiers => deprecated_nullifiers::get_block_range_nullifiers(
                compact_blocks()?,
                decode(&request)?,
            ),
            GetTreeState => tree_state::get_tree_state(&tree_states()?, decode(&request)?).await,
            GetLatestTreeState => tree_state::get_latest_tree_state(&tree_states()?).await,
            GetSubtreeRoots => {
                tree_state::get_subtree_roots(&tree_states()?, decode(&request)?).await
            }
            GetAddressUtxos => {
                let index = address_index()?;
                transparent_address::get_address_utxos(index, decode(&request)?).await
            }
            GetAddressUtxosStream => {
                let index = address_index()?;
                transparent_address::get_address_utxos_stream(index, decode(&request)?).await
            }
            GetTaddressBalance => {
                let index = address_index()?;
                transparent_address::get_taddress_balance(index, decode(&request)?).await
            }
            GetTaddressBalanceStream => {
                let (index, request) = (address_index()?, decode_each(&request)?);
                transparent_address::get_taddress_balance_stream(index, request).await
            }
            GetTaddressTransactions | GetTaddressTxids => {
                transparent_address::get_taddress_transactions(
                    address_index()?,
                    routes.validators.clone(),
                    Arc::clone(&grpc_snapshot),
                    decode(&request)?,
                )
                .await
            }
            SendTransaction => {
                transactions::send_transaction(&routes.chain_view, decode(&request)?).await
            }
            GetMempoolTx => mempool::get_mempool_tx(&grpc_snapshot, decode(&request)?),
            GetMempoolStream => mempool::get_mempool_stream(&grpc_snapshot),
            GetTransaction => {
                let validators = &routes.validators;
                let filter = decode(&request)?;
                transactions::get_transaction(validators, &grpc_snapshot, &self.reads, filter).await
            }
            GetLightdInfo => info::get_lightd_info(&grpc_snapshot, routes.network, routes.version),
            GetStandardFee => info::get_standard_fee(&grpc_snapshot, routes.network),
            #[cfg(feature = "lcp-v2")]
            V2GetServerInfo => {
                let blocks = compact_blocks_v2()?;
                let capabilities = [
                    Some(zingod_proto::proto::lightclient_v2::Capability::LightClient),
                    #[cfg(feature = "verification")]
                    verification::capability(&routes.indexes),
                ];
                let served = (routes.version, &capabilities[..]);
                let transports = self.transports.get().map_or(&[][..], Vec::as_slice);
                let request = decode(&request)?;
                v2::get_server_info(&grpc_snapshot, blocks, served, transports, request).await
            }
            #[cfg(feature = "lcp-v2")]
            V2GetCompactBlockRange => {
                v2::get_compact_block_range(compact_blocks_v2()?, decode(&request)?).await
            }
            #[cfg(feature = "lcp-v2")]
            V2GetBlock => {
                v2::get_block(compact_blocks_v2()?, &routes.validators, decode(&request)?).await
            }
            #[cfg(feature = "lcp-v2")]
            V2StreamTip => {
                let from = tip_stream::from(decode(&request)?)?;
                served()?;
                // fed from the first stream on (no v2 client = no validator fetch)
                let log = self.tip_log.get_or_init(|| {
                    let sources = tip_stream::TipSources {
                        snapshots: routes.grpc_snapshots.clone(),
                        validators: routes.validators.clone(),
                        reads: self.reads.clone(),
                    };
                    tip_stream::spawn(sources, routes.tip_stream_depth)
                });
                tip_stream::stream_tip(log, from).await
            }
            #[cfg(feature = "lcp-v2")]
            V2GetStandardFee => v2::get_standard_fee(&grpc_snapshot, routes.network),
            #[cfg(feature = "lcp-v2")]
            V2SendTransaction => {
                let (view, utxos) = (&routes.chain_view, &routes.grpc_snapshots);
                v2::send_transaction(view, utxos, routes.network, decode(&request)?).await
            }
            #[cfg(feature = "lcp-v2")]
            V2GetSubtreeRoots => v2::get_subtree_roots(&tree_states()?, decode(&request)?).await,
            #[cfg(feature = "verification")]
            V2GetBlockAuth => {
                verification::get_block_auth(verification()?, decode(&request)?).await
            }
            #[cfg(feature = "verification")]
            V2GetBlockRangeAuth => {
                verification::get_block_range_auth(verification()?, decode(&request)?).await
            }
            #[cfg(feature = "verification")]
            V2GetHistoryProof => {
                verification::get_history_proof(verification()?, decode(&request)?).await
            }
            #[cfg(feature = "verification")]
            V2GetFilterHeaders => {
                verification::get_filter_headers(verification()?, decode(&request)?)
            }
            #[cfg(all(feature = "lcp-v2", not(feature = "verification")))]
            V2GetBlockAuth | V2GetBlockRangeAuth | V2GetHistoryProof | V2GetFilterHeaders => {
                let method = method.name();
                Err(Status::unimplemented(format!("{method} needs the verification feature")))
            }
        }
    }
}

/// `method`'s index view ([`Method::route`])
///
/// - `answer` refused a disabled index already: `None` = `RouteDeps.indexes` ⊄ the NFS's
fn view<T>(view: Option<T>, method: Method) -> T {
    view.unwrap_or_else(|| panic!("{}: RouteDeps.indexes ⊆ the NFS publish's", method.name()))
}

/// `method` needs `index`, which the operator left off
fn disabled(method: Method, index: IndexKind) -> Status {
    let (method, index) = (method.name(), index.name());
    Status::unimplemented(format!("{method} needs the {index} index, which is not enabled"))
}

/// Never fails: every refusal is a gRPC status in the response
impl<S, V, ReqBody> tower::Service<Request<ReqBody>> for Dispatch<S, V>
where
    S: ChainDataSource,
    V: PinnedView,
    ReqBody: http_body::Body + Send + 'static,
    ReqBody::Data: Send,
    ReqBody::Error: std::fmt::Display,
{
    type Response = Response<Body>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<ReqBody>) -> Self::Future {
        let wired = Arc::clone(&self.0);
        let path = request.uri().path().to_owned();
        let method = Method::of_request(&request);
        let deadline = deadline::of(request.headers());
        Box::pin(async move {
            Ok(deadline::apply(deadline, wired.answer(method, &path, request.into_body())).await)
        })
    }
}

#[cfg(test)]
mod tests {
    use tonic::Code;
    use zingod_chainview::TrustedValidatorSet;
    use zingod_source::testing::{h, MockChain};
    use zingod_sync::IndexKind;

    use strum::VariantArray as _;

    use super::{Method, Reply};
    use crate::testing::{
        answer, decode_frames, dispatch, fixed_snapshots, framed_request, indexed, request_at,
        routes_over, routes_serving, MAINNET,
    };

    /// Each method's `Reply` = its proto response side, so the latency metric it feeds can't drift
    /// from the wire (`returns (stream …)` = `Stream`)
    #[test]
    fn every_method_replies_as_the_proto_declares() {
        let proto = include_str!("../../zingod-proto/lightwallet-protocol/walletrpc/service.proto");
        let declared: std::collections::HashMap<&str, Reply> = proto
            .lines()
            .filter_map(|line| {
                let (name, rest) = line.trim().strip_prefix("rpc ")?.split_once('(')?;
                let returns = rest.split_once("returns")?.1.trim_start();
                let reply =
                    if returns.starts_with("(stream ") { Reply::Stream } else { Reply::One };
                Some((name.trim(), reply))
            })
            .collect();
        let methods = Method::VARIANTS.iter();
        #[cfg(feature = "lcp-v2")]
        let methods = methods.filter(|method| !method.is_v2());
        let drifted: Vec<_> = methods
            .map(|method| (method.name(), method.route().reply))
            .filter(|(name, reply)| declared.get(name) != Some(reply))
            .map(|(name, reply)| (name, reply, declared.get(name)))
            .collect();
        assert!(drifted.is_empty(), "methods vs service.proto (name, ours, proto's): {drifted:?}");
    }

    /// v2: every `IndexService` rpc = one `v2.` method, its `Reply` = the proto's response side
    ///
    /// - each service's path → its own method only (v2 names on v1's path, v1 names on v2's = none)
    #[cfg(feature = "lcp-v2")]
    #[test]
    fn every_v2_method_replies_as_the_proto_declares() {
        let proto = include_str!("../../zingod-proto/proto/lightclient_v2.proto");
        let declared: std::collections::BTreeMap<&str, Reply> = proto
            .lines()
            .filter_map(|line| {
                let (name, rest) = line.trim().strip_prefix("rpc ")?.split_once('(')?;
                let returns = rest.split_once("returns")?.1.trim_start();
                let reply =
                    if returns.starts_with("(stream ") { Reply::Stream } else { Reply::One };
                Some((name.trim(), reply))
            })
            .collect();
        let ours: std::collections::BTreeMap<&str, Reply> = Method::VARIANTS
            .iter()
            .filter_map(|method| Some((method.name().strip_prefix("v2.")?, method.route().reply)))
            .collect();
        assert_eq!(declared.len(), 11, "IndexService rpcs parsed");
        assert_eq!(ours, declared, "v2 methods vs lightclient_v2.proto (name → reply)");

        // call framing + gRPC name a method by its full path: each rpc resolves to its own
        let v1 = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/";
        let v2 = "/zcash.lightclient.v2.IndexService/";
        let resolved: std::collections::BTreeMap<&str, Option<&str>> = declared
            .keys()
            .map(|&rpc| (rpc, Method::of(&format!("{v2}{rpc}")).map(|method| &method.name()[3..])))
            .collect();
        let own: std::collections::BTreeMap<&str, Option<&str>> =
            declared.keys().map(|&rpc| (rpc, Some(rpc))).collect();
        assert_eq!(resolved, own, "every proto rpc's full path → its own v2 method");
        #[rustfmt::skip]
        let cases = [
            (format!("{v1}GetBlock"),         Some(Method::GetBlock)),
            (format!("{v1}v2.GetServerInfo"), None),
            (format!("{v2}v2.GetServerInfo"), None),
            (format!("{v2}GetLightdInfo"),    None),
            (format!("{v1}GetServerInfo"),    None),
        ];
        for (path, expected) in cases {
            assert_eq!(Method::of(&path), expected, "{path}");
        }
    }

    /// Routed with only tree_state configured, nothing served yet:
    ///
    /// - enabled method = `UNAVAILABLE` (retry)
    /// - disabled method = `UNIMPLEMENTED` naming its index, served or not
    /// - a method reading no index (`GetLatestBlock`, `GetLightdInfo`) = never disabled
    /// - an unknown path = `UNIMPLEMENTED`
    #[tokio::test]
    async fn config_enables_each_method_and_an_unknown_path_is_unimplemented() {
        use tower::Service as _;
        use Code::{Unavailable, Unimplemented};
        use Method::*;

        let chain = MockChain::regtest();
        let node = chain.validator(chain.genesis());
        let (routes, _unspawned, _) = routes_over(&node, MAINNET, &[IndexKind::TreeState]);
        let mut router = dispatch(routes);

        let syncing = || "the indexes are syncing: nothing served yet".to_owned();
        let off = |method: Method, index: &str| {
            format!("{} needs the {index} index, which is not enabled", method.name())
        };
        let unknown = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/Ping";
        let health = "/grpc.health.v1.Health/Check";
        #[rustfmt::skip]
        let cases = [
            (GetLatestBlock.path(),   Unavailable,   syncing()),
            (GetLightdInfo.path(),    Unavailable,   syncing()),
            (GetTreeState.path(),     Unavailable,   syncing()),
            (GetBlockRange.path(),    Unimplemented, off(GetBlockRange, "compact_block")),
            (GetBlock.path(),         Unimplemented, off(GetBlock, "compact_block")),
            (GetAddressUtxos.path(),  Unimplemented, off(GetAddressUtxos, "transparent_address")),
            (GetTaddressTxids.path(), Unimplemented, off(GetTaddressTxids, "transparent_address")),
            (unknown.to_owned(),      Unimplemented, format!("{unknown}: no such method")),
            (health.to_owned(),       Unimplemented, format!("{health}: no such method")),
        ];
        for (path, code, message) in cases {
            let response = router.call(request_at(&path, bytes::Bytes::new())).await;
            let (_, status) = answer(response.expect("infallible")).await;
            assert_eq!((status.code(), status.message()), (code, message.as_str()), "{path}");
        }
    }

    /// G1, zingolib #2835: views durable through 3, served tip 2 (bulk sync: views run ahead of
    /// the root publication's tip)
    #[tokio::test]
    async fn latest_rpcs_answer_the_served_tip_and_a_named_height_each_indexs_durable() {
        use prost::Message as _;
        use tower::Service as _;
        use zingod_proto::proto::compact_formats::CompactBlock;
        use zingod_proto::proto::service::{BlockId, BlockRange, LightdInfo, TreeState};
        use Method::*;

        let mut chain = MockChain::regtest().network(MAINNET);
        let durable = chain.mine_empty(3);
        let served = chain.at(h(2));
        let indexes = [IndexKind::CompactBlock, IndexKind::TreeState];
        let views = indexes.map(|kind| indexed(kind, &chain, durable)).to_vec();
        let snapshots = fixed_snapshots(&chain, served, views, TrustedValidatorSet::default(), &[]);
        let mut router = dispatch(routes_serving(MAINNET, &indexes, snapshots));
        let mut call = async |method: Method, message: Vec<u8>| {
            let response = router.call(framed_request(method, message.into())).await;
            let (chunks, status) = answer(response.expect("infallible")).await;
            (chunks.concat(), status)
        };
        let at = |height| BlockId { height, hash: Vec::new() };
        fn one<M: prost::Message + Default>(body: &[u8]) -> Option<M> {
            decode_frames(body).into_iter().next()
        }

        let (latest, _) = call(GetLatestBlock, Vec::new()).await;
        let expected = BlockId { height: 2, hash: served.hash.0.to_vec() };
        assert_eq!(one::<BlockId>(&latest), Some(expected), "GetLatestBlock: the served tip");
        let (state, _) = call(GetLatestTreeState, Vec::new()).await;
        let height = one::<TreeState>(&state).map(|state| state.height);
        assert_eq!(height, Some(2), "GetLatestTreeState: the served tip");
        let (info, _) = call(GetLightdInfo, Vec::new()).await;
        let height = one::<LightdInfo>(&info).map(|info| info.block_height);
        assert_eq!(height, Some(2), "GetLightdInfo.blockHeight: the served tip");

        let range = BlockRange { start: Some(at(0)), end: Some(at(9)), pool_types: Vec::new() };
        let (blocks, status) = call(GetBlockRange, range.encode_to_vec()).await;
        let heights: Vec<_> =
            decode_frames::<CompactBlock>(&blocks).iter().map(|b| b.height).collect();
        assert_eq!(heights, [0, 1, 2, 3], "GetBlockRange 0..=9: to the durable 3 ({status:?})");
        assert_eq!(status.code(), Code::OutOfRange, "GetBlockRange 0..=9 past the durable 3");

        let (block, status) = call(GetBlock, at(3).encode_to_vec()).await;
        let height = one::<CompactBlock>(&block).map(|block| block.height);
        assert_eq!(height, Some(3), "GetBlock 3: durable past the served tip ({status:?})");
        let (state, status) = call(GetTreeState, at(3).encode_to_vec()).await;
        let height = one::<TreeState>(&state).map(|state| state.height);
        assert_eq!(height, Some(3), "GetTreeState 3: durable past the served tip ({status:?})");
        for method in [GetTreeState, GetBlock] {
            let (_, status) = call(method, at(4).encode_to_vec()).await;
            assert_eq!(status.code(), Code::NotFound, "{method:?} 4, past every index: {status:?}");
        }
    }
}
