//! `zcash.lightclient.v2.IndexService` (feature `lcp-v2`): every non-verification method
//!
//! - statuses = a code alone (`Wired::answer` drops the message; in-stream ends built empty)
//! - compact blocks = stored records, each wrapped as `GetCompactBlockRangeResponse.block` by a
//!   prefix (no decode)
//! - full blocks (`GetBlock`, `StreamTip`) = a validator's (or peer's) consensus bytes over the
//!   stored record (tree data, fees), checked against the record's hash + the header's merkle root

use bytes::Bytes;
use futures::StreamExt as _;
use http::Response;
use tonic::{body::Body, Status};
use zcash_protocol::consensus::{
    BlockHeight, NetworkType, NetworkUpgrade, Parameters, UPGRADES_IN_ORDER,
};
use zingod_grpc_snapshot::GrpcSnapshot;
use zingod_index_compact_block_v2::{CompactBlockV2Reader, RangeCursor};
use zingod_nfs::IndexesAtBlock;
use zingod_persistence::{OverlayView, PinnedView};
use zingod_proto::frame::{frame_into, split_frame};
use zingod_proto::proto::lightclient_v2 as v2;
use zingod_sync::IndexKind;

use zcash_protocol::{BlockHash, ShieldedPool, TxId};
use zingod_chainview::{ChainView, ChainViewSnapshot, SubmitError, UnspentOutputs};
use zingod_index_compact_block_v2::encode_block;
use zingod_primitives::protocol::{conventional_fee, standard_fee};
use zingod_primitives::types::SubtreeRoot;
use zingod_source::{ChainDataSource, RejectionCause};
use zingod_traffic::{TrafficBalancer, Urgency};

use super::tree_state::TreeStateReads;
use crate::read_pool::ReadPool;
use crate::wire::{self, streamed_response, unary_response};

/// `GetServerInfoResponse.protocol_version`: `2.MINOR.PATCH` (draft ZIP "Versioning"; minor =
/// the mandatory baseline served, major = the wire identity)
const PROTOCOL_VERSION: &str = "2.0.0";

/// A response's one stored record: field 1, length-delimited
const BLOCK_KEY: u8 = 0x0a;

pub(crate) struct CompactBlocks<'a, V> {
    pub(crate) served: &'a IndexesAtBlock<V>,
    pub(crate) reader: CompactBlockV2Reader<OverlayView<V>>,
    pub(crate) reads: ReadPool,
}

impl<V> CompactBlocks<'_, V> {
    /// Highest height answered (the v2 index's, capped at the served tip)
    fn served_through(&self) -> BlockHeight
    where
        V: zingod_persistence::View,
    {
        self.served.answers_through(IndexKind::CompactBlockV2)
    }
}

/// `GetServerInfo`
///
/// - `tip` = the v2 index's answerable top (what `GetCompactBlockRange` serves through)
/// - `genesis_hash`, tip hash: off the v2 records (a read thread: genesis sits on disk)
/// - `upgrades` = every one the schedule activates, increasing height
/// - `donation_address` unset (no operator setting yet)
/// - `transports` = [`Dispatch::advertise`](crate::service::Dispatch::advertise)'s
/// - `capabilities` = each `Some` (`VERIFICATION`: `routes/verification.rs`)
pub(crate) async fn get_server_info<V: PinnedView>(
    grpc_snapshot: &GrpcSnapshot<V>,
    blocks: CompactBlocks<'_, V>,
    (version, capabilities): (&str, &[Option<v2::Capability>]),
    transports: &[v2::TransportEndpoint],
    _: v2::GetServerInfoRequest,
) -> Result<Response<Body>, Status> {
    let schedule = grpc_snapshot.lightd().map_err(wire::unavailable)?.schedule;
    let through = blocks.served_through();
    let reader = blocks.reader;
    let hashes = move || [BlockHeight::from(0), through].map(|at| reader.block_hash(at));
    let [genesis, tip] = blocks.reads.read(hashes).await?;
    let held = |hash: Option<zcash_protocol::BlockHash>| {
        let hash = hash.unwrap_or_else(|| panic!("v2 view holds 0..={through} (answers_through)"));
        hash.0.to_vec()
    };
    let mut upgrades: Vec<(NetworkUpgrade, BlockHeight)> = UPGRADES_IN_ORDER
        .iter()
        .filter_map(|&upgrade| schedule.activation_height(upgrade).map(|at| (upgrade, at)))
        .collect();
    upgrades.sort_by_key(|&(_, at)| at);
    let upgrade = |(upgrade, at): (NetworkUpgrade, BlockHeight)| v2::NetworkUpgrade {
        name: upgrade.to_string(),
        consensus_branch_id: u32::from(upgrade.branch_id()),
        activation_height: u64::from(at),
    };
    let info = v2::GetServerInfoResponse {
        protocol_version: PROTOCOL_VERSION.to_string(),
        genesis_hash: held(genesis),
        tip: Some(v2::BlockId { height: u64::from(through), hash: held(tip) }),
        upgrades: upgrades.into_iter().map(upgrade).collect(),
        server_name: "zingod".to_string(),
        server_version: version.to_string(),
        donation_address: String::new(),
        transports: transports.to_vec(),
        capabilities: capabilities.iter().flatten().map(|&served| i32::from(served)).collect(),
    };
    Ok(unary_response(wire::frame(&info)))
}

/// `GetCompactBlockRange`: `start_height` to `end_height` both inclusive (start above end =
/// descending), each the served block at its height
///
/// - `start_height` past the served top = `OUT_OF_RANGE` before any block
/// - `end_height` past it = the blocks through the top, then `OUT_OF_RANGE` (never an early `OK`)
pub(crate) async fn get_compact_block_range<V: PinnedView>(
    blocks: CompactBlocks<'_, V>,
    request: v2::GetCompactBlockRangeRequest,
) -> Result<Response<Body>, Status> {
    let (start, end) = (block_height(request.start_height), block_height(request.end_height));
    let through = blocks.served_through();
    if start > through {
        return Err(Status::out_of_range(""));
    }
    let past_tip = (end > through).then(|| Status::out_of_range(""));
    let cursor = RangeCursor::new(blocks.reader, start, end, through)
        .expect("v2 view's tip >= answers_through >= start");
    let chunks =
        futures::stream::try_unfold((cursor, blocks.reads), |(cursor, reads)| async move {
            let (cursor, chunk) = next_chunk(cursor, &reads).await?;
            Ok(chunk.map(|chunk| (wrapped(&chunk), (cursor, reads))))
        });
    Ok(wire::streaming(chunks.chain(futures::stream::iter(past_tip.map(Err)))))
}

/// `GetBlock`: the full `Block` of the served block at `height`
///
/// - `height` past the served top = `OUT_OF_RANGE`
/// - no member's bytes = that block (decode, hash, merkle root) = `UNAVAILABLE` (member reported)
pub(crate) async fn get_block<S: ChainDataSource, V: PinnedView>(
    blocks: CompactBlocks<'_, V>,
    validators: &TrafficBalancer<S>,
    request: v2::GetBlockRequest,
) -> Result<Response<Body>, Status> {
    let height = block_height(request.height);
    if height > blocks.served_through() {
        return Err(Status::out_of_range(""));
    }
    let reader = blocks.reader;
    let held = move || reader.block(height).zip(reader.block_hash(height));
    let (record, hash) = blocks.reads.read(held).await?.expect("v2 view holds 0..=answers_through");
    let (framed, _) = full_block(validators, &blocks.reads, record, hash).await?;
    Ok(unary_response(framed))
}

/// A member's bytes of block `hash` as its v2 `Block` over its stored `record`, framed on a
/// read thread as field 1 (`GetBlockResponse.block` = `StreamTipResponse.block`: one framing
/// serves both) + its txids
pub(super) async fn full_block<S: ChainDataSource>(
    validators: &TrafficBalancer<S>,
    reads: &ReadPool,
    record: Bytes,
    hash: BlockHash,
) -> Result<(Bytes, Vec<TxId>), Status> {
    let answered = validators.raw_block(hash, Urgency::Tip).await;
    let raw = answered.value;
    let built = reads
        .read(move || {
            let (block, full) = zingod_source::decode_full_block(&raw).ok()?;
            let ours = block.header().hash == hash && block.check_body().is_ok();
            let block = ours.then(|| encode_block(&record, &block, &full)).flatten()?;
            let txid = |tx: &v2::Transaction| tx.txid[..].try_into().map(TxId::from_bytes);
            let txids = block.vtx.iter().map(txid).collect::<Result<_, _>>().ok()?;
            Some((wire::frame(&v2::GetBlockResponse { block: Some(block) }), txids))
        })
        .await?;
    built.ok_or_else(|| {
        validators.report(answered.ticket, &NotTheBlock(hash));
        Status::unavailable("")
    })
}

/// A member's bytes for `hash` that decode to another block, or to none
#[derive(Debug, thiserror::Error)]
#[error("bytes served for block {0} do not decode to it")]
struct NotTheBlock(BlockHash);

/// `GetStandardFee`: ZIP 317's marginal fee for the block after the verified best (per logical
/// action, never a whole transaction's fee)
pub(crate) fn get_standard_fee<V>(
    grpc_snapshot: &GrpcSnapshot<V>,
    network: NetworkType,
) -> Result<Response<Body>, Status> {
    let best = grpc_snapshot.tips().best;
    let best = best.ok_or(zingod_grpc_snapshot::Unavailable::NoChain).map_err(wire::unavailable)?;
    let marginal = standard_fee(network, best.height + 1);
    let fee =
        v2::GetStandardFeeResponse { marginal_fee_zat: u64::from(marginal), estimator_version: 0 };
    Ok(unary_response(wire::frame(&fee)))
}

/// `SendTransaction`: validated then broadcast through the chain view (as v1's), the verdict a
/// `SendResult` + `RejectReason`
///
/// - admission check (draft ZIP "Errors") = `validate_transaction`: bytes + expiry here, then one
///   holder's `checkadmission`; a refusal never reaches a relay
/// - a refusal's reason: `EXPIRED` judged here before any validator is asked; already known,
///   expired, double spend = the validator's refusal, by its code + text ([`RejectionCause`]: no
///   typed cause on its wire); `FEE_TOO_LOW` = any other refusal of a transaction [`underpaid`]
///   here (arithmetic, no text); the rest `INVALID`
/// - `reject_reason` set only with `REJECTED` (else left at its default: a client ignores it)
/// - no trusted validator reachable = `UNAVAILABLE`
pub(crate) async fn send_transaction<S: ChainDataSource>(
    chain_view: &ChainView<S>,
    utxos: &dyn UnspentOutputs,
    network: NetworkType,
    request: v2::SendTransactionRequest,
) -> Result<Response<Body>, Status> {
    use v2::{RejectReason, SendResult};
    let raw = request.transaction;
    let broadcast = async {
        let validated = chain_view.validate_transaction(raw.clone()).await?;
        chain_view.broadcast_transaction(validated).await
    };
    let (result, reject_reason) = match broadcast.await {
        Ok(_) => (SendResult::Accepted, None),
        Err(SubmitError::Rejected(rejection)) => match rejection.cause() {
            RejectionCause::AlreadyKnown => (SendResult::AlreadyKnown, None),
            RejectionCause::Expired => (SendResult::Rejected, Some(RejectReason::Expired)),
            RejectionCause::DoubleSpend => (SendResult::Rejected, Some(RejectReason::DoubleSpend)),
            RejectionCause::Other => {
                let view = chain_view.subscriber().current();
                let reason = match underpaid(&view, utxos, network, &raw) {
                    true => RejectReason::FeeTooLow,
                    false => RejectReason::Invalid,
                };
                (SendResult::Rejected, Some(reason))
            }
        },
        Err(SubmitError::Unreachable { .. }) => return Err(Status::unavailable("")),
    };
    let sent = v2::SendTransactionResponse {
        result: result.into(),
        reject_reason: reject_reason.map_or_else(i32::default, i32::from),
    };
    Ok(unary_response(wire::frame(&sent)))
}

/// Draft ZIP "Errors" `FEE_TOO_LOW`: `raw`'s fee below ZIP 317's conventional fee for the block
/// above the verified best
///
/// - fee = Σ prevout values − Σ outputs + the pools' value balances (prevouts: served UTXO set,
///   else a held transaction's), conventional fee = `marginal_fee` x max(2, logical actions)
/// - `false` = paid, or no exact fee here (a prevout unknown or spent, nothing verified yet): no
///   guess
fn underpaid(
    view: &ChainViewSnapshot,
    utxos: &dyn UnspentOutputs,
    network: NetworkType,
    raw: &[u8],
) -> bool {
    let Some(best) = view.best() else { return false };
    let Some((fee, logical_actions)) = view.fee_paid(utxos, raw) else { return false };
    u64::from(fee) < conventional_fee(network, best.height + 1, logical_actions)
}

/// `GetSubtreeRoots`: one slice of `pool`'s level-16 roots completed at or below the v2 top
///
/// - no pool set = Sapling (the enum's zero); a value outside the three = `INVALID_ARGUMENT`
/// - `start_index` past the last root = empty `OK`; `max_entries` 0 = through the last
/// - whole or refused before the first byte (one memoized slice, as v1's)
pub(crate) async fn get_subtree_roots<V: PinnedView>(
    tree_states: &TreeStateReads<V>,
    request: v2::GetSubtreeRootsRequest,
) -> Result<Response<Body>, Status> {
    let pool = match v2::Pool::try_from(request.pool) {
        Ok(v2::Pool::Sapling) => ShieldedPool::Sapling,
        Ok(v2::Pool::Orchard) => ShieldedPool::Orchard,
        Ok(v2::Pool::Ironwood) => ShieldedPool::Ironwood,
        Err(_) => return Err(Status::invalid_argument("")),
    };
    let roots = tree_states.memoized_v2_subtree_roots(pool, subtree_root).await?;
    let slice = roots.slice(request.start_index, request.max_entries);
    Ok(streamed_response((!slice.is_empty()).then_some(slice).into_iter().collect()))
}

/// Root `index` → framed `GetSubtreeRootsResponse` (hash in internal order, as every v2 hash)
fn subtree_root(index: u32, root: &SubtreeRoot) -> Bytes {
    wire::frame(&v2::GetSubtreeRootsResponse {
        index,
        root: root.root.0.to_vec(),
        completing_hash: root.completing.hash.0.to_vec(),
        completing_height: u64::from(root.completing.height),
    })
}

/// A request's height (past `u32` = above every tip: its method's `OUT_OF_RANGE`)
pub(super) fn block_height(height: u64) -> BlockHeight {
    BlockHeight::from(u32::try_from(height).unwrap_or(u32::MAX))
}

/// Cursor's next chunk (`None` = spent): a disk step on a read thread, a layer step inline
async fn next_chunk<V: PinnedView>(
    mut cursor: RangeCursor<V>,
    reads: &ReadPool,
) -> Result<(RangeCursor<V>, Option<Bytes>), Status> {
    if !cursor.next_touches_disk() {
        let chunk = cursor.next_chunk();
        return Ok((cursor, chunk));
    }
    reads
        .read(move || {
            let chunk = cursor.next_chunk();
            (cursor, chunk)
        })
        .await
}

/// Each framed record of `chunk` → framed response holding it as field 1
/// (`GetCompactBlockRangeResponse.block`, `GetBlockAuthResponse.block_auth`,
/// `GetBlockRangeAuthResponse.block_auth`)
///
/// - `BLOCK_KEY` + varint length prefixed to the record's message bytes (one copy, no decode)
pub(super) fn wrapped(chunk: &[u8]) -> Bytes {
    let mut out = Vec::with_capacity(chunk.len() + chunk.len() / 256 + 16);
    let mut rest = chunk;
    while !rest.is_empty() {
        let (record, after) = split_frame(rest).expect("compact_block_v2: stored records frame");
        frame_into(&mut out, |out| {
            out.push(BLOCK_KEY);
            let len = u64::try_from(record.len()).expect("usize = u64 (64-bit targets only)");
            prost::encoding::encode_varint(len, out);
            out.extend_from_slice(record);
        });
        rest = after;
    }
    Bytes::from(out)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use prost::Message as _;
    use tonic::Code;
    use tower::Service as _;
    use zcash_protocol::consensus::NetworkUpgrade;
    use zcash_protocol::local_consensus::LocalNetwork;
    use zingod_proto::frame::FRAME_HEADER;
    use zingod_proto::proto::lightclient_v2 as v2;
    use zingod_source::testing::{h, MockChain};
    use zingod_sync::IndexKind;

    use crate::service::Method;
    use crate::testing::{
        answer, decode_frames, dispatch, framed_request, indexed_v2, routes_over, routes_serving,
        seamed_snapshots, MAINNET,
    };

    /// Every upgrade through NU5 at genesis (Orchard live), NU6 at 3, NU6.1 at 6, none later
    fn staggered() -> LocalNetwork {
        LocalNetwork::from_activation_heights(|upgrade| match upgrade {
            NetworkUpgrade::Nu6 => Some(h(3)),
            NetworkUpgrade::Nu6_1 => Some(h(6)),
            NetworkUpgrade::Nu6_2 | NetworkUpgrade::Nu6_3 | NetworkUpgrade::Nu7 => None,
            _ => Some(h(0)),
        })
    }

    /// Genesis ..= 8 (block n: n sapling outputs + one orchard action), durable through 4, 5 ..= 8
    /// in NFS layers: every range = the stored records in walk order, each the `block` of one
    /// `GetCompactBlockRangeResponse`, re-encoded byte for byte; a height past the top (past
    /// `u32` included) = `OUT_OF_RANGE`, a code alone
    #[tokio::test]
    async fn compact_block_range_serves_stored_records_wrapped_across_the_nfs_seam() {
        let mut chain = MockChain::regtest().network(MAINNET).upgrades(staggered());
        for at in 1u32..=8 {
            chain.mine(|b| {
                b.tx(|t| {
                    let t = (0..at).fold(t, |t, leaf| t.sapling_output(16 * at + leaf));
                    t.orchard_action(at, at)
                })
            });
        }
        let (root, top) = (chain.at(h(4)), chain.tip());
        let snapshots = seamed_snapshots(&chain, root, top, indexed_v2(&chain, root));
        let loaded = snapshots.load();
        let reader = loaded.served().expect("served").views().compact_block_v2().expect("on");
        let stored: Vec<Bytes> = (0..=8).map(|n| reader.block(h(n)).expect("held")).collect();
        let resident = [h(4), h(5), h(8)].map(|at| reader.resident_block(at).is_some());
        assert_eq!(resident, [false, true, true], "fixture: 4 on disk, 5 ..= 8 in NFS layers");
        let indexes = [IndexKind::UtxoSet, IndexKind::TreeState, IndexKind::CompactBlockV2];
        let router = dispatch(routes_serving(MAINNET, &indexes, snapshots.clone()));

        // case, start_height, end_height, heights streamed, code
        type Case = (&'static str, u64, u64, Vec<u32>, Code);
        #[rustfmt::skip]
        let cases: [Case; 9] = [
            ("ascending across the seam",  2,        7,        (2..=7).collect(),       Code::Ok),
            ("descending across the seam", 7,        2,        (2..=7).rev().collect(), Code::Ok),
            ("descending to genesis",      1,        0,        vec![1, 0],              Code::Ok),
            ("both ends one layer block",  6,        6,        vec![6],                 Code::Ok),
            ("no heights set: genesis",    0,        0,        vec![0],                 Code::Ok),
            ("end past the top",           3,        20,       (3..=8).collect(),       Code::OutOfRange),
            ("end past u32",               7,        u64::MAX, vec![7, 8],              Code::OutOfRange),
            ("start past the top",         9,        12,       vec![],                  Code::OutOfRange),
            ("start past u32",             u64::MAX, 2,        vec![],                  Code::OutOfRange),
        ];
        for (case, start_height, end_height, heights, code) in cases {
            let message =
                v2::GetCompactBlockRangeRequest { start_height, end_height }.encode_to_vec();
            let request = framed_request(Method::V2GetCompactBlockRange, message.into());
            let (chunks, status) = answer(router.clone().call(request).await.expect("ok")).await;

            let streamed = decode_frames::<v2::GetCompactBlockRangeResponse>(&chunks.concat());
            let inner: Vec<Vec<u8>> = streamed
                .iter()
                .map(|response| response.block.as_ref().expect("block set").encode_to_vec())
                .collect();
            let expected: Vec<Vec<u8>> = heights
                .iter()
                .map(|&n| stored[usize::try_from(n).expect("u32 fits")][FRAME_HEADER..].to_vec())
                .collect();
            assert!(inner == expected, "{case}: blocks {heights:?}, stored bytes re-wrapped");
            assert_eq!((status.code(), status.message()), (code, ""), "{case}: code alone");
        }
    }

    /// Served through 8 (5 ..= 8 in layers): protocol 2.0.0, genesis + tip off the v2 records,
    /// every scheduled upgrade in height order with its branch id, the advertised transports,
    /// `CAPABILITY_LIGHT_CLIENT` alone (verification off)
    #[tokio::test]
    async fn server_info_names_genesis_the_v2_tip_and_every_scheduled_upgrade() {
        let mut chain = MockChain::regtest().network(MAINNET).upgrades(staggered());
        let top = chain.mine_empty(8);
        let root = chain.at(h(4));
        let snapshots = seamed_snapshots(&chain, root, top, indexed_v2(&chain, root));
        let indexes = [IndexKind::UtxoSet, IndexKind::TreeState, IndexKind::CompactBlockV2];
        let mut router = dispatch(routes_serving(MAINNET, &indexes, snapshots));
        let transports = vec![
            v2::TransportEndpoint {
                transport: v2::Transport::Grpc.into(),
                address: "https://zec.example:443".to_string(),
                public_key: Vec::new(),
            },
            v2::TransportEndpoint {
                transport: v2::Transport::Quic.into(),
                address: "zec.example:443".to_string(),
                public_key: vec![7; 32],
            },
        ];
        router.advertise(transports.clone());

        let message = v2::GetServerInfoRequest {}.encode_to_vec();
        let request = framed_request(Method::V2GetServerInfo, message.into());
        let (chunks, status) = answer(router.call(request).await.expect("infallible")).await;

        assert_eq!(status.code(), Code::Ok, "{status:?}");
        let upgrade = |name: &str, consensus_branch_id, activation_height| v2::NetworkUpgrade {
            name: name.to_string(),
            consensus_branch_id,
            activation_height,
        };
        #[rustfmt::skip]
        let upgrades = vec![
            upgrade("Overwinter", 0x5ba8_1b19, 0),
            upgrade("Sapling",    0x76b8_09bb, 0),
            upgrade("Blossom",    0x2bb4_0e60, 0),
            upgrade("Heartwood",  0xf5b9_230b, 0),
            upgrade("Canopy",     0xe9ff_75a6, 0),
            upgrade("Nu5",        0xc2d6_d0b4, 0),
            upgrade("Nu6",        0xc8e7_1055, 3),
            upgrade("Nu6.1",      0x4dec_4df0, 6),
        ];
        let expected = v2::GetServerInfoResponse {
            protocol_version: "2.0.0".to_string(),
            genesis_hash: chain.genesis().hash.0.to_vec(),
            tip: Some(v2::BlockId { height: 8, hash: top.hash.0.to_vec() }),
            upgrades,
            server_name: "zingod".to_string(),
            server_version: "1.0.0-test".to_string(),
            donation_address: String::new(),
            transports,
            capabilities: vec![v2::Capability::LightClient.into()],
        };
        let answered = decode_frames::<v2::GetServerInfoResponse>(&chunks.concat());
        assert_eq!(answered, vec![expected], "one GetServerInfoResponse");
    }

    /// Every v2 refusal = its code alone: nothing served = `UNAVAILABLE`, its index off or not
    /// built = `UNIMPLEMENTED`; v1's path never reaches a v2 method (and keeps its message)
    #[tokio::test]
    async fn v2_refusals_are_a_code_alone_and_v1_paths_never_reach_v2() {
        let chain = MockChain::regtest().network(MAINNET);
        let all = [IndexKind::UtxoSet, IndexKind::TreeState, IndexKind::CompactBlockV2];
        let (unserved, _never_driven, _never_merged) =
            routes_over(&chain.validator(chain.genesis()), MAINNET, &all);
        let (unserved, v1_only) = (
            dispatch(unserved),
            dispatch(
                routes_over(&chain.validator(chain.genesis()), MAINNET, &[IndexKind::TreeState]).0,
            ),
        );
        let range =
            v2::GetCompactBlockRangeRequest { start_height: 0, end_height: 0 }.encode_to_vec();
        let info = v2::GetServerInfoRequest {}.encode_to_vec();
        // case, router, method, message, code
        #[rustfmt::skip]
        let cases = [
            ("info, nothing served",   unserved.clone(), Method::V2GetServerInfo,        info.clone(),  Code::Unavailable),
            ("range, nothing served",  unserved.clone(), Method::V2GetCompactBlockRange, range.clone(), Code::Unavailable),
            ("range, index off",       v1_only.clone(),  Method::V2GetCompactBlockRange, range,         Code::Unimplemented),
            ("GetBlock, nothing served", unserved.clone(), Method::V2GetBlock,           vec![],        Code::Unavailable),
            ("roots, nothing served",  unserved.clone(), Method::V2GetSubtreeRoots,      vec![],        Code::Unavailable),
            ("roots, index off",       v1_only.clone(),  Method::V2GetSubtreeRoots,      vec![],        Code::Unimplemented),
            ("StreamTip, no from",     unserved.clone(), Method::V2StreamTip,            vec![],        Code::InvalidArgument),
            ("GetBlockAuth, index off",      unserved.clone(), Method::V2GetBlockAuth,      vec![], Code::Unimplemented),
            ("GetBlockRangeAuth, index off", unserved.clone(), Method::V2GetBlockRangeAuth, vec![], Code::Unimplemented),
            ("GetHistoryProof, index off",   unserved.clone(), Method::V2GetHistoryProof,   vec![], Code::Unimplemented),
            ("GetFilterHeaders, index off",  unserved,         Method::V2GetFilterHeaders,  vec![], Code::Unimplemented),
        ];
        for (case, mut router, method, message, code) in cases {
            let request = framed_request(method, message.into());
            let (_, status) = answer(router.call(request).await.expect("infallible")).await;
            assert_eq!((status.code(), status.message()), (code, ""), "{case}");
        }

        let mut router = v1_only;
        let unknown = "/zcash.lightclient.v2.IndexService/GetNoSuchThing";
        let request = crate::testing::request_at(unknown, bytes::Bytes::new());
        let (_, status) = answer(router.call(request).await.expect("infallible")).await;
        let unknown = (status.code(), status.message());
        assert_eq!(unknown, (Code::Unimplemented, ""), "a v2 method this server does not know");
        let v1_path = "/cash.z.wallet.sdk.rpc.CompactTxStreamer/v2.GetServerInfo";
        let request = crate::testing::request_at(v1_path, info.into());
        let (_, status) = answer(router.call(request).await.expect("infallible")).await;
        assert_eq!(status.code(), Code::Unimplemented, "v2 name on v1's path: {status:?}");
        assert!(status.message().contains("no such method"), "v1 keeps its message: {status:?}");
    }

    /// Five roots framed as the memo frames them, then a v2 index with no subtree complete:
    /// - each message = its index, root, completing hash (internal order) + height (slicing =
    ///   `a_root_request_is_one_slice_of_the_framed_list`)
    /// - routed: every pool an empty `OK` (no pool set = Sapling); a value outside the three =
    ///   `INVALID_ARGUMENT` alone
    #[tokio::test]
    async fn subtree_roots_carry_index_and_completing_block_and_refuse_an_unknown_pool() {
        use zcash_protocol::BlockHash;
        use zingod_primitives::types::{BlockRef, SubtreeRoot, TreeRoot};

        let roots: Vec<SubtreeRoot> = (0..5u8)
            .map(|seed| SubtreeRoot {
                root: TreeRoot([seed; 32]),
                completing: BlockRef {
                    hash: BlockHash([0xf0 | seed; 32]),
                    height: (u32::from(seed) * 10).into(),
                },
            })
            .collect();
        let framed = (0..).zip(&roots).map(|(index, root)| super::subtree_root(index, root));
        let framed = crate::routes::tree_state::FramedRoots::framed(framed);
        let expected: Vec<_> = (0..5u8)
            .map(|seed| v2::GetSubtreeRootsResponse {
                index: u32::from(seed),
                root: vec![seed; 32],
                completing_hash: vec![0xf0 | seed; 32],
                completing_height: u64::from(seed) * 10,
            })
            .collect();
        let messages = decode_frames::<v2::GetSubtreeRootsResponse>(&framed.slice(0, 0));
        assert_eq!(messages, expected, "each root's message, in index order");

        let mut chain = MockChain::regtest().network(MAINNET).upgrades(staggered());
        let top = chain.mine(|b| b.tx(|t| t.sapling_output(1).orchard_action(1, 1)));
        let snapshots =
            seamed_snapshots(&chain, chain.genesis(), top, indexed_v2(&chain, chain.genesis()));
        let indexes = [IndexKind::UtxoSet, IndexKind::TreeState, IndexKind::CompactBlockV2];
        let router = dispatch(routes_serving(MAINNET, &indexes, snapshots));
        // case, pool, code
        #[rustfmt::skip]
        let cases = [
            ("no pool set", i32::default(),            Code::Ok),
            ("sapling",     v2::Pool::Sapling as i32,  Code::Ok),
            ("orchard",     v2::Pool::Orchard as i32,  Code::Ok),
            ("ironwood",    v2::Pool::Ironwood as i32, Code::Ok),
            ("unknown 3",   3,                         Code::InvalidArgument),
        ];
        for (case, pool, code) in cases {
            let message = v2::GetSubtreeRootsRequest { pool, start_index: 0, max_entries: 0 };
            let request = framed_request(Method::V2GetSubtreeRoots, message.encode_to_vec().into());
            let (chunks, status) = answer(router.clone().call(request).await.expect("ok")).await;
            assert_eq!((status.code(), status.message(), chunks.len()), (code, "", 0), "{case}");
        }
    }

    /// Event as asserted: block (height, hash), rollback to height, mempool add / remove (txid),
    /// tip (height, hash)
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Seen {
        Block(u32, Vec<u8>),
        Rollback(u32, Vec<u8>),
        Add(Vec<u8>),
        Remove(Vec<u8>),
        Tip(u32, Vec<u8>),
    }

    /// One `StreamTip` body read event by event (a data frame may batch several)
    ///
    /// - `tips` = each `tip` passed over by [`Events::next`] (quiet stretches between its events)
    struct Events {
        body: std::pin::Pin<Box<tonic::body::Body>>,
        buffered: std::collections::VecDeque<Seen>,
        tips: Vec<Seen>,
    }

    impl Events {
        async fn read(&mut self) -> Seen {
            use http_body_util::BodyExt as _;
            use v2::stream_tip_response::Event;
            while self.buffered.is_empty() {
                let frame = self.body.frame().await.expect("a frame").expect("in-band");
                let data = frame.into_data().unwrap_or_else(|end| panic!("stream ended: {end:?}"));
                let events = decode_frames::<v2::StreamTipResponse>(&data);
                self.buffered.extend(events.into_iter().map(|response| {
                    match response.event.expect("event set") {
                        Event::Block(block) => Seen::Block(block.height as u32, block.hash),
                        Event::Rollback(id) => Seen::Rollback(id.height as u32, id.hash),
                        Event::MempoolAdd(tx) => Seen::Add(tx.txid),
                        Event::MempoolRemove(txid) => Seen::Remove(txid),
                        Event::Tip(id) => Seen::Tip(id.height as u32, id.hash),
                    }
                }));
            }
            self.buffered.pop_front().expect("filled")
        }

        /// Next `n` events other than `tip`
        async fn next(&mut self, n: usize) -> Vec<Seen> {
            let mut seen = Vec::with_capacity(n);
            while seen.len() < n {
                match self.read().await {
                    tip @ Seen::Tip(..) => self.tips.push(tip),
                    event => seen.push(event),
                }
            }
            seen
        }
    }

    /// Live routes over a validator following `chain` at `tip`, v2 served there (folded fresh)
    async fn serve_at(
        live: &crate::testing::LiveRoutes,
        chain: &MockChain,
        tip: zingod_primitives::types::BlockRef,
    ) {
        use std::sync::Arc;
        use zingod_header_chain::HeaderChainSnapshot;
        use zingod_source::testing::within;
        live.chain_view.set_chain(Some(HeaderChainSnapshot::of(chain, tip)));
        let views = indexed_v2(chain, tip);
        live.nfs.send_replace(Some(Arc::new(crate::testing::indexed_at(chain, tip, views))));
        let served = || live.grpc_snapshots.load().tips().served == Some(tip);
        within("served", crate::testing::until(served)).await;
    }

    /// Block 2 in every pool, served at 3 by a live validator:
    /// - `GetBlock` at its height = `encode_block` of the validator's bytes over the stored record
    /// - a height past the top (past `u32` included) = `OUT_OF_RANGE`, a code alone
    #[tokio::test(start_paused = true)]
    async fn get_block_is_the_validators_bytes_over_the_record_at_its_height() {
        let alice = zingod_source::testing::p2pkh([0xaa; 20]);
        let mut chain = MockChain::regtest().network(MAINNET).upgrades(staggered());
        let one = chain.mine(|b| b.coinbase(|c| c.pay(&alice, 20_000)));
        let paid = chain.output(one, 0, 0);
        let two = chain.mine(|b| {
            b.tx(|t| {
                t.spend(paid)
                    .pay(&alice, 15_000)
                    .fee(5_000)
                    .sapling_spend(1)
                    .sapling_output(2)
                    .orchard_action(3, 4)
            })
        });
        let tip = chain.mine_empty(1);
        let node = chain.validator(tip);
        let indexes = [IndexKind::UtxoSet, IndexKind::TreeState, IndexKind::CompactBlockV2];
        let live = crate::testing::LiveRoutes::over(&node, MAINNET, &indexes);
        serve_at(&live, &chain, tip).await;
        let record = {
            let snapshot = live.grpc_snapshots.load();
            let reader = snapshot.served().expect("served").views().compact_block_v2().expect("on");
            reader.block(h(2)).expect("held")
        };
        let (decoded, full) =
            zingod_source::decode_full_block(chain.block_bytes(two.hash)).expect("decodes");
        let expected = zingod_index_compact_block_v2::encode_block(&record, &decoded, &full);
        let expected = expected.expect("its record");
        let get = async |height: u64| {
            let message = v2::GetBlockRequest { height }.encode_to_vec();
            let request = framed_request(Method::V2GetBlock, message.into());
            answer(live.router.clone().call(request).await.expect("infallible")).await
        };

        let (chunks, status) = get(2).await;
        assert_eq!(status.code(), Code::Ok, "{status:?}");
        let [response] = <[v2::GetBlockResponse; 1]>::try_from(decode_frames(&chunks.concat()))
            .expect("one response");
        assert_eq!(response.block, Some(expected), "block 2 in full");
        for (case, height) in [("past the top", 4), ("past u32", u64::MAX)] {
            let (chunks, status) = get(height).await;
            let refused = (status.code(), status.message(), chunks.len());
            assert_eq!(refused, (Code::OutOfRange, "", 0), "{case}");
        }
    }

    /// One `StreamTip` from block 8 of 10 (named by height + hash) through a mined tx, an
    /// eviction, a reorg, then quiet:
    /// - opening: blocks 9, 10 then the mempool (tx 1)
    /// - block 11 mines tx 1: block, no removal; tx 2 heard then evicted: add, remove
    /// - fork at 10 outgrows 11: rollback to 10, then 11', 12'
    /// - nothing more: `tip` = 12' no sooner than 30 s after the last event, then again; every
    ///   earlier `tip` = a block sent before it
    /// - a `from` off the best chain, above the top, or with no whole hash refused by code before
    ///   any event
    #[tokio::test(start_paused = true)]
    async fn stream_tip_follows_blocks_mempool_and_reorgs_from_a_recent_block() {
        let alice = zingod_source::testing::p2pkh([0xaa; 20]);
        let mut chain = MockChain::regtest().network(MAINNET).upgrades(staggered());
        let funded = chain.mine(|b| b.coinbase(|c| c.pay(&alice, 50_000).pay(&alice, 50_000)));
        let ten = chain.mine_empty(9);
        let (first, second) = (chain.output(funded, 0, 0), chain.output(funded, 0, 1));
        let tx1 = chain.submit(|t| t.spend(first).pay(&alice, 49_000).fee(1_000));
        let node = chain.validator(ten);
        node.hear(&chain, tx1);
        let indexes = [IndexKind::UtxoSet, IndexKind::TreeState, IndexKind::CompactBlockV2];
        let live = crate::testing::LiveRoutes::over(&node, MAINNET, &indexes);
        serve_at(&live, &chain, ten).await;
        let listed = |count: usize| {
            let snapshot = live.grpc_snapshots.load();
            move || snapshot.mempool().is_ok_and(|m| m.entries().count() == count)
        };
        zingod_source::testing::within("tx 1 listed", crate::testing::until(|| listed(1)())).await;
        let hash = |chain: &MockChain, at| chain.at(h(at)).hash.0.to_vec();
        let open = async |height: u64, hash: Vec<u8>| {
            let message = v2::StreamTipRequest { from: Some(v2::BlockId { height, hash }) };
            let request = framed_request(Method::V2StreamTip, message.encode_to_vec().into());
            live.router.clone().call(request).await.expect("infallible")
        };

        // case, from height, from hash, code
        #[rustfmt::skip]
        let refusals = [
            ("off the best chain", 8,        vec![0xee; 32], Code::NotFound),
            ("above the top",      11,       vec![0xee; 32], Code::OutOfRange),
            ("past u32",           u64::MAX, vec![0xee; 32], Code::OutOfRange),
            ("31-byte hash",       8,        vec![0xee; 31], Code::InvalidArgument),
            ("no hash",            8,        vec![],         Code::InvalidArgument),
        ];
        for (case, height, named, code) in refusals {
            let (chunks, status) = answer(open(height, named).await).await;
            assert_eq!((status.code(), status.message(), chunks.len()), (code, "", 0), "{case}");
        }
        let mut events = Events {
            body: Box::pin(open(8, hash(&chain, 8)).await.into_body()),
            buffered: Default::default(),
            tips: Vec::new(),
        };
        let txid = |txid: zcash_protocol::TxId| txid.as_ref().to_vec();
        assert_eq!(
            events.next(3).await,
            vec![
                Seen::Block(9, hash(&chain, 9)),
                Seen::Block(10, hash(&chain, 10)),
                Seen::Add(txid(tx1))
            ],
            "opening: blocks after 8, then the mempool"
        );

        let raw1 = chain.tx_bytes(tx1).expect("held").to_vec();
        let eleven = chain.mine(|b| b.raw_tx(raw1));
        node.follow(&chain, eleven);
        serve_at(&live, &chain, eleven).await;
        assert_eq!(
            events.next(1).await,
            vec![Seen::Block(11, hash(&chain, 11))],
            "11 mines tx 1: no removal"
        );

        let tx2 = chain.submit(|t| t.spend(second).pay(&alice, 49_000).fee(1_000));
        node.hear(&chain, tx2);
        assert_eq!(events.next(1).await, vec![Seen::Add(txid(tx2))], "tx 2 heard");
        node.evict(tx2);
        assert_eq!(events.next(1).await, vec![Seen::Remove(txid(tx2))], "tx 2 evicted");

        let twelve = chain.fork(h(10)).mine_empty(2).tip();
        node.follow(&chain, twelve);
        serve_at(&live, &chain, twelve).await;
        let seen = events.next(3).await;
        assert_eq!(
            seen[..3],
            [
                Seen::Rollback(10, hash(&chain, 10)),
                Seen::Block(11, hash(&chain, 11)),
                Seen::Block(12, hash(&chain, 12))
            ],
            "reorg: rollback to the fork point, then the new branch"
        );

        let tops = [
            Seen::Tip(10, hash(&chain, 10)),
            Seen::Tip(11, eleven.hash.0.to_vec()),
            Seen::Tip(11, hash(&chain, 11)),
            Seen::Tip(12, hash(&chain, 12)),
        ];
        let strays: Vec<&Seen> = events.tips.iter().filter(|tip| !tops.contains(tip)).collect();
        assert_eq!(strays, Vec::<&Seen>::new(), "quiet stretches so far: a tip no block sent");
        let twelfth = Seen::Tip(12, hash(&chain, 12));
        for beat in ["first", "second"] {
            let quiet = tokio::time::Instant::now();
            let tip = events.read().await;
            assert_eq!(tip, twelfth, "{beat} quiet stretch: the tip");
            assert!(
                quiet.elapsed() >= crate::routes::tip_stream::TIP_INTERVAL,
                "{beat}: {:?}",
                quiet.elapsed()
            );
        }
    }

    /// Tip 5 held by one validator:
    /// - `SendTransaction`: accepted = `ACCEPTED` whatever its fee; already known =
    ///   `ALREADY_KNOWN`, `reject_reason` left at its default; any other verdict = `REJECTED`:
    ///   expired or double spend as the validator names it (one verdict per cause), else
    ///   `FEE_TOO_LOW` iff its fee is below the conventional fee for block 6 (10,000: 1 zat short
    ///   = too low, exact = `INVALID`, whatever the validator's text), a fee no prevout prices =
    ///   `INVALID`; expiry <= the tip = `EXPIRED` with no validator asked; unparseable =
    ///   `INVALID`; unreachable = `UNAVAILABLE` alone
    /// - `GetStandardFee` = the marginal fee for block 6 (5 000 zat per logical action),
    ///   estimator 0
    #[tokio::test(start_paused = true)]
    async fn send_transaction_names_each_refusal_and_the_fee_is_the_marginal_fee() {
        use zcash_protocol::ShieldedPool::Sapling;
        use zcash_transparent::bundle::OutPoint;
        use zingod_header_chain::HeaderChainSnapshot;
        use zingod_source::testing::{p2pkh, raw_transaction, raw_transparent, within};
        use zingod_source::SendRawTransactionError::Rejected;

        let alice = p2pkh([0xaa; 20]);
        let mut chain = MockChain::regtest();
        let funded = chain.mine(|b| b.coinbase(|c| c.pay(&alice, 100_000)));
        let coin = chain.output(funded, 0, 0);
        chain.mine(|b| b.tx(|t| t.spend(coin).sapling_output(1).value_balance(Sapling, -100_000)));
        let tip = chain.mine_empty(3);
        // one Sapling spend + output (1 logical action) taking `fee` out of the pool block 2
        // funded: its fee, against mainnet block 6's conventional 5,000 x 2
        let mut shielded = |tag: u32, fee: i64| {
            let txid = chain.submit(|t| {
                t.sapling_spend(tag).sapling_output(tag + 10).value_balance(Sapling, fee)
            });
            let raw = chain.tx_bytes(txid).expect("held").to_vec();
            chain.evict(txid);
            raw
        };
        let short = [shielded(1, 9_999), shielded(2, 9_999)];
        let paid = [shielded(3, 10_000), shielded(4, 10_000)];
        let orphan = raw_transparent(&[OutPoint::new([7; 32], 0)], &[(&alice, 1)]).1;
        let node = chain.validator(tip);
        let live = crate::testing::LiveRoutes::over(&node, MAINNET, &[]);
        live.chain_view.set_chain(Some(HeaderChainSnapshot::of(&chain, tip)));
        let reader = live.chain_view.subscriber();
        let held = || {
            let published = live.grpc_snapshots.load().tips().best == Some(tip);
            published && !reader.current().held_by().is_empty()
        };
        within("tip 5 held + published", crate::testing::until(held)).await;
        let router = live.router.clone();
        let send = async |transaction: Vec<u8>| {
            let message = v2::SendTransactionRequest { transaction }.encode_to_vec();
            let request = framed_request(Method::V2SendTransaction, message.into());
            let (chunks, status) = answer(router.clone().call(request).await.expect("ok")).await;
            let results = decode_frames::<v2::SendTransactionResponse>(&chunks.concat());
            // (result, raw `reject_reason`): 0 = its default, also `INVALID`'s number
            let results: Vec<_> = results.iter().map(|r| (r.result(), r.reject_reason)).collect();
            (status.code(), status.message().to_owned(), results)
        };
        use v2::RejectReason::{DoubleSpend, Expired, FeeTooLow, Invalid};
        use v2::SendResult::{Accepted, AlreadyKnown, Rejected as Refused};
        let ok = |result, reason: Option<v2::RejectReason>| {
            let reason = reason.map_or(0, |reason| reason as i32);
            (Code::Ok, String::new(), vec![(result, reason)])
        };

        let accepted = ok(Accepted, None);
        assert_eq!(send(raw_transaction(9, 0).1).await, accepted, "no expiry");
        assert_eq!(send(raw_transaction(8, 6).1).await, accepted, "expires above the tip");
        let unpaid = "failed to verify ZIP-317 transaction rules, transaction was not inserted \
            to mempool: Unpaid actions is higher than the limit";
        let branch = "transaction uses an incorrect consensus branch id";
        let [short_a, short_b] = short;
        let [paid_a, paid_b] = paid;
        // an empty transaction (fee 0), distinct per seed
        let empty = |seed| raw_transaction(seed, 0).1;
        // case, validator code, reason, the transaction, result, reject reason
        #[rustfmt::skip]
        let verdicts = [
            ("held",                     -1,  "transaction already exists in mempool", empty(10), AlreadyKnown, None),
            ("spent on the chain",       -25, "bad-txns-inputs-spent",                 empty(14), Refused,      Some(DoubleSpend)),
            ("expired at the validator", -26, "tx-overwinter-expired",                 empty(15), Refused,      Some(Expired)),
            ("fee 9,999, fee refusal",   -25, unpaid,                                  short_a,   Refused,      Some(FeeTooLow)),
            ("fee 9,999, other refusal", -25, branch,                                  short_b,   Refused,      Some(FeeTooLow)),
            ("fee 10,000, fee refusal",  -25, unpaid,                                  paid_a,    Refused,      Some(Invalid)),
            ("fee 10,000, other refusal", -25, branch,                                 paid_b,    Refused,      Some(Invalid)),
            ("prevout unknown: no fee",  -25, unpaid,                                  orphan,    Refused,      Some(Invalid)),
        ];
        for (case, code, message, transaction, result, reason) in verdicts {
            node.relay(Err(Rejected { code, message: message.to_owned() }));
            assert_eq!(send(transaction).await, ok(result, reason), "{case}: {code} {message:?}");
        }
        let asked = node.calls("checkadmission");
        let expired = send(raw_transaction(30, 5).1).await;
        assert_eq!(expired, ok(Refused, Some(Expired)), "expiry = the tip");
        assert_eq!(send(vec![9u8; 8]).await, ok(Refused, Some(Invalid)), "unparseable");
        assert_eq!(node.calls("checkadmission"), asked, "expired, unparseable: no validator asked");

        let request = framed_request(Method::V2GetStandardFee, bytes::Bytes::new());
        let (chunks, _) = answer(router.clone().call(request).await.expect("ok")).await;
        let fee = decode_frames::<v2::GetStandardFeeResponse>(&chunks.concat());
        let expected = v2::GetStandardFeeResponse { marginal_fee_zat: 5_000, estimator_version: 0 };
        assert_eq!(fee, vec![expected], "marginal fee at best + 1");

        node.lacks(&["checkadmission"]);
        node.reachable(&["sendrawtransaction"], false);
        let unsent = send(raw_transaction(20, 0).1).await;
        assert_eq!(unsent, (Code::Unavailable, String::new(), vec![]), "validator unreachable");
    }
}
