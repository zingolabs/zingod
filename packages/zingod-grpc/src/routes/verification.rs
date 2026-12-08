//! `zcash.lightclient.v2.IndexService` verification methods (draft ZIP "Verification (opt-in)"),
//! off the verification-v2 index (feature `verification`)
//!
//! - served = `RouteDeps.indexes` holds [`IndexKind::VerificationV2`]: the one switch behind
//!   `CAPABILITY_VERIFICATION` and these four methods (off = `UNIMPLEMENTED` each)
//! - `BlockAuth` = stored records, each wrapped as its response's field 1 by a prefix (no decode)
//! - every index read on a read thread

use bytes::Bytes;
use futures::StreamExt as _;
use http::Response;
use tonic::{body::Body, Status};
use zcash_protocol::consensus::{BlockHeight, NetworkUpgrade, Parameters};
use zingod_index_verification_v2::{ProofError, VerificationReader};
use zingod_nfs::IndexesAtBlock;
use zingod_persistence::{OverlayView, PinnedView};
use zingod_proto::proto::lightclient_v2 as v2;
use zingod_sync::IndexKind;

use super::v2::{block_height, wrapped};
use crate::read_pool::ReadPool;
use crate::wire::{self, unary_response};

/// Leaves one `GetHistoryProof` proves (past it = `RESOURCE_EXHAUSTED`)
const MAX_PROOF_LEAVES: usize = 1024;

/// Filter headers one read thread step frames
const FILTER_HEADER_WINDOW: u32 = 4096;

pub(crate) struct Verification<'a, V> {
    pub(crate) served: &'a IndexesAtBlock<V>,
    pub(crate) reader: VerificationReader<OverlayView<V>>,
    pub(crate) reads: ReadPool,
}

/// `GetServerInfo`'s `CAPABILITY_VERIFICATION` (`Some` = `RouteDeps.indexes` with the index)
pub(crate) fn capability(indexes: &[IndexKind]) -> Option<v2::Capability> {
    indexes.contains(&IndexKind::VerificationV2).then_some(v2::Capability::Verification)
}

impl<V: PinnedView> Verification<'_, V> {
    /// Highest height answered (the verification index's, capped at the served tip)
    fn served_through(&self) -> BlockHeight {
        self.served.answers_through(IndexKind::VerificationV2)
    }
}

/// `GetBlockAuth`: the `BlockAuth` of the served block at `height`
///
/// - `height` past the served top = `OUT_OF_RANGE`
pub(crate) async fn get_block_auth<V: PinnedView>(
    verification: Verification<'_, V>,
    request: v2::GetBlockAuthRequest,
) -> Result<Response<Body>, Status> {
    let height = block_height(request.height);
    if height > verification.served_through() {
        return Err(Status::out_of_range(""));
    }
    let reader = verification.reader;
    let held = verification.reads.read(move || reader.block_auth(height)).await?;
    let record = held.expect("verification view holds 0..=answers_through");
    Ok(unary_response(wrapped(&record)))
}

/// `GetBlockRangeAuth`: `start_height` to `end_height` both inclusive (start above end =
/// descending), as `GetCompactBlockRange` answers the same bounds
///
/// - `start_height` past the served top = `OUT_OF_RANGE` before any block; `end_height` past
///   it = the blocks through the top, then `OUT_OF_RANGE`
pub(crate) async fn get_block_range_auth<V: PinnedView>(
    verification: Verification<'_, V>,
    request: v2::GetBlockRangeAuthRequest,
) -> Result<Response<Body>, Status> {
    let (start, end) = (block_height(request.start_height), block_height(request.end_height));
    let through = verification.served_through();
    if start > through {
        return Err(Status::out_of_range(""));
    }
    let past_tip = (end > through).then(|| Status::out_of_range(""));
    let last = end.min(through);
    let walk = (Some(start), verification.reader, verification.reads);
    let chunks = futures::stream::try_unfold(walk, move |(next, reader, reads)| async move {
        let Some(first) = next else { return Ok(None) };
        let window = reader.clone();
        let (records, reached) = reads.read(move || window.auth_range(first, last)).await?;
        let next = match (reached == last, first > last) {
            (true, _) => None,
            (false, false) => Some(reached + 1),
            (false, true) => Some(reached - 1),
        };
        Ok(Some((wrapped(&records.concat()), (next, reader, reads))))
    });
    Ok(wire::streaming(chunks.chain(futures::stream::iter(past_tip.map(Err)))))
}

/// `GetFilterHeaders`: `header_h` from `start_height` to `end_height`, both inclusive (start above
/// end = descending), as `GetCompactBlockRange` answers the same bounds
///
/// - `start_height` past the served top = `OUT_OF_RANGE` before any header; `end_height` past
///   it = the headers through the top, then `OUT_OF_RANGE`
pub(crate) fn get_filter_headers<V: PinnedView>(
    verification: Verification<'_, V>,
    request: v2::GetFilterHeadersRequest,
) -> Result<Response<Body>, Status> {
    let (start, end) = (block_height(request.start_height), block_height(request.end_height));
    let through = verification.served_through();
    if start > through {
        return Err(Status::out_of_range(""));
    }
    let past_tip = (end > through).then(|| Status::out_of_range(""));
    let (start, last) = (u32::from(start), u32::from(end.min(through)));
    let walk = (Some(start), verification.reader, verification.reads);
    let chunks = futures::stream::try_unfold(walk, move |(next, reader, reads)| async move {
        let Some(first) = next else { return Ok(None) };
        // one window from `first` toward `last`: its far end, then where the next begins
        let (far, next) = match first > last {
            false => {
                let far = first.saturating_add(FILTER_HEADER_WINDOW - 1).min(last);
                (far, (far < last).then(|| far + 1))
            }
            true => {
                let far = first.saturating_sub(FILTER_HEADER_WINDOW - 1).max(last);
                (far, (far > last).then(|| far - 1))
            }
        };
        let window = reader.clone();
        let framed = move || {
            let (low, high) = (first.min(far), first.max(far));
            let mut headers: Vec<_> =
                (low..).zip(window.filter_headers(low.into(), high.into())).collect();
            if first > far {
                headers.reverse();
            }
            let mut framed = Vec::with_capacity(headers.len() * 48);
            for (height, header) in headers {
                let header =
                    v2::FilterHeader { height: u64::from(height), header: header.to_vec() };
                let response = v2::GetFilterHeadersResponse { filter_header: Some(header) };
                framed.extend_from_slice(&wire::frame(&response));
            }
            Bytes::from(framed)
        };
        let framed = reads.read(framed).await?;
        Ok(Some((framed, (next, reader, reads))))
    });
    Ok(wire::streaming(chunks.chain(futures::stream::iter(past_tip.map(Err)))))
}

/// `GetHistoryProof`: the ZIP 221 tree the block at `tip_height` commits to (the blocks of block
/// `tip_height - 1`'s upgrade through it), its peaks, the `leaf_heights` leaves then the leaf at
/// each of `work_points`, and every sibling on their paths once (by level, then left to right)
///
/// - the tip or a leaf past the served top (past `u32` included) = `OUT_OF_RANGE`
/// - a tip committing to no tree, a served leaf outside the tree, a work point != 32 bytes or
///   >= the tree's total work = `INVALID_ARGUMENT`
/// - more than [`MAX_PROOF_LEAVES`] leaves + work points = `RESOURCE_EXHAUSTED`
/// - `auth_data_root` (the tip's, each leaf's) + a 32-zero-byte `block_commitments_terminator`
///   from NU5 (the header field's preimage after the root), empty before
pub(crate) async fn get_history_proof<V: PinnedView>(
    verification: Verification<'_, V>,
    request: v2::GetHistoryProofRequest,
) -> Result<Response<Body>, Status> {
    let tip = block_height(request.tip_height);
    let leaves: Vec<_> = request.leaf_heights.iter().copied().map(block_height).collect();
    if leaves.len() + request.work_points.len() > MAX_PROOF_LEAVES {
        return Err(Status::resource_exhausted(""));
    }
    let work_points: Vec<[u8; 32]> = request
        .work_points
        .iter()
        .map(|point| point[..].try_into().map_err(|_| Status::invalid_argument("")))
        .collect::<Result<_, _>>()?;
    let through = verification.served_through();
    if tip > through || leaves.iter().any(|leaf| *leaf > through) {
        return Err(Status::out_of_range(""));
    }
    let schedule = verification.served.params().schedule;
    let reader = verification.reader;
    let proven = move || reader.history_proof(&schedule, tip, &leaves, &work_points);
    let proof = verification.reads.read(proven).await?.map_err(|refused| match refused {
        ProofError::NoTree { .. }
        | ProofError::NotALeaf { .. }
        | ProofError::PastTotalWork { .. } => Status::invalid_argument(""),
    })?;
    let terminator = match schedule.is_nu_active(NetworkUpgrade::Nu5, tip) {
        true => vec![0; 32],
        false => Vec::new(),
    };
    let root = |root: Option<[u8; 32]>| root.map_or_else(Vec::new, |root| root.to_vec());
    let leaves = proof.leaves.into_iter().map(|leaf| v2::HistoryNodeProof {
        leaf_height: u64::from(leaf.height),
        leaf_header: leaf.header,
        leaf_node: leaf.node,
        auth_data_root: root(leaf.auth_data_root),
    });
    let history_proof = v2::HistoryProof {
        tip_header: proof.tip_header,
        auth_data_root: root(proof.auth_data_root),
        block_commitments_terminator: terminator,
        peaks: proof.peaks,
        leaves: leaves.collect(),
        nodes: proof.nodes,
    };
    let response = v2::GetHistoryProofResponse { history_proof: Some(history_proof) };
    Ok(unary_response(wire::frame(&response)))
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use blake2b_simd::Params;
    use prost::Message as _;
    use tonic::Code;
    use tower::Service as _;
    use zcash_protocol::consensus::{BranchId, NetworkUpgrade};
    use zcash_protocol::local_consensus::LocalNetwork;
    use zingod_primitives::sha256d;
    use zingod_proto::proto::lightclient_v2 as v2;
    use zingod_source::testing::{h, p2pkh, MockChain};
    use zingod_sync::IndexKind;

    use crate::service::Method;
    use crate::testing::{
        answer, decode_frames, dispatch, framed_request, indexed_v2, routes_serving,
        seamed_snapshots, MAINNET,
    };

    /// BLAKE2b-256 of `parts` under `personal` (a client's own hashing: nothing of the server's)
    fn blake(personal: &[u8], parts: &[&[u8]]) -> Vec<u8> {
        let mut state = Params::new().hash_length(32).personal(personal).to_state();
        parts.iter().for_each(|part| _ = state.update(part));
        state.finalize().as_bytes().to_vec()
    }

    /// ZIP 244 / ZIP 229 txid as a client rebuilds it: the compact transaction's own fields (none
    /// = a transaction the compact block leaves out) + the served `DigestNodes`
    fn client_txid(
        branch: u32,
        compact: Option<&v2::CompactTx>,
        nodes: &v2::DigestNodes,
    ) -> Vec<u8> {
        let v6 = nodes.tx_version == 6;
        let none = v2::CompactTx::default();
        let compact = compact.unwrap_or(&none);

        let spends = match compact.spends.is_empty() {
            true => blake(b"ZTxIdSSpendsHash", &[]),
            false => {
                let nullifiers: Vec<&[u8]> = compact.spends.iter().map(|s| &s.nf[..]).collect();
                let compact = blake(b"ZTxIdSSpendCHash", &nullifiers);
                blake(b"ZTxIdSSpendsHash", &[&compact, &nodes.sapling_spends_noncompact_digest])
            }
        };
        let outputs = match compact.outputs.is_empty() {
            true => blake(b"ZTxIdSOutputHash", &[]),
            false => {
                let fields = compact.outputs.iter().flat_map(|output| {
                    [&output.cmu[..], &output.ephemeral_key[..], &output.ciphertext[..]]
                });
                let compact = blake(b"ZTxIdSOutC__Hash", &fields.collect::<Vec<_>>());
                let memos = &nodes.sapling_outputs_memos_digest;
                let noncompact = &nodes.sapling_outputs_noncompact_digest;
                blake(b"ZTxIdSOutputHash", &[&compact, memos, noncompact])
            }
        };
        let sapling = match compact.spends.is_empty() && compact.outputs.is_empty() {
            true => blake(b"ZTxIdSaplingHash", &[]),
            false => {
                let balance = nodes.sapling_value_balance.to_le_bytes();
                blake(b"ZTxIdSaplingHash", &[&spends, &outputs, &balance])
            }
        };
        // personalizations: bundle, compact actions; then memos, noncompact, flags, balance, anchor
        type Bundle<'a> = ([&'a [u8]; 2], &'a [v2::CompactOrchardAction], [&'a [u8]; 3], u32, i64);
        let actions = |(personal, actions, [memos, noncompact, anchor], flags, balance): Bundle| {
            if actions.is_empty() {
                return blake(personal[0], &[]);
            }
            let fields = actions.iter().flat_map(|action| {
                [
                    &action.nullifier[..],
                    &action.cmx[..],
                    &action.ephemeral_key[..],
                    &action.ciphertext[..],
                ]
            });
            let compact = blake(personal[1], &fields.collect::<Vec<_>>());
            let flags = [u8::try_from(flags).expect("one flag byte")];
            let balance = balance.to_le_bytes();
            blake(personal[0], &[&compact, memos, noncompact, &flags, &balance, anchor])
        };
        let orchard = actions((
            [if v6 { b"ZTxIdOrchardH_v6" } else { b"ZTxIdOrchardHash" }, b"ZTxIdOrcActCHash"],
            &compact.actions,
            [&nodes.orchard_memos_digest, &nodes.orchard_noncompact_digest, &nodes.orchard_anchor],
            nodes.orchard_flags,
            nodes.orchard_value_balance,
        ));
        let ironwood = actions((
            [b"ZTxIdIronwd_H_v6", b"ZTxIdIrnActCH_v6"],
            &compact.ironwood_actions,
            [&nodes.ironwood_memos_digest, &nodes.ironwood_noncompact_digest, &[]],
            nodes.ironwood_flags,
            nodes.ironwood_value_balance,
        ));

        let personal = [&b"ZcashTxHash_"[..], &branch.to_le_bytes()].concat();
        let mut parts =
            vec![&nodes.header_digest[..], &nodes.transparent_digest, &sapling, &orchard];
        if v6 {
            parts.push(&ironwood);
        }
        blake(&personal, &parts)
    }

    /// ZIP 244 T.2 as a client rebuilds it from a full `Transaction`: `vin`, the served
    /// `sequence_digest`, `vout`
    fn client_transparent_digest(tx: &v2::Transaction, sequence_digest: &[u8]) -> Vec<u8> {
        if tx.vin.is_empty() && tx.vout.is_empty() {
            return blake(b"ZTxIdTranspaHash", &[]);
        }
        let prevouts: Vec<Vec<u8>> = tx
            .vin
            .iter()
            .map(|input| [&input.prevout_txid[..], &input.prevout_index.to_le_bytes()].concat())
            .collect();
        let outputs: Vec<Vec<u8>> = tx
            .vout
            .iter()
            .map(|output| {
                let len = u8::try_from(output.script_pub_key.len()).expect("a short script");
                [&output.value.to_le_bytes()[..], &[len], &output.script_pub_key].concat()
            })
            .collect();
        let prevouts = blake(b"ZTxIdPrevoutHash", &[&prevouts.concat()]);
        let outputs = blake(b"ZTxIdOutputsHash", &[&outputs.concat()]);
        blake(b"ZTxIdTranspaHash", &[&prevouts, sequence_digest, &outputs])
    }

    /// Bitcoin's merkle root over `txids` (a lone node pairs with itself)
    fn merkle_root(txids: &[Vec<u8>]) -> Vec<u8> {
        let mut level = txids.to_vec();
        while level.len() > 1 {
            let pair = |pair: &[Vec<u8>]| {
                sha256d(&[&pair[0][..], &pair[pair.len() - 1][..]].concat()).to_vec()
            };
            level = level.chunks(2).map(pair).collect();
        }
        level.remove(0)
    }

    /// Sapling from genesis, NU5 at 3, NU6.3 at 5 (versions 4, 5, 6 in one chain); blocks 5 + 6
    /// in NFS layers. A verifying client, block by block:
    /// - `GetServerInfo` lists `LIGHT_CLIENT` + `VERIFICATION`
    /// - `GetBlockAuth`: every txid = its `TxAuthData.txid` (version 4) or rebuilt from the compact
    ///   transaction + `DigestNodes` (version 5, 6; a transaction the compact block leaves out
    ///   from the nodes alone); their merkle root = the header's; the header = the compact
    ///   block's hash; the full `Transaction`'s `vin` + `sequence_digest` + `vout` rebuild
    ///   `transparent_digest` (coinbase included)
    /// - `GetBlockRangeAuth` = those same messages either direction, bounds as
    ///   `GetCompactBlockRange`; a height past the top (past `u32` included) = `OUT_OF_RANGE`
    /// - `GetFilterHeaders` = the header chain rebuilt from the compact blocks' filters, either
    ///   direction, both ends included, the same bounds
    #[tokio::test]
    async fn a_verifying_client_rebuilds_every_txid_merkle_root_and_filter_header() {
        let upgrades = LocalNetwork::from_activation_heights(|upgrade| match upgrade {
            NetworkUpgrade::Nu7 => None,
            NetworkUpgrade::Nu6_3 => Some(h(5)),
            NetworkUpgrade::Nu5
            | NetworkUpgrade::Nu6
            | NetworkUpgrade::Nu6_1
            | NetworkUpgrade::Nu6_2 => Some(h(3)),
            _ => Some(h(0)),
        });
        let alice = p2pkh([0xaa; 20]);
        let mut chain = MockChain::regtest().network(MAINNET).upgrades(upgrades);
        let funded = chain.mine(|b| b.coinbase(|c| (0..6).fold(c, |c, _| c.pay(&alice, 50_000))));
        let coin = |vout: u32| chain.output(funded, 0, vout);
        let coins: Vec<_> = (0..6).map(coin).collect();
        // 2: version 4 (Sapling)
        chain.mine(|b| {
            b.tx(|t| t.spend(coins[0].clone()).pay(&alice, 40_000).fee(10_000)).tx(|t| {
                t.spend(coins[1].clone())
                    .pay(&alice, 45_000)
                    .fee(5_000)
                    .sapling_spend(1)
                    .sapling_output(2)
            })
        });
        // 3, 4: version 5 (transparent only, Sapling, Orchard, every v5 pool)
        chain.mine(|b| {
            b.tx(|t| t.spend(coins[2].clone()).pay(&alice, 49_000).fee(1_000))
                .tx(|t| t.sapling_spend(3).sapling_output(4).sapling_output(5))
                .tx(|t| t.sapling_output(6))
        });
        chain.mine(|b| {
            b.tx(|t| t.orchard_action(7, 8).orchard_action(9, 10)).tx(|t| {
                t.spend(coins[3].clone())
                    .pay(&alice, 45_000)
                    .fee(5_000)
                    .sapling_spend(11)
                    .orchard_action(12, 13)
            })
        });
        // 5, 6: version 6 (Ironwood alone, then every pool)
        chain.mine(|b| b.tx(|t| t.ironwood_action(14, 15)));
        let top = chain.mine(|b| {
            b.tx(|t| {
                t.spend(coins[4].clone())
                    .pay(&alice, 45_000)
                    .fee(5_000)
                    .sapling_spend(16)
                    .sapling_output(17)
                    .orchard_action(18, 19)
                    .ironwood_action(20, 21)
            })
            .tx(|t| t.spend(coins[5].clone()).pay(&alice, 49_000).fee(1_000))
        });
        let root = chain.at(h(4));
        let snapshots = seamed_snapshots(&chain, root, top, indexed_v2(&chain, root));
        let loaded = snapshots.load();
        let compact_blocks =
            loaded.served().expect("served").views().compact_block_v2().expect("on");
        let indexes = [
            IndexKind::UtxoSet,
            IndexKind::TreeState,
            IndexKind::CompactBlockV2,
            IndexKind::VerificationV2,
        ];
        let router = dispatch(routes_serving(MAINNET, &indexes, snapshots.clone()));
        let call = async |method: Method, message: Vec<u8>| {
            let request = framed_request(method, message.into());
            let (chunks, status) = answer(router.clone().call(request).await.expect("ok")).await;
            assert_eq!(status.message(), "", "{method:?}: a code alone");
            (chunks.concat(), status.code())
        };

        let (info, _) = call(Method::V2GetServerInfo, Vec::new()).await;
        let [info] =
            <[v2::GetServerInfoResponse; 1]>::try_from(decode_frames(&info)).expect("one response");
        let capabilities = [v2::Capability::LightClient, v2::Capability::Verification];
        assert_eq!(info.capabilities, capabilities.map(i32::from), "verification served");

        let mut versions = std::collections::BTreeSet::new();
        let mut auths = Vec::new();
        for height in 0..=6u32 {
            let request = v2::GetBlockAuthRequest { height: u64::from(height) }.encode_to_vec();
            let (framed, code) = call(Method::V2GetBlockAuth, request).await;
            assert_eq!(code, Code::Ok, "GetBlockAuth {height}");
            let [response] = <[v2::GetBlockAuthResponse; 1]>::try_from(decode_frames(&framed))
                .expect("one response");
            let auth = response.block_auth.expect("block_auth set");

            let record = compact_blocks.block(h(height)).expect("held");
            let compact = decode_frames::<v2::CompactBlock>(&record).remove(0);
            let block = chain.block(chain.at(h(height)).hash);
            let (decoded, full) =
                zingod_source::decode_full_block(chain.block_bytes(block.header().hash))
                    .expect("decodes");
            let full = zingod_index_compact_block_v2::encode_block(&record, &decoded, &full);
            let full = full.expect("its record");
            let branch = u32::from(BranchId::for_height(&chain.schedule().upgrades, h(height)));

            let mut txids = Vec::new();
            for (index, data) in (0u64..).zip(&auth.transactions) {
                let compact_tx = compact.vtx.iter().find(|tx| tx.index == index);
                let txid = match data.data.as_ref().expect("data set") {
                    v2::tx_auth_data::Data::Txid(txid) => {
                        versions.insert(4);
                        txid.clone()
                    }
                    v2::tx_auth_data::Data::Digests(nodes) => {
                        versions.insert(nodes.tx_version);
                        let transaction = &full.vtx[usize::try_from(index).expect("small")];
                        let transparent =
                            client_transparent_digest(transaction, &nodes.sequence_digest);
                        assert_eq!(
                            transparent, nodes.transparent_digest,
                            "block {height} tx {index}: T.2 from vin + sequence_digest + vout"
                        );
                        client_txid(branch, compact_tx, nodes)
                    }
                };
                txids.push(txid);
            }
            let mined: Vec<Vec<u8>> =
                block.transactions().iter().map(|tx| tx.txid.as_ref().to_vec()).collect();
            assert_eq!(txids, mined, "block {height}: every txid, client-side");
            assert_eq!(auth.height, u64::from(height), "block {height}: its height");
            assert_eq!(merkle_root(&txids), auth.header[36..68], "block {height}: hashMerkleRoot");
            assert_eq!(sha256d(&auth.header).to_vec(), compact.hash, "block {height}: its header");
            auths.push(auth);
        }
        assert_eq!(versions.into_iter().collect::<Vec<_>>(), [4, 5, 6], "transaction versions met");

        // case, start_height, end_height, heights streamed, code
        type Case = (&'static str, u64, u64, Vec<usize>, Code);
        #[rustfmt::skip]
        let ranges: [Case; 7] = [
            ("ascending across the seam", 0,        6,        (0..=6).collect(),       Code::Ok),
            ("descending",                6,        2,        (2..=6).rev().collect(), Code::Ok),
            ("descending to genesis",     1,        0,        vec![1, 0],              Code::Ok),
            ("both ends one block",       3,        3,        vec![3],                 Code::Ok),
            ("end past the top",          5,        9,        vec![5, 6],              Code::OutOfRange),
            ("start past the top",        7,        9,        vec![],                  Code::OutOfRange),
            ("start past u32",            u64::MAX, 2,        vec![],                  Code::OutOfRange),
        ];
        for (case, start_height, end_height, heights, code) in ranges {
            let request = v2::GetBlockRangeAuthRequest { start_height, end_height }.encode_to_vec();
            let (framed, answered) = call(Method::V2GetBlockRangeAuth, request).await;
            let streamed: Vec<_> = decode_frames::<v2::GetBlockRangeAuthResponse>(&framed)
                .into_iter()
                .map(|response| response.block_auth.expect("block_auth set"))
                .collect();
            let expected: Vec<_> = heights.iter().map(|&height| auths[height].clone()).collect();
            assert_eq!((streamed, answered), (expected, code), "{case}");
        }
        for (case, height) in [("past the top", 7), ("past u32", u64::MAX)] {
            let request = v2::GetBlockAuthRequest { height }.encode_to_vec();
            let (framed, answered) = call(Method::V2GetBlockAuth, request).await;
            assert_eq!((framed.len(), answered), (0, Code::OutOfRange), "GetBlockAuth {case}");
        }

        let mut chained = Vec::new();
        let mut previous = vec![0u8; 32];
        for height in 0..=6u32 {
            let record = compact_blocks.block(h(height)).expect("held");
            let filter = decode_frames::<v2::CompactBlock>(&record).remove(0).transparent_filter;
            let filter_hash = blake(b"ZcashLCFilterHsh", &[&filter]);
            previous = blake(b"ZcashLCFilterHdr", &[&filter_hash, &previous]);
            chained.push(v2::FilterHeader { height: u64::from(height), header: previous.clone() });
        }
        // case, start_height, end_height, heights streamed, code
        #[rustfmt::skip]
        let spans: [Case; 8] = [
            ("the whole chain",       0,        6,        (0..=6).collect(),       Code::Ok),
            ("descending",            4,        2,        vec![4, 3, 2],           Code::Ok),
            ("descending to genesis", 6,        0,        (0..=6).rev().collect(), Code::Ok),
            ("both ends one block",   6,        6,        vec![6],                 Code::Ok),
            ("end past the top",      3,        9,        (3..=6).collect(),       Code::OutOfRange),
            ("end past u32",          5,        u64::MAX, vec![5, 6],              Code::OutOfRange),
            ("start past the top",    7,        9,        vec![],                  Code::OutOfRange),
            ("start past u32",        u64::MAX, 2,        vec![],                  Code::OutOfRange),
        ];
        for (case, start_height, end_height, heights, code) in spans {
            let request = v2::GetFilterHeadersRequest { start_height, end_height }.encode_to_vec();
            let (framed, answered) = call(Method::V2GetFilterHeaders, request).await;
            let streamed: Vec<_> = decode_frames::<v2::GetFilterHeadersResponse>(&framed)
                .into_iter()
                .map(|response| response.filter_header.expect("filter_header set"))
                .collect();
            let expected: Vec<_> = heights.iter().map(|&height| chained[height].clone()).collect();
            assert_eq!((streamed, answered), (expected, code), "{case}");
        }
    }

    /// ZIP 221 + FlyClient's Algorithm 2 as a client checks one `HistoryProof` of the tree of
    /// blocks `first..tip` (node math = zcash_history's) → each leaf's work range in the tree
    ///
    /// - `nodes` = the leaves' siblings, by (level, last leaf index)
    /// - a leaf's node names its header + height and climbs its siblings to one of the peaks
    /// - the peaks left of that peak, then its left siblings from the highest down = the peaks of
    ///   the tree below the leaf: the root the leaf's own header commits to, the work before it
    /// - the peaks, leftmost first, give the root the tip header commits to
    /// - a header commits to a root alone before NU5, with its `auth_data_root` + the terminator
    ///   from it
    fn client_checks<V: zcash_history::Version>(
        proof: &v2::HistoryProof,
        (branch, first): (u32, u64),
        tip: u64,
    ) -> Result<Vec<(u128, u128)>, String> {
        let node = |bytes: &Vec<u8>| V::from_bytes(branch, bytes).map_err(|e| e.to_string());
        let work = |node: &V::NodeData| {
            let bytes = V::to_bytes(node);
            assert_eq!(bytes[128..144], [0; 16], "regtest work fits 128 bits");
            u128::from_le_bytes(bytes[112..128].try_into().expect("16 bytes"))
        };
        let committed = |root: &V::NodeData, auth_data_root: &[u8], terminator: &[u8]| {
            let root = V::hash(root).to_vec();
            match auth_data_root.is_empty() {
                true => root,
                false => blake(b"ZcashBlockCommit", &[&root, auth_data_root, terminator]),
            }
        };
        let count = tip - first;
        let path = |index: u64| {
            let complete = move |level: &u32| ((index >> (level + 1)) + 1) << (level + 1) <= count;
            let sibling = move |level: u32| (level, ((((index >> level) ^ 1) + 1) << level) - 1);
            (0..63u32).take_while(complete).map(sibling)
        };
        let sent: BTreeSet<(u32, u64)> =
            proof.leaves.iter().flat_map(|leaf| path(leaf.leaf_height - first)).collect();
        if sent.len() != proof.nodes.len() {
            return Err(format!("{} nodes for {} siblings", proof.nodes.len(), sent.len()));
        }
        let sent: BTreeMap<(u32, u64), &Vec<u8>> = sent.into_iter().zip(&proof.nodes).collect();
        let peaks = proof.peaks.iter().map(node).collect::<Result<Vec<_>, _>>()?;

        let mut ranges = Vec::new();
        for leaf in &proof.leaves {
            let mut climbed = node(&leaf.leaf_node)?;
            let named = (&leaf.leaf_node[..32], V::start_height(&climbed), V::end_height(&climbed));
            let expected = (&sha256d(&leaf.leaf_header)[..], leaf.leaf_height, leaf.leaf_height);
            if named != expected {
                return Err(format!("leaf {}: node names {named:?}", leaf.leaf_height));
            }
            let own_work = work(&climbed);
            let index = leaf.leaf_height - first;
            let mut left = Vec::new();
            for at in path(index) {
                let sibling = node(sent[&at])?;
                if (index >> at.0) & 1 == 0 {
                    climbed = V::combine(&climbed, &sibling);
                } else {
                    climbed = V::combine(&sibling, &climbed);
                    left.push(sibling);
                }
            }
            let reached = V::to_bytes(&climbed);
            let Some(peak) = proof.peaks.iter().position(|peak| *peak == reached) else {
                return Err(format!("leaf {}: its path ends at no peak", leaf.leaf_height));
            };
            let below = peaks[..peak].iter().chain(left.iter().rev());
            let before: u128 = below.clone().map(work).sum();
            ranges.push((before, before + own_work));
            let mut below = below;
            let Some(leftmost) = below.next() else { continue };
            let bagged = below.fold(None, |root: Option<V::NodeData>, next| {
                Some(V::combine(root.as_ref().unwrap_or(leftmost), next))
            });
            let root = bagged.as_ref().unwrap_or(leftmost);
            if committed(root, &leaf.auth_data_root, &[0; 32]) != leaf.leaf_header[68..100] {
                return Err(format!(
                    "leaf {}: its header commits to another root",
                    leaf.leaf_height
                ));
            }
        }

        let (leftmost, rest) = peaks.split_first().ok_or("no peak")?;
        let bagged = rest.iter().fold(None, |root: Option<V::NodeData>, next| {
            Some(V::combine(root.as_ref().unwrap_or(leftmost), next))
        });
        let root = bagged.as_ref().unwrap_or(leftmost);
        let terminator = &proof.block_commitments_terminator;
        match committed(root, &proof.auth_data_root, terminator) == proof.tip_header[68..100] {
            true => Ok(ranges),
            false => Err("the tip header commits to another root".to_owned()),
        }
    }

    /// Heartwood + Canopy at 2, NU5 at 6, NU6.3 at 10, tip 15 (11 ..= 15 in NFS layers), notes in
    /// every pool as each activates. `GetHistoryProof`, checked as a client checks it:
    /// - each tree by its upgrade's node format (V1, V2, V3), one leaf, several, every leaf
    /// - a tip opening an upgrade commits to the tree the one before it closed
    /// - `auth_data_root` (the tip's, each leaf's) + terminator from NU5 only
    /// - the leaves' siblings sent once each
    /// - a leaf's proof moved under another leaf's height fails the client's check
    /// - a work point answers the leaf whose work range holds it, after the leaves by height
    /// - no tree (Heartwood's first block), a tip past the top, leaves outside the tree, a work
    ///   point past the tree's work or not 32 bytes, too many leaves: each its code alone
    #[tokio::test]
    async fn a_history_proof_ties_each_leaf_to_the_root_its_tip_header_commits_to() {
        let upgrades = LocalNetwork::from_activation_heights(|upgrade| match upgrade {
            NetworkUpgrade::Nu7 => None,
            NetworkUpgrade::Nu6_3 => Some(h(10)),
            NetworkUpgrade::Nu5
            | NetworkUpgrade::Nu6
            | NetworkUpgrade::Nu6_1
            | NetworkUpgrade::Nu6_2 => Some(h(6)),
            NetworkUpgrade::Heartwood | NetworkUpgrade::Canopy => Some(h(2)),
            _ => Some(h(0)),
        });
        let mut chain = MockChain::regtest().network(MAINNET).upgrades(upgrades);
        for height in 1..=15u32 {
            chain.mine(|b| {
                b.tx(|t| {
                    let t = t.sapling_output(height);
                    let t = if height >= 6 { t.orchard_action(100 + height, height) } else { t };
                    if height >= 10 && height % 2 == 0 {
                        t.ironwood_action(200 + height, height)
                    } else {
                        t
                    }
                })
            });
        }
        let (root, top) = (chain.at(h(10)), chain.tip());
        let snapshots = seamed_snapshots(&chain, root, top, indexed_v2(&chain, root));
        let indexes = [
            IndexKind::UtxoSet,
            IndexKind::TreeState,
            IndexKind::CompactBlockV2,
            IndexKind::VerificationV2,
        ];
        let router = dispatch(routes_serving(MAINNET, &indexes, snapshots));
        let prove = async |tip_height: u64, leaf_heights: Vec<u64>, work_points: Vec<Vec<u8>>| {
            let message = v2::GetHistoryProofRequest { tip_height, leaf_heights, work_points };
            let message = message.encode_to_vec();
            let request = framed_request(Method::V2GetHistoryProof, message.into());
            let (chunks, status) = answer(router.clone().call(request).await.expect("ok")).await;
            assert_eq!(status.message(), "", "a code alone");
            let proofs = decode_frames::<v2::GetHistoryProofResponse>(&chunks.concat());
            (proofs.into_iter().next().and_then(|proof| proof.history_proof), status.code())
        };
        let branch =
            |height: u32| u32::from(BranchId::for_height(&chain.schedule().upgrades, h(height)));
        // the tree's (branch id, first height), by the block below the tip
        let check = |tip: u64, proof: &v2::HistoryProof| match tip - 1 {
            2..=5 => client_checks::<zcash_history::V1>(proof, (branch(2), 2), tip),
            6..=9 => client_checks::<zcash_history::V2>(proof, (branch(6), 6), tip),
            _ => client_checks::<zcash_history::V3>(proof, (branch(10), 10), tip),
        };

        // case, tip, leaves, peaks, siblings sent, auth_data_root set
        type Case = (&'static str, u64, Vec<u64>, usize, usize, bool);
        #[rustfmt::skip]
        let proven: [Case; 7] = [
            ("V1, one leaf",                   3,  vec![2],                  1, 0, false),
            ("V1, three leaves",               5,  vec![2, 3, 4],            2, 2, false),
            ("NU5's first block: V1's tree",   6,  vec![5, 2],               1, 4, true),
            ("V2",                             9,  vec![6, 8],               2, 1, true),
            ("NU6.3's first block: V2's tree", 10, vec![6, 7, 8, 9],         1, 6, true),
            ("V3, across the seam",            15, vec![10, 11, 12, 13, 14], 2, 6, true),
            ("V3, no leaf: the peaks alone",   14, vec![],                   1, 0, true),
        ];
        for (case, tip, leaves, peaks, siblings, auth) in proven {
            let (proof, code) = prove(tip, leaves.clone(), vec![]).await;
            let proof = proof.unwrap_or_else(|| panic!("{case}: {code:?}"));
            let tip_header = chain.header_bytes(chain.at(h(tip as u32)).hash);
            let shape = (
                proof.leaves.iter().map(|leaf| leaf.leaf_height).collect::<Vec<_>>(),
                proof.peaks.len(),
                proof.nodes.len(),
                proof.leaves.iter().map(|leaf| leaf.auth_data_root.len()).collect::<Vec<_>>(),
                proof.auth_data_root.len(),
                proof.block_commitments_terminator.clone(),
            );
            let terminator = if auth { vec![0; 32] } else { vec![] };
            let leaf_roots = leaves.iter().map(|&leaf| if leaf >= 6 { 32 } else { 0 }).collect();
            let expected =
                (leaves, peaks, siblings, leaf_roots, if auth { 32 } else { 0 }, terminator);
            assert_eq!(
                shape, expected,
                "{case}: (leaves, peaks, siblings, leaf auth roots, auth root, terminator)"
            );
            assert_eq!(
                (code, &proof.tip_header),
                (Code::Ok, &tip_header),
                "{case}: the tip's header"
            );
            assert!(
                check(tip, &proof).is_ok(),
                "{case}: a client's check: {:?}",
                check(tip, &proof)
            );

            if let [first, second, ..] = &proof.leaves[..] {
                let mut swapped = proof.clone();
                swapped.leaves[0].leaf_height = second.leaf_height;
                swapped.leaves[1].leaf_height = first.leaf_height;
                assert!(check(tip, &swapped).is_err(), "{case}: leaves under each other's height");
            }
        }

        // work points over the tree of blocks 10 ..= 14: every leaf by height gives the ranges
        let point = |work: u128| [work.to_le_bytes(), [0; 16]].concat();
        let (every, _) = prove(15, vec![10, 11, 12, 13, 14], vec![]).await;
        let ranges = check(15, &every.expect("proven")).expect("checks");
        let total = ranges[4].1;
        assert_eq!(ranges[0].0, 0, "the first leaf's range opens the tree's work");
        // case, leaves, work points, leaves answered
        #[rustfmt::skip]
        let sampled = [
            ("the tree's first work",      vec![],   vec![0],                           vec![10]),
            ("the tree's last work",       vec![],   vec![total - 1],                   vec![14]),
            ("a range's first + last",     vec![],   vec![ranges[2].0, ranges[2].1 - 1], vec![12, 12]),
            ("the next range's first",     vec![],   vec![ranges[2].1],                 vec![13]),
            ("after the leaves by height", vec![14], vec![ranges[1].0, 0],              vec![14, 11, 10]),
        ];
        for (case, leaves, points, answered) in sampled {
            let (proof, code) =
                prove(15, leaves, points.iter().copied().map(point).collect()).await;
            let proof = proof.unwrap_or_else(|| panic!("{case}: {code:?}"));
            let heights: Vec<_> = proof.leaves.iter().map(|leaf| leaf.leaf_height).collect();
            assert_eq!(heights, answered, "{case}: the leaves answered");
            let checked = check(15, &proof).unwrap_or_else(|e| panic!("{case}: {e}"));
            let by_work = &checked[checked.len() - points.len()..];
            for (point, (from, to)) in points.iter().zip(by_work) {
                assert!((from..to).contains(&point), "{case}: {point} in {from}..{to}");
            }
        }

        // case, tip, leaves, work points, code
        #[rustfmt::skip]
        let refusals = [
            ("Heartwood's first block: no tree", 2,  vec![],          vec![],             Code::InvalidArgument),
            ("genesis",                          0,  vec![],          vec![],             Code::InvalidArgument),
            ("tip past the top",                 16, vec![10],        vec![],             Code::OutOfRange),
            ("a leaf below the tree",            9,  vec![5],         vec![],             Code::InvalidArgument),
            ("the tip as its own leaf",          9,  vec![9],         vec![],             Code::InvalidArgument),
            ("a leaf above the tip",             9,  vec![6, 12],     vec![],             Code::InvalidArgument),
            ("a leaf past the top",              9,  vec![6, 16],     vec![],             Code::OutOfRange),
            ("a leaf past u32",                  9,  vec![u64::MAX],  vec![],             Code::OutOfRange),
            ("a tip past u32",                   u64::MAX, vec![],    vec![],             Code::OutOfRange),
            ("1 025 leaves",                     15, vec![10; 1_025], vec![],             Code::ResourceExhausted),
            ("1 025 leaves + work points",       15, vec![10; 1_024], vec![point(0)],     Code::ResourceExhausted),
            ("the tree's total work",            15, vec![],          vec![point(total)], Code::InvalidArgument),
            ("a 31-byte work point",             15, vec![],          vec![vec![0; 31]],  Code::InvalidArgument),
        ];
        for (case, tip, leaves, points, code) in refusals {
            let (proof, answered) = prove(tip, leaves, points).await;
            assert_eq!((proof, answered), (None, code), "{case}");
        }
    }
}
