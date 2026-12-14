//! Deprecated `GetBlockRangeNullifiers`: a `GetBlockRange` walk cut to each block's nullifiers

// =================================================================================================
// !!! TODO: REMOVE THIS MODULE (deprecated `GetBlockRangeNullifiers`)
// !!! - Served as lightwalletd serves it (wallets still call it)
// !!! - not part of Zingod's supported surface
// !!! - Delete with its `Method` variant + arms and its proto rpc once wallets request
// !!!   `GetBlockRange` with `poolTypes`
// =================================================================================================

use bytes::Bytes;
use http::Response;
use prost::Message as _;
use tonic::{body::Body, Status};
use zingod_proto::frame::frame_into;
use zingod_proto::proto::compact_formats;
use zingod_proto::proto::service;

use super::args;
use super::blocks::CompactBlocks;
use crate::wire;

/// `GetBlockRangeNullifiers`
///
/// - proto: MUST ignore a `TRANSPARENT` / `PQ_TRANSPARENT` member (dropped before projection →
///   those alone = empty = shielded default, not "no pools")
pub(crate) fn get_block_range_nullifiers<V: zingod_persistence::PinnedView>(
    compact_blocks: CompactBlocks<'_, V>,
    mut range: service::BlockRange,
) -> Result<Response<Body>, Status> {
    let ignored = [service::PoolType::Transparent, service::PoolType::PqTransparent].map(i32::from);
    range.pool_types.retain(|pool| !ignored.contains(pool));

    let pools = args::pools(&range.pool_types)?;
    let blocks = compact_blocks.open_range(&range, pools)?;
    Ok(blocks.into_response(nullifiers_only_chunk))
}

/// Framed records → framed nullifier-only records, one frame per block
///
/// - `chunk` = a `RangeCursor` chunk: our own stored records, past their checksum
fn nullifiers_only_chunk(chunk: Bytes) -> Bytes {
    let mut out = Vec::with_capacity(chunk.len());
    let messages = wire::messages(&chunk).expect("stored range chunk = whole frames");
    for message in messages {
        let block = compact_formats::CompactBlock::decode(message)
            .expect("stored compact block record decodes (encode_compact_block)");
        let block = nullifiers_only(block);
        frame_into(&mut out, |out| block.encode_raw(out));
    }

    Bytes::from(out)
}

/// Spends whole (a spend = its nullifier record), actions cut to `nullifier`, rest emptied
fn nullifiers_only(mut block: compact_formats::CompactBlock) -> compact_formats::CompactBlock {
    let cut = |actions: Vec<compact_formats::CompactOrchardAction>| {
        actions
            .into_iter()
            .map(|action| compact_formats::CompactOrchardAction {
                nullifier: action.nullifier,
                ..Default::default()
            })
            .collect()
    };

    for tx in &mut block.vtx {
        tx.outputs.clear();
        tx.vin.clear();
        tx.vout.clear();
        tx.pq_vin.clear();
        tx.pq_vout.clear();
        tx.actions = cut(std::mem::take(&mut tx.actions));
        tx.ironwood_actions = cut(std::mem::take(&mut tx.ironwood_actions));
    }
    // proto: commitment tree sizes not included
    block.chain_metadata = Some(compact_formats::ChainMetadata::default());

    block
}

#[cfg(test)]
mod tests {
    use zingod_chainview::TrustedValidatorSet;
    use zingod_source::testing::MockChain;
    use zingod_sync::IndexKind;

    use crate::service::Method;
    use crate::testing::{
        answer, decode_frames, dispatch, fixed_snapshots, framed_request, indexed, routes_serving,
        MAINNET,
    };

    /// TODO: REMOVE with the deprecated alias. Blocks 1..=4, each one tx spending sapling
    /// nullifier `0x30 + h`, orchard `0x70 + h`, ironwood `0x80 + h` and `0x90 + h`:
    /// `[TRANSPARENT, PQ_TRANSPARENT]` ignored (shielded default), each block = its nullifiers,
    /// all else gone
    #[tokio::test]
    async fn get_block_range_nullifiers_answers_only_each_blocks_nullifiers() {
        use prost::Message as _;
        use tower::Service as _;
        use zingod_proto::proto::compact_formats;
        use zingod_proto::proto::service;
        use zingod_source::testing::{nullifier, p2pkh};

        let alice = p2pkh([0xaa; 20]);
        let mut chain = MockChain::regtest().network(MAINNET);
        for at in 1..=4u32 {
            chain.mine(|b| {
                b.coinbase(|c| c.pay(&alice, 17_345)).tx(|t| {
                    t.spend_in_block(0, 0)
                        .pay(&alice, 12_345)
                        .fee(5_000)
                        .sapling_spend(0x30 + at)
                        .sapling_output(at)
                        .orchard_action(0x70 + at, at)
                        .ironwood_action(0x80 + at, 2 * at)
                        .ironwood_action(0x90 + at, 2 * at + 1)
                })
            });
        }
        let tip = chain.tip();
        let views = vec![indexed(IndexKind::CompactBlock, &chain, tip)];
        let snapshots = fixed_snapshots(&chain, tip, views, TrustedValidatorSet::default(), &[]);
        let mut router = dispatch(routes_serving(MAINNET, &[IndexKind::CompactBlock], snapshots));

        let range = service::BlockRange {
            start: Some(service::BlockId { height: 1, hash: Vec::new() }),
            end: Some(service::BlockId { height: 4, hash: Vec::new() }),
            pool_types: [service::PoolType::Transparent, service::PoolType::PqTransparent]
                .map(i32::from)
                .to_vec(),
        };
        let request = framed_request(Method::GetBlockRangeNullifiers, range.encode_to_vec().into());
        let (chunks, status) = answer(router.call(request).await.expect("infallible")).await;
        assert_eq!(status.code(), tonic::Code::Ok, "{status:?}");

        // per tx: (sapling spends, sapling outputs, transparent in + out, orchard, ironwood)
        let projected: Vec<_> = decode_frames::<compact_formats::CompactBlock>(&chunks.concat())
            .into_iter()
            .map(|block| {
                let txs: Vec<_> = block
                    .vtx
                    .into_iter()
                    .map(|tx| {
                        let spends: Vec<_> = tx.spends.into_iter().map(|spend| spend.nf).collect();
                        let transparent = tx.vin.len() + tx.vout.len();
                        (spends, tx.outputs.len(), transparent, tx.actions, tx.ironwood_actions)
                    })
                    .collect();
                (block.height, block.chain_metadata, txs)
            })
            .collect();
        let action = |tag: u32| compact_formats::CompactOrchardAction {
            nullifier: nullifier(tag).0.to_vec(),
            ..Default::default()
        };
        let expected: Vec<_> = (1..=4u32)
            .map(|at| {
                let spends = vec![nullifier(0x30 + at).0.to_vec()];
                let ironwood = vec![action(0x80 + at), action(0x90 + at)];
                let tx = (spends, 0, 0, vec![action(0x70 + at)], ironwood);
                (u64::from(at), Some(compact_formats::ChainMetadata::default()), vec![tx])
            })
            .collect();
        let heights =
            |blocks: &[(u64, _, _)]| blocks.iter().map(|block| block.0).collect::<Vec<_>>();
        assert_eq!(heights(&projected), heights(&expected), "blocks streamed");
        for (got, want) in projected.iter().zip(&expected) {
            assert_eq!(got, want, "block {}: (height, metadata, per tx shape)", want.0);
        }
    }
}
