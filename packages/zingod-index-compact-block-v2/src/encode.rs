//! Domain → light client protocol v2 `CompactBlock`: [`encode_compact_block_v2`] (stored record)
//!
//! - encoded once at index time, served verbatim (no projection: shielded txs only, every pool)
//! - lives here, not on the domain types (`zingod-primitives` !→ `zingod-proto`)

use bytes::Bytes;
use prost::Message;
use zcash_protocol::value::Zatoshis;
use zcash_protocol::BlockHash;
use zingod_primitives::types::{
    Block, BlockFees, BlockTreeNodes, Fee, OrchardAction, PerPool, SaplingOutput, SaplingSpend,
    Transaction, TreeNode,
};
use zingod_proto::frame::{frame_into, FRAME_HEADER};
use zingod_proto::proto::lightclient_v2 as v2;

use crate::filter::transparent_filter;

/// `block` → gRPC-framed v2 `CompactBlock`
///
/// - `vtx`: shielded txs only, `index` = position in block, `fee` off `fees`
/// - `nodes` (tree-state's): `chain_metadata` sizes, `tree_nodes`, `frontiers` where due
/// - `fees`, `nodes` = `block`'s own (asserted)
/// - `transparent_filter` = [`transparent_filter`] (built here: the v2 fold pays for it)
pub fn encode_compact_block_v2(block: &Block, fees: &BlockFees, nodes: &BlockTreeNodes) -> Bytes {
    let header = &block.header();
    let height = header.height;
    assert!(fees.belongs_to(block), "{height} encoded with another block's fees");
    assert!(nodes.belongs_to(block), "{height} encoded with another block's tree nodes");
    let bytes = |nodes: &[TreeNode]| nodes.iter().map(|node| node.0.to_vec()).collect();
    let frontier = |nodes: &[TreeNode]| Some(v2::TreeFrontier { nodes: bytes(nodes) });
    let txs = block.transactions().iter().zip(&fees.fees).zip(0..);
    let shielded = txs.filter(|((tx, _), _)| is_shielded(tx));
    let PerPool { sapling, orchard, ironwood } = &nodes.completed;
    let completed = !(sapling.is_empty() && orchard.is_empty() && ironwood.is_empty());
    let sizes = nodes.sizes.map(|size| u64::from(u32::from(size)));
    let compact = v2::CompactBlock {
        height: height.into(),
        hash: header.hash.0.to_vec(),
        prev_hash: header.prev_hash.0.to_vec(),
        time: header.time,
        vtx: shielded.map(|((tx, fee), index)| compact_tx(index, tx, paid(fee))).collect(),
        chain_metadata: Some(v2::ChainMetadata {
            sapling_commitment_tree_size: sizes.sapling,
            orchard_commitment_tree_size: sizes.orchard,
            ironwood_commitment_tree_size: sizes.ironwood,
        }),
        // absent = none completed (2 bytes off most blocks)
        tree_nodes: completed.then(|| v2::TreeNodes {
            sapling: bytes(sapling),
            orchard: bytes(orchard),
            ironwood: bytes(ironwood),
        }),
        frontiers: nodes.frontier.as_ref().map(|due| v2::TreeFrontiers {
            sapling: frontier(&due.sapling),
            orchard: frontier(&due.orchard),
            ironwood: frontier(&due.ironwood),
        }),
        transparent_filter: transparent_filter(block),
    };

    let mut framed = Vec::with_capacity(FRAME_HEADER + compact.encoded_len());
    frame_into(&mut framed, |out| compact.encode_raw(out));
    Bytes::from(framed)
}

/// One framed record's `hash` (`None` = absent, not 32 bytes, or unwalkable)
///
/// - walks `height` (1) then `hash` (2) only: O(1), never the transactions
pub(crate) fn record_hash(record: &[u8]) -> Option<BlockHash> {
    use prost::encoding::{decode_key, decode_varint, WireType};
    let mut message = record.get(FRAME_HEADER..)?;
    while !message.is_empty() {
        match decode_key(&mut message).ok()? {
            (1, WireType::Varint) => {
                decode_varint(&mut message).ok()?;
            }
            (2, WireType::LengthDelimited) => {
                let len = usize::try_from(decode_varint(&mut message).ok()?).ok()?;
                return message.get(..len)?.try_into().ok().map(BlockHash);
            }
            _ => return None,
        }
    }
    None
}

/// Any Sapling spend / output, Orchard or Ironwood action
fn is_shielded(tx: &Transaction) -> bool {
    let sapling = !tx.sapling.spends.is_empty() || !tx.sapling.outputs.is_empty();
    sapling || !tx.orchard.actions.is_empty() || !tx.ironwood.actions.is_empty()
}

/// `tx` → v2 `CompactTx` (no transparent fields)
///
/// - `fee` = `None` (coinbase) or >= 2^32 → 0 (`uint32`, no presence bit: "not provided")
fn compact_tx(index: u64, tx: &Transaction, fee: Option<Zatoshis>) -> v2::CompactTx {
    let action = |action: &OrchardAction| v2::CompactOrchardAction {
        nullifier: action.nullifier.0.to_vec(),
        cmx: action.cmx.0.to_vec(),
        ephemeral_key: action.ephemeral_key.0.to_vec(),
        ciphertext: action.enc_ciphertext.0.to_vec(),
    };
    let spend = |spend: &SaplingSpend| v2::CompactSaplingSpend { nf: spend.nullifier.0.to_vec() };
    let output = |output: &SaplingOutput| v2::CompactSaplingOutput {
        cmu: output.cmu.0.to_vec(),
        ephemeral_key: output.ephemeral_key.0.to_vec(),
        ciphertext: output.enc_ciphertext.0.to_vec(),
    };
    v2::CompactTx {
        index,
        txid: tx.txid.as_ref().to_vec(),
        fee: fee.and_then(|fee| u32::try_from(fee.into_u64()).ok()).unwrap_or(0),
        spends: tx.sapling.spends.iter().map(spend).collect(),
        outputs: tx.sapling.outputs.iter().map(output).collect(),
        actions: tx.orchard.actions.iter().map(action).collect(),
        ironwood_actions: tx.ironwood.actions.iter().map(action).collect(),
    }
}

fn paid(fee: &Fee) -> Option<Zatoshis> {
    match fee {
        Fee::Coinbase => None,
        Fee::Paid(fee) => Some(*fee),
    }
}

#[cfg(test)]
mod tests {
    use zingod_primitives::types::TreeSize;
    use zingod_proto::frame::framed_len;
    use zingod_source::testing::{commitment, nullifier, p2pkh, MockChain};

    use super::*;

    /// Coinbase (transparent only), a transparent-only tx, a shielded tx (every pool, fee 5 000):
    /// one frame decoding to the shielded tx alone at its block index 2, its nodes + frontier
    ///
    /// - golden tail: `chain_metadata` = 6, `tree_nodes` = 7, `frontiers` = 8, `transparent_filter`
    ///   = 9 (ZIP numbering), an empty frontier still present
    /// - golden head: `height` = 1, `hash` = 2; `record_hash` walks to it, cut short = `None`
    #[test]
    fn a_record_carries_only_shielded_txs_its_tree_nodes_and_frontier() {
        let alice = p2pkh([0xaa; 20]);
        let mut chain = MockChain::regtest();
        let one = chain.mine(|b| b.coinbase(|c| c.pay(&alice, 20_000).pay(&alice, 30_000)));
        let (paid, kept) = (chain.output(one, 0, 0), chain.output(one, 0, 1));
        let two = chain.mine(|b| {
            b.tx(|t| t.spend(paid).pay(&alice, 19_000).fee(1_000)).tx(|t| {
                t.spend(kept)
                    .pay(&alice, 25_000)
                    .fee(5_000)
                    .sapling_spend(0x33)
                    .sapling_output(0x44)
                    .orchard_action(0x77, 0x78)
                    .ironwood_action(0x88, 0x89)
            })
        });
        let (block, fees) = (chain.block(two.hash), chain.fees(two.hash));
        let node = |byte: u8| TreeNode([byte; 32]);
        let sizes = PerPool { sapling: 10, orchard: 20, ironwood: 30 }.map(TreeSize::from);
        let nodes = BlockTreeNodes {
            height: block.header().height,
            hash: two.hash,
            sizes,
            completed: PerPool {
                sapling: vec![node(0x11)],
                orchard: vec![],
                ironwood: vec![node(0x22)],
            },
            frontier: Some(PerPool {
                sapling: vec![node(0x33)],
                orchard: vec![],
                ironwood: vec![],
            }),
            roots: None,
        };

        let framed = encode_compact_block_v2(block, &fees, &nodes);

        assert_eq!(framed_len(&framed), Some(framed.len()), "gRPC length prefix");
        let decoded = v2::CompactBlock::decode(&framed[FRAME_HEADER..]).expect("decodes as proto");
        let shielded = &block.transactions()[2];
        let output = &shielded.sapling.outputs[0];
        let (orchard, ironwood) = (&shielded.orchard.actions[0], &shielded.ironwood.actions[0]);
        let action = |tag: u32, cmx: u32, built: &OrchardAction| v2::CompactOrchardAction {
            nullifier: nullifier(tag).0.to_vec(),
            cmx: commitment(cmx).0.to_vec(),
            ephemeral_key: built.ephemeral_key.0.to_vec(),
            ciphertext: built.enc_ciphertext.0.to_vec(),
        };
        let bytes = |nodes: &[u8]| nodes.iter().map(|&byte| vec![byte; 32]).collect::<Vec<_>>();
        let frontier = |nodes: &[u8]| Some(v2::TreeFrontier { nodes: bytes(nodes) });
        let expected = v2::CompactBlock {
            height: 2,
            hash: two.hash.0.to_vec(),
            prev_hash: one.hash.0.to_vec(),
            time: block.header().time,
            vtx: vec![v2::CompactTx {
                index: 2,
                txid: shielded.txid.as_ref().to_vec(),
                fee: 5_000,
                spends: vec![v2::CompactSaplingSpend { nf: nullifier(0x33).0.to_vec() }],
                outputs: vec![v2::CompactSaplingOutput {
                    cmu: commitment(0x44).0.to_vec(),
                    ephemeral_key: output.ephemeral_key.0.to_vec(),
                    ciphertext: output.enc_ciphertext.0.to_vec(),
                }],
                actions: vec![action(0x77, 0x78, orchard)],
                ironwood_actions: vec![action(0x88, 0x89, ironwood)],
            }],
            chain_metadata: Some(v2::ChainMetadata {
                sapling_commitment_tree_size: 10,
                orchard_commitment_tree_size: 20,
                ironwood_commitment_tree_size: 30,
            }),
            tree_nodes: Some(v2::TreeNodes {
                sapling: bytes(&[0x11]),
                orchard: vec![],
                ironwood: bytes(&[0x22]),
            }),
            frontiers: Some(v2::TreeFrontiers {
                sapling: frontier(&[0x33]),
                orchard: frontier(&[]),
                ironwood: frontier(&[]),
            }),
            transparent_filter: transparent_filter(block),
        };
        assert_eq!(decoded, expected, "decoded record vs the block + fees + nodes");
        let filter = &decoded.transparent_filter;
        let head = [&[0x08, 2, 0x12, 0x20][..], &two.hash.0].concat();
        assert_eq!(framed[FRAME_HEADER..][..head.len()], head[..], "golden head: height, hash");
        let hashes = [record_hash(&framed), record_hash(&framed[..FRAME_HEADER + 20])];
        assert_eq!(hashes, [Some(two.hash), None], "record_hash: whole, cut inside the hash");

        #[rustfmt::skip]
        let tail: Vec<u8> = [
            &[0x32, 0x06, 0x08, 10, 0x10, 20, 0x18, 30][..],     // 6: chain_metadata
            &[0x3a, 0x44, 0x0a, 0x20], &[0x11; 32],                // 7: tree_nodes.sapling
            &[0x1a, 0x20], &[0x22; 32],                            //    tree_nodes.ironwood
            &[0x42, 0x28, 0x0a, 0x22, 0x0a, 0x20], &[0x33; 32],    // 8: frontiers.sapling
            &[0x12, 0x00, 0x1a, 0x00],                             //    orchard, ironwood (empty)
            &[0x4a, u8::try_from(filter.len()).expect("< 128")],   // 9: transparent_filter
            &filter[..],
        ]
        .concat();
        let got = &framed[framed.len() - tail.len()..];
        assert!(framed.ends_with(&tail), "golden tail, got {got:02x?}");
    }

    /// Nothing completed, no frontier due: no `tree_nodes`, no `frontiers` on the wire
    #[test]
    fn a_block_completing_no_node_carries_neither_message() {
        let mut chain = MockChain::regtest();
        let one = chain.mine(|b| b.tx(|t| t.sapling_output(1)));
        let (block, fees) = (chain.block(one.hash), chain.fees(one.hash));
        let nodes = BlockTreeNodes {
            height: block.header().height,
            hash: one.hash,
            sizes: PerPool { sapling: 1, orchard: 0, ironwood: 0 }.map(TreeSize::from),
            completed: PerPool::default(),
            frontier: None,
            roots: None,
        };
        let framed = encode_compact_block_v2(block, &fees, &nodes);
        let decoded = v2::CompactBlock::decode(&framed[FRAME_HEADER..]).expect("decodes");
        let absent = (decoded.tree_nodes, decoded.frontiers, decoded.vtx.len());
        assert_eq!(absent, (None, None, 1), "(tree_nodes, frontiers, shielded txs)");
    }
}
