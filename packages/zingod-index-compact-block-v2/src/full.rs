//! Full light client protocol v2 data (`GetBlock`, `StreamTip`): [`encode_block`],
//! [`encode_transaction`]
//!
//! - built per request from the block's consensus bytes (nothing full is stored)
//! - `chain_metadata`, `tree_nodes`, `frontiers`, shielded fees: off the stored record

use prost::Message as _;
use zingod_primitives::types::{
    Block, FullCiphertexts, NoteCiphertexts, OrchardAction, SaplingOutput, Transaction,
};
use zingod_proto::frame::FRAME_HEADER;
use zingod_proto::proto::lightclient_v2 as v2;

/// `block` (+ each tx's `ciphertexts`, block order) over its stored `record` → v2 `Block`
///
/// - `None` = `record` undecodable or another block's (hash differs)
/// - `fee` = the record's for a shielded tx, else 0 (not provided: spent values not at hand)
pub fn encode_block(
    record: &[u8],
    block: &Block,
    ciphertexts: &[FullCiphertexts],
) -> Option<v2::Block> {
    let compact = v2::CompactBlock::decode(record.get(FRAME_HEADER..)?).ok()?;
    let header = block.header();
    if compact.hash != header.hash.0 || ciphertexts.len() != block.transactions().len() {
        return None;
    }
    let fees: std::collections::HashMap<u64, u32> =
        compact.vtx.iter().map(|tx| (tx.index, tx.fee)).collect();
    let txs = block.transactions().iter().zip(ciphertexts).zip(0u64..);
    let vtx = txs.map(|((tx, full), index)| {
        encode_transaction(index, tx, full, fees.get(&index).copied().unwrap_or(0))
    });
    Some(v2::Block {
        height: compact.height,
        hash: compact.hash,
        prev_hash: compact.prev_hash,
        time: compact.time,
        vtx: vtx.collect(),
        chain_metadata: compact.chain_metadata,
        tree_nodes: compact.tree_nodes,
        frontiers: compact.frontiers,
    })
}

/// `tx` (+ its `ciphertexts`) → v2 `Transaction`, `index` = position in its block (mempool: 0)
///
/// - `vin` = every input's prevout, a coinbase's one null prevout included (draft ZIP
///   "Verification (opt-in)": `prevouts_digest` covers it)
/// - panics: `ciphertexts` another transaction's (per-pool counts differ)
pub fn encode_transaction(
    index: u64,
    tx: &Transaction,
    ciphertexts: &FullCiphertexts,
    fee: u32,
) -> v2::Transaction {
    let counts =
        |full: &FullCiphertexts| (full.sapling.len(), full.orchard.len(), full.ironwood.len());
    let held = (tx.sapling.outputs.len(), tx.orchard.actions.len(), tx.ironwood.actions.len());
    assert_eq!(counts(ciphertexts), held, "{}: another transaction's ciphertexts", tx.txid);
    let output = |(output, full): (&SaplingOutput, &NoteCiphertexts)| v2::SaplingOutput {
        cmu: output.cmu.0.to_vec(),
        ephemeral_key: output.ephemeral_key.0.to_vec(),
        enc_ciphertext: full.enc_ciphertext.clone(),
        cv: full.cv.to_vec(),
        out_ciphertext: full.out_ciphertext.clone(),
    };
    let action = |(action, full): (&OrchardAction, &NoteCiphertexts)| v2::OrchardAction {
        nullifier: action.nullifier.0.to_vec(),
        cmx: action.cmx.0.to_vec(),
        ephemeral_key: action.ephemeral_key.0.to_vec(),
        enc_ciphertext: full.enc_ciphertext.clone(),
        cv_net: full.cv.to_vec(),
        out_ciphertext: full.out_ciphertext.clone(),
    };
    let transparent = &tx.transparent;
    // null outpoint: zero txid, index 2^32 − 1
    let null = transparent
        .coinbase
        .then(|| v2::TxIn { prevout_txid: vec![0; 32], prevout_index: u32::MAX });
    let spent = transparent.inputs.iter().map(|prevout| v2::TxIn {
        prevout_txid: prevout.hash().to_vec(),
        prevout_index: prevout.n(),
    });
    let vin = null.into_iter().chain(spent);
    let vout = transparent.outputs.iter().map(|out| v2::TxOut {
        value: out.value.into_u64(),
        script_pub_key: out.script.0 .0.clone(),
    });
    let spends =
        tx.sapling.spends.iter().map(|spend| v2::SaplingSpend { nf: spend.nullifier.0.to_vec() });
    v2::Transaction {
        index,
        txid: tx.txid.as_ref().to_vec(),
        fee,
        spends: spends.collect(),
        outputs: tx.sapling.outputs.iter().zip(&ciphertexts.sapling).map(output).collect(),
        actions: tx.orchard.actions.iter().zip(&ciphertexts.orchard).map(action).collect(),
        ironwood_actions: tx
            .ironwood
            .actions
            .iter()
            .zip(&ciphertexts.ironwood)
            .map(action)
            .collect(),
        vin: vin.collect(),
        vout: vout.collect(),
    }
}

#[cfg(test)]
mod tests {
    use zingod_primitives::types::{BlockTreeNodes, PerPool, TreeNode, TreeSize};
    use zingod_source::decode_full_block;
    use zingod_source::testing::{p2pkh, MockChain};

    use super::*;
    use crate::encode_compact_block_v2;

    /// Coinbase, a transparent-only tx, a tx in every pool: each `Transaction` = its block slot,
    /// the full output fields as the consensus bytes lay them out, the record's tree data + fees
    ///
    /// - Sapling output = `cv ‖ cmu ‖ epk ‖ enc_ciphertext ‖ out_ciphertext` in the tx's bytes;
    ///   Orchard / Ironwood action = `cv_net ‖ nf`, then `cmx ‖ epk ‖ enc ‖ out`
    /// - transparent-only fee = 0 (not in the record), coinbase `vin` = its one null prevout
    /// - another block's record or one tx short = `None`
    #[test]
    fn a_full_block_is_its_consensus_bytes_fields_over_its_record() {
        let alice = p2pkh([0xaa; 20]);
        let mut chain = MockChain::regtest();
        let one = chain.mine(|b| b.coinbase(|c| c.pay(&alice, 20_000).pay(&alice, 30_000)));
        let (paid, kept) = (chain.output(one, 0, 0), chain.output(one, 0, 1));
        let two = chain.mine(|b| {
            b.tx(|t| t.spend(paid.clone()).pay(&alice, 19_000).fee(1_000)).tx(|t| {
                t.spend(kept.clone())
                    .pay(&alice, 25_000)
                    .fee(5_000)
                    .sapling_spend(0x33)
                    .sapling_output(0x44)
                    .orchard_action(0x77, 0x78)
                    .ironwood_action(0x88, 0x89)
            })
        });
        let (decoded, full) = decode_full_block(chain.block_bytes(two.hash)).expect("decodes");
        let node = |byte: u8| TreeNode([byte; 32]);
        let nodes = BlockTreeNodes {
            height: decoded.header().height,
            hash: two.hash,
            sizes: PerPool { sapling: 7, orchard: 8, ironwood: 9 }.map(TreeSize::from),
            completed: PerPool { sapling: vec![node(0x11)], orchard: vec![], ironwood: vec![] },
            frontier: Some(PerPool::default()),
            roots: None,
        };
        let record = encode_compact_block_v2(&decoded, &chain.fees(two.hash), &nodes);

        let block = encode_block(&record, &decoded, &full).expect("its own record");

        let compact = v2::CompactBlock::decode(&record[FRAME_HEADER..]).expect("decodes");
        let head = (block.height, &block.hash, &block.prev_hash, block.time);
        assert_eq!(head, (2, &compact.hash, &one.hash.0.to_vec(), compact.time), "header");
        let tree = (&block.chain_metadata, &block.tree_nodes, &block.frontiers);
        assert_eq!(
            tree,
            (&compact.chain_metadata, &compact.tree_nodes, &compact.frontiers),
            "tree"
        );
        let shape: Vec<_> = block
            .vtx
            .iter()
            .map(|tx| {
                (tx.index, tx.fee, tx.vin.len(), tx.vout.len(), tx.outputs.len(), tx.actions.len())
            })
            .collect();
        #[rustfmt::skip]
        let expected = vec![
            (0, 0,     1, 0, 0, 0), // coinbase (mined to no one: an empty block's)
            (1, 0,     1, 1, 0, 0), // transparent only: fee not in the record
            (2, 5_000, 1, 1, 1, 1), // every pool: the record's fee
        ];
        assert_eq!(shape, expected, "(index, fee, vin, vout, sapling outputs, orchard actions)");

        let txs = decoded.transactions();
        let raw = chain.tx_bytes(txs[2].txid).expect("mined tx bytes");
        let holds =
            |parts: &[&[u8]]| raw.windows(parts.concat().len()).any(|w| w == parts.concat());
        let (shielded, tx) = (&block.vtx[2], &txs[2]);
        let output = &shielded.outputs[0];
        let (orchard, ironwood) = (&shielded.actions[0], &shielded.ironwood_actions[0]);
        // run, its fields back to back
        #[rustfmt::skip]
        let runs: [(&str, &[&[u8]]); 5] = [
            ("sapling output", &[&output.cv, &output.cmu, &output.ephemeral_key, &output.enc_ciphertext, &output.out_ciphertext]),
            ("orchard cv_net ‖ nf", &[&orchard.cv_net, &orchard.nullifier]),
            ("orchard cmx ‖ epk ‖ enc ‖ out", &[&orchard.cmx, &orchard.ephemeral_key, &orchard.enc_ciphertext, &orchard.out_ciphertext]),
            ("ironwood cv_net ‖ nf", &[&ironwood.cv_net, &ironwood.nullifier]),
            ("ironwood cmx ‖ epk ‖ enc ‖ out", &[&ironwood.cmx, &ironwood.ephemeral_key, &ironwood.enc_ciphertext, &ironwood.out_ciphertext]),
        ];
        let absent: Vec<&str> =
            runs.iter().filter(|(_, parts)| !holds(parts)).map(|(run, _)| *run).collect();
        assert_eq!(absent, [""; 0], "runs absent from the tx's consensus bytes");
        let (vin, vout) = (&shielded.vin[0], &shielded.vout[0]);
        let fields = (
            &output.enc_ciphertext[..52],
            (&vin.prevout_txid, vin.prevout_index),
            (&vout.script_pub_key, vout.value),
        );
        let expected = (
            &tx.sapling.outputs[0].enc_ciphertext.0[..],
            (&kept.hash().to_vec(), kept.n()),
            (&alice.0 .0, 25_000),
        );
        assert_eq!(fields, expected, "(compact prefix, vin, vout)");

        let other = encode_compact_block_v2(
            chain.block(one.hash),
            &chain.fees(one.hash),
            &BlockTreeNodes { height: 1u32.into(), hash: one.hash, ..nodes.clone() },
        );
        let refusals =
            [encode_block(&other, &decoded, &full), encode_block(&record, &decoded, &full[1..])];
        assert_eq!(refusals, [None, None], "(another block's record, a tx short)");
    }
}
