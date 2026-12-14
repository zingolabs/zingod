//! Domain → protobuf encoders: [`encode_compact_block`] (stored record), [`compact_tx`]
//!
//! - encoded once at index time (serving never decodes a record)
//! - [`compact_tx`] = also the mempool encoder (`zingod-grpc` `routes/mempool.rs`)
//! - lives here, not on the domain types (`zingod-primitives` !→ `zingod-proto`)

use bytes::Bytes;
use prost::Message;
use zcash_protocol::value::Zatoshis;
use zcash_transparent::bundle::OutPoint;
use zingod_primitives::types::{
    Block, BlockFees, Fee, OrchardAction, Transaction, TransparentLock, TreeSize, TreeSizes,
};
use zingod_proto::frame::{frame_into, FRAME_HEADER};
use zingod_proto::proto::compact_formats;

/// `block` → gRPC-framed `CompactBlock` bytes, every pool included (`project` prunes on read)
///
/// - `fees` = `block`'s own (asserted), one per tx: each `CompactTx.fee`
/// - `sizes` = cumulative tree sizes after `block` ([`fold`](crate::fold) derives)
pub fn encode_compact_block(block: &Block, fees: &BlockFees, sizes: &TreeSizes) -> Bytes {
    let header = &block.header();
    let height = header.height;
    assert!(fees.belongs_to(block), "{height} encoded with another block's fees");
    let paid = |fee: &Fee| match fee {
        Fee::Coinbase => None,
        Fee::Paid(fee) => Some(*fee),
    };
    let compact = compact_formats::CompactBlock {
        height: height.into(),
        hash: header.hash.0.to_vec(),
        prev_hash: header.prev_hash.0.to_vec(),
        time: header.time,
        // always unset (compact_formats.proto `CompactBlock`: header data only via future methods)
        header: Vec::new(),
        vtx: block
            .transactions()
            .iter()
            .zip(&fees.fees)
            .zip(0..)
            .map(|((tx, fee), index)| compact_tx(index, tx, paid(fee)))
            .collect(),
        chain_metadata: Some(encode_chain_metadata(sizes)),
    };

    let mut framed = Vec::with_capacity(FRAME_HEADER + compact.encoded_len());
    frame_into(&mut framed, |out| compact.encode_raw(out));
    Bytes::from(framed)
}

fn encode_chain_metadata(sizes: &TreeSizes) -> compact_formats::ChainMetadata {
    compact_formats::ChainMetadata {
        sapling_commitment_tree_size: u32::from(sizes.sapling),
        orchard_commitment_tree_size: u32::from(sizes.orchard),
        ironwood_commitment_tree_size: u32::from(sizes.ironwood),
    }
}

pub(crate) fn decode_chain_metadata(metadata: &compact_formats::ChainMetadata) -> TreeSizes {
    TreeSizes {
        sapling: TreeSize::from(metadata.sapling_commitment_tree_size),
        orchard: TreeSize::from(metadata.orchard_commitment_tree_size),
        ironwood: TreeSize::from(metadata.ironwood_commitment_tree_size),
    }
}

/// `tx` → `CompactTx`
///
/// - `index` = position in block (mempool: stream slot)
/// - `fee` = `None` (coinbase, unpriced mempool tx) or >= 2^32 → 0 (`uint32`, no presence bit:
///   0 = unreported, never truncated)
/// - v7: derived like any version's (`Transaction::fee`) = −its ZIP 248 fee delta on a valid
///   chain, as `CompactTx.fee` specifies (the delta itself unread)
/// - `pqVout[j].index` = its outpoint index (ZIP 273: legacy count + `j`)
pub fn compact_tx(
    index: u64,
    tx: &Transaction,
    fee: Option<Zatoshis>,
) -> compact_formats::CompactTx {
    // Orchard + Ironwood share one action shape
    let action = |action: &OrchardAction| compact_formats::CompactOrchardAction {
        nullifier: action.nullifier.0.to_vec(),
        cmx: action.cmx.0.to_vec(),
        ephemeral_key: action.ephemeral_key.0.to_vec(),
        ciphertext: action.enc_ciphertext.0.to_vec(),
    };

    let prevout = |input: &OutPoint| compact_formats::CompactTxIn {
        prevout_txid: input.hash().to_vec(),
        prevout_index: input.n(),
    };
    // `outputs` position = outpoint index (legacy first, so `vout` positions stay outpoint indexes)
    let mut vout = Vec::new();
    let mut pq_vout = Vec::new();
    for (index, output) in (0u32..).zip(&tx.transparent.outputs) {
        let value = output.value.into_u64();
        match &output.lock {
            TransparentLock::Script(script) => {
                vout.push(compact_formats::TxOut { value, script_pub_key: script.0 .0.clone() });
            }
            TransparentLock::Pq(lock) => pq_vout.push(compact_formats::CompactPqTxOut {
                value,
                format: u32::from(lock.format.to_byte()),
                scheme: u32::from(lock.scheme.to_byte()),
                commitment: lock.commitment.as_bytes().to_vec(),
                index,
            }),
        }
    }

    compact_formats::CompactTx {
        index,
        txid: tx.txid.as_ref().to_vec(),
        fee: fee.and_then(|fee| u32::try_from(fee.into_u64()).ok()).unwrap_or(0),
        spends: tx
            .sapling
            .spends
            .iter()
            .map(|spend| compact_formats::CompactSaplingSpend { nf: spend.nullifier.0.to_vec() })
            .collect(),
        outputs: tx
            .sapling
            .outputs
            .iter()
            .map(|output| compact_formats::CompactSaplingOutput {
                cmu: output.cmu.0.to_vec(),
                ephemeral_key: output.ephemeral_key.0.to_vec(),
                ciphertext: output.enc_ciphertext.0.to_vec(),
            })
            .collect(),
        actions: tx.orchard.actions.iter().map(action).collect(),
        ironwood_actions: tx.ironwood.actions.iter().map(action).collect(),
        vin: tx.transparent.inputs.iter().map(prevout).collect(),
        vout,
        pq_vin: tx.transparent.pq_inputs.iter().map(prevout).collect(),
        pq_vout,
    }
}

#[cfg(test)]
mod tests {
    use zcash_transparent::bundle::pq;
    use zingod_primitives::types::{CompactCiphertext, EphemeralKey, PqLock, TreeSize};
    use zingod_proto::frame::framed_len;
    use zingod_source::testing::{commitment, nullifier, p2pkh, raw_v7_transparent, MockChain};

    use super::*;

    /// Block 2's tx (spends block 1's output 7, every pool, fee 5 000) → one gRPC frame decoding
    /// to every field built from it (transparent kept: pruning = read-side)
    #[test]
    fn a_record_decodes_back_to_every_pool_it_was_built_from() {
        let alice = p2pkh([0xaa; 20]);
        let mut chain = MockChain::regtest();
        let one = chain.mine(|b| b.coinbase(|c| (0..8).fold(c, |c, _| c.pay(&alice, 17_345))));
        let paid = chain.output(one, 0, 7);
        let two = chain.mine(|b| {
            b.tx(|t| {
                t.spend(paid.clone())
                    .pay(&alice, 12_345)
                    .fee(5_000)
                    .sapling_spend(0x33)
                    .sapling_output(0x44)
                    .orchard_action(0x77, 0x78)
                    .ironwood_action(0x88, 0x89)
                    .ironwood_action(0x99, 0x9a)
            })
        });
        let (block, fees) = (chain.block(two.hash), chain.fees(two.hash));
        let sizes = TreeSizes {
            sapling: TreeSize::from(10),
            orchard: TreeSize::from(20),
            ironwood: TreeSize::from(30),
        };
        let framed = encode_compact_block(block, &fees, &sizes);
        assert_eq!(framed_len(&framed), Some(framed.len()), "gRPC length prefix");
        let decoded = compact_formats::CompactBlock::decode(&framed[FRAME_HEADER..])
            .expect("decodes as proto");

        // detection bytes = the builder's own, opaque here
        let shielded = &block.transactions()[1];
        let key = |key: EphemeralKey| key.0.to_vec();
        let ciphertext = |bytes: CompactCiphertext| bytes.0.to_vec();
        let leaf = |leaf: u32| commitment(leaf).0.to_vec();
        let nf = |tag: u32| nullifier(tag).0.to_vec();
        let action =
            |tag: u32, cmx: u32, built: &OrchardAction| compact_formats::CompactOrchardAction {
                nullifier: nf(tag),
                cmx: leaf(cmx),
                ephemeral_key: key(built.ephemeral_key),
                ciphertext: ciphertext(built.enc_ciphertext),
            };
        let txid = |slot: usize| chain.tx(two, slot).txid.as_ref().to_vec();
        let output = &shielded.sapling.outputs[0];
        let ironwood = &shielded.ironwood.actions;
        let expected = compact_formats::CompactBlock {
            height: 2,
            hash: block.header().hash.0.to_vec(),
            prev_hash: block.header().prev_hash.0.to_vec(),
            time: block.header().time,
            header: Vec::new(),
            vtx: vec![
                compact_formats::CompactTx {
                    index: 0,
                    txid: txid(0),
                    ..compact_formats::CompactTx::default()
                },
                compact_formats::CompactTx {
                    index: 1,
                    txid: txid(1),
                    fee: 5_000,
                    spends: vec![compact_formats::CompactSaplingSpend { nf: nf(0x33) }],
                    outputs: vec![compact_formats::CompactSaplingOutput {
                        cmu: leaf(0x44),
                        ephemeral_key: key(output.ephemeral_key),
                        ciphertext: ciphertext(output.enc_ciphertext),
                    }],
                    actions: vec![action(0x77, 0x78, &shielded.orchard.actions[0])],
                    ironwood_actions: vec![
                        action(0x88, 0x89, &ironwood[0]),
                        action(0x99, 0x9a, &ironwood[1]),
                    ],
                    vin: vec![compact_formats::CompactTxIn {
                        prevout_txid: paid.hash().to_vec(),
                        prevout_index: 7,
                    }],
                    vout: vec![compact_formats::TxOut {
                        value: 12_345,
                        script_pub_key: alice.0 .0.clone(),
                    }],
                    pq_vin: Vec::new(),
                    pq_vout: Vec::new(),
                },
            ],
            chain_metadata: Some(compact_formats::ChainMetadata {
                sapling_commitment_tree_size: 10,
                orchard_commitment_tree_size: 20,
                ironwood_commitment_tree_size: 30,
            }),
        };
        assert_eq!(
            decoded, expected,
            "decoded record vs the block + fees + sizes it was built from"
        );
    }

    /// One block, two v7 txs (ZIP 273): slot 1 spends a legacy output to 1 legacy + 2 post-quantum
    /// outputs, slot 2 spends the second of those to 1 post-quantum output
    ///
    /// - `pqVout[j].index` = legacy count + `j`, also where `vout` is empty
    /// - `pqVin.prevoutIndex` = that index; `vin` / `vout` hold legacy only
    /// - `fee` = what each v7 states
    #[test]
    fn post_quantum_inputs_and_outputs_encode_apart_from_legacy_under_their_outpoint_indexes() {
        let alice = p2pkh([0xaa; 20]);
        let lock = |fill: u8| PqLock {
            format: pq::Format::V0,
            scheme: pq::Scheme::BONSAI,
            commitment: pq::Commitment::from_bytes([fill; 32]),
        };
        let (bonsai, other) = (lock(0xcc), lock(0xdd));
        let mut chain = MockChain::regtest().genesis_with(|b| b.coinbase(|c| c.pay(&alice, 1_000)));
        let funded = chain.output(chain.genesis(), 0, 0);
        let pq_pays = [(bonsai, 400), (other, 200)];
        let (funding, funding_raw) =
            raw_v7_transparent(std::slice::from_ref(&funded), &[(&alice, 300)], &[], &pq_pays, 100);
        let locked = OutPoint::new(funding.into(), 2);
        let (moving, moving_raw) =
            raw_v7_transparent(&[], &[], std::slice::from_ref(&locked), &[(bonsai, 150)], 50);
        let one = chain.mine(|b| b.raw_tx(funding_raw).raw_tx(moving_raw));

        let framed =
            encode_compact_block(chain.block(one.hash), &chain.fees(one.hash), &TreeSizes::ZERO);
        let decoded = compact_formats::CompactBlock::decode(&framed[FRAME_HEADER..])
            .expect("decodes as proto");

        let pq_out = |value, scheme, fill: u8, index| compact_formats::CompactPqTxOut {
            value,
            format: 0,
            scheme,
            commitment: vec![fill; 32],
            index,
        };
        let expected = [
            compact_formats::CompactTx {
                index: 1,
                txid: funding.as_ref().to_vec(),
                fee: 100,
                vin: vec![compact_formats::CompactTxIn {
                    prevout_txid: funded.hash().to_vec(),
                    prevout_index: 0,
                }],
                vout: vec![compact_formats::TxOut {
                    value: 300,
                    script_pub_key: alice.0 .0.clone(),
                }],
                pq_vout: vec![pq_out(400, 1, 0xcc, 1), pq_out(200, 1, 0xdd, 2)],
                ..compact_formats::CompactTx::default()
            },
            compact_formats::CompactTx {
                index: 2,
                txid: moving.as_ref().to_vec(),
                fee: 50,
                pq_vin: vec![compact_formats::CompactTxIn {
                    prevout_txid: funding.as_ref().to_vec(),
                    prevout_index: 2,
                }],
                pq_vout: vec![pq_out(150, 1, 0xcc, 0)],
                ..compact_formats::CompactTx::default()
            },
        ];
        assert_eq!(
            decoded.vtx[1..],
            expected,
            "decoded v7 txs vs the outpoints they were built on"
        );
    }

    /// Testnet 4,732,458 (mined bytes) → the `CompactTx`s zebra's `getblock … 2` of it describes
    ///
    /// - coinbase: one Ironwood action, nothing transparent, no fee
    /// - each spend: `pqVin` = its post-quantum prevout, `pqVout[j].index` = legacy count + `j`
    /// - txids + prevout txids in protocol order (zebra displays them reversed)
    #[test]
    fn a_mined_v7_block_encodes_to_the_compact_txs_zebra_describes() {
        use zingod_source::testing::fixtures::{block, V7_TESTNET};

        let bytes = |hex: &str| const_hex::decode(hex).expect("hex");
        let reversed = |hex: &str| bytes(hex).into_iter().rev().collect::<Vec<u8>>();
        let p2pkh = |value| compact_formats::TxOut {
            value,
            script_pub_key: bytes("76a9141fe10fc0bcefbbd3dcf471283b01f7cd7864f2d488ac"),
        };
        let bonsai = |value, commitment: &str, index| compact_formats::CompactPqTxOut {
            value,
            format: 0,
            scheme: 1,
            commitment: bytes(commitment),
            index,
        };
        let funding = |prevout_index| compact_formats::CompactTxIn {
            prevout_txid: reversed(
                "1f5390b764a25a508055949cb08a56cc2acf916940f8fe62b3cdb90b8139c8bc",
            ),
            prevout_index,
        };
        let expected = [
            compact_formats::CompactTx {
                index: 0,
                txid: reversed("6b78e9d523ce1ba9e3042dd13e45d6dbfecb74a4dad47b75cfec19e963117913"),
                ironwood_actions: vec![compact_formats::CompactOrchardAction {
                    nullifier: bytes(
                        "40e585899b6034e5fd6eebd931acf1b2912b6316f92f27c9e7fb23a1359fc116",
                    ),
                    cmx: bytes("f16ff37a6ff74c51c0baf47e8ef96e11fc3d56179d4353928abe816adef6f602"),
                    ephemeral_key: bytes(
                        "2930d9241e59e1aea79ee64f11044cd935f72527da3450c377672867db9cf58a",
                    ),
                    ciphertext: bytes(
                        "b05fe7021aefbae5a14ae86e03cb00f10f8a62c850a94f7ee700b1c94783f3ee\
                         9b9045c7b34641a806ae5d5d35c1ee56d6c014b8",
                    ),
                }],
                ..compact_formats::CompactTx::default()
            },
            compact_formats::CompactTx {
                index: 1,
                txid: reversed("b30049bcb593e22da045936ecf0416771bab07443fb10efb8a31bf6523a3c73a"),
                fee: 20_400,
                vout: vec![p2pkh(46_561)],
                pq_vin: vec![funding(37)],
                pq_vout: vec![
                    bonsai(
                        76_248,
                        "52d012bf63705e0be47cd994c89103f93f3b02b12c6cf45b33e276e701eeec00",
                        1,
                    ),
                    bonsai(
                        54_172,
                        "e3d33b0aa2397a0dbd66bfc4bf0d0ee6be5507f1501cc19b7840974ac2d6fb43",
                        2,
                    ),
                ],
                ..compact_formats::CompactTx::default()
            },
            compact_formats::CompactTx {
                index: 2,
                txid: reversed("096925c4bdfb764bcac6829fb3d45bc7edc5f505093f5fff3d5b12eb6ab4c1dc"),
                fee: 20_400,
                vout: vec![p2pkh(8_426), p2pkh(2_790), p2pkh(46_973)],
                pq_vin: vec![funding(32)],
                pq_vout: vec![bonsai(
                    74_449,
                    "995c5e3e987ea402d1c3f8b18e7e8b52a4b56299a73647f2ac200b4621d8851b",
                    3,
                )],
                ..compact_formats::CompactTx::default()
            },
        ];
        // zebra's `valueZat` of each spend's prevout (the funding tx's outputs 37 and 32)
        let spent = [None, Some(197_381), Some(153_038)];
        let mined = zingod_source::decode_block(&block(V7_TESTNET)).expect("block decodes");

        let encoded = (0u64..).zip(mined.transactions()).zip(spent).map(|((index, tx), spent)| {
            let fee = spent.map(|zats| {
                let spent = Zatoshis::from_u64(zats).expect("in supply");
                match tx.fee(spent).expect("a mined tx pays a fee in range") {
                    zingod_primitives::types::Fee::Paid(fee) => fee,
                    zingod_primitives::types::Fee::Coinbase => panic!("tx {index}: a coinbase"),
                }
            });
            compact_tx(index, tx, fee)
        });

        let encoded: Vec<compact_formats::CompactTx> = encoded.collect();
        assert_eq!(encoded, expected, "testnet {V7_TESTNET}: zingod's compact txs vs zebra's");
    }

    /// Wire `fee` = `uint32`, no presence: unknown (coinbase, unpriced mempool tx) and past
    /// `u32::MAX` both write 0 ("not provided"), never a saturated lie
    #[test]
    fn fee_is_exact_within_u32_and_unset_otherwise() {
        let mut chain = MockChain::regtest();
        let one = chain.mine(|b| b.tx(|t| t.sapling_output(1)));
        let tx = &chain.block(one.hash).transactions()[1];
        let max = u64::from(u32::MAX);
        for (fee, wire) in [
            (None, 0),
            (Some(0), 0),
            (Some(10_000), 10_000),
            (Some(max), u32::MAX),
            (Some(max + 1), 0),
        ] {
            let fee = fee.map(|zats| Zatoshis::from_u64(zats).expect("in supply"));
            assert_eq!(compact_tx(0, tx, fee).fee, wire, "{fee:?}");
        }
    }

    /// Fees paired by hash: another block's (a reorg's stale item) = a bug, not a fee
    #[test]
    #[should_panic(expected = "encoded with another block's fees")]
    fn encoding_with_another_blocks_fees_panics() {
        let mut chain = MockChain::regtest();
        let (one, two) = (chain.mine_empty(1), chain.mine_empty(1));
        let stranger = chain.fees(two.hash);
        let _ = encode_compact_block(chain.block(one.hash), &stranger, &TreeSizes::ZERO);
    }
}
