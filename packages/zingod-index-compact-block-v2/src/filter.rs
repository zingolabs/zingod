//! BIP 158 Golomb-coded sets + light client protocol v2's transparent filter (draft ZIP "Filters")
//!
//! - encoding = BIP 158's: CompactSize N, then Golomb-Rice deltas of the sorted mapped hashes
//! - `CompactBlock.transparent_filter`: [`transparent_items`] under [`Gcs::transparent`]

use std::collections::BTreeSet;

use siphasher::sip::SipHasher24;
use zcash_protocol::BlockHash;
use zingod_primitives::types::Block;

/// Golomb-Rice parameter of every light client protocol v2 filter
pub const P: u8 = 28;
/// Inverse false-positive rate of every light client protocol v2 filter
pub const M: u64 = 401_884_653;

/// Transparent item tags (`0x10 || scriptPubKey`, `0x11 || txid || I2LEOSP_32(index)`)
pub const OUTPUT_TAG: u8 = 0x10;
pub const INPUT_TAG: u8 = 0x11;

/// Output scripts never matched (provably unspendable)
const OP_RETURN: u8 = 0x6a;

/// One Golomb-coded set's parameters: SipHash-2-4 key, Golomb-Rice `p`, inverse FP rate `m`
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Gcs {
    pub k0: u64,
    pub k1: u64,
    pub p: u8,
    pub m: u64,
}

impl Gcs {
    /// `CompactBlock.transparent_filter`'s: key = the block hash's first 16 bytes (internal order,
    /// two LE u64s as BIP 158 derives them)
    pub fn transparent(block: &BlockHash) -> Self {
        let half = |at: usize| u64::from_le_bytes(block.0[at..at + 8].try_into().expect("8 bytes"));
        Self { k0: half(0), k1: half(8), p: P, m: M }
    }

    /// `items`, duplicates removed → the encoded set (none = the single byte `0x00`)
    pub fn encode<I: AsRef<[u8]>>(&self, items: impl IntoIterator<Item = I>) -> Vec<u8> {
        self.encode_set(&items.into_iter().map(|item| item.as_ref().to_vec()).collect())
    }

    /// [`Self::encode`] of an already deduplicated set
    pub fn encode_set(&self, items: &BTreeSet<Vec<u8>>) -> Vec<u8> {
        let n = u64::try_from(items.len()).expect("usize fits u64");
        let mut mapped: Vec<u64> = items.iter().map(|item| self.mapped(item, n)).collect();
        mapped.sort_unstable();
        let mut out = compact_size(n);
        let mut bits = BitWriter { out: &mut out, byte: 0, used: 0 };
        let mut last = 0;
        for value in mapped {
            bits.golomb_rice(value - last, self.p);
            last = value;
        }
        bits.flush();
        out
    }

    /// `hash_to_range`: SipHash-2-4 of `item`, mapped onto `[0, n · m)`
    fn mapped(&self, item: &[u8], n: u64) -> u64 {
        let hash = SipHasher24::new_with_keys(self.k0, self.k1).hash(item);
        let range = u128::from(n) * u128::from(self.m);
        u64::try_from((u128::from(hash) * range) >> 64).expect("< n · m <= u64 range")
    }
}

/// `block`'s transparent items, per transaction in block order, duplicates removed
///
/// - `0x10 || scriptPubKey` per output, except an empty or `OP_RETURN` script
/// - `0x11 || txid || I2LEOSP_32(index)` per input of every non-coinbase transaction (an
///   outpoint, not the script it spends: no UTXO lookup)
pub fn transparent_items(block: &Block) -> BTreeSet<Vec<u8>> {
    let mut items = BTreeSet::new();
    for tx in block.transactions() {
        let scripts = tx.transparent.outputs.iter().map(|output| &output.script.0 .0[..]);
        items.extend(scripts.filter_map(output_item));
        if !tx.transparent.coinbase {
            let inputs = tx.transparent.inputs.iter();
            items.extend(inputs.map(|prevout| input_item(prevout.hash(), prevout.n())));
        }
    }
    items
}

/// `0x10 || script` (`None` = empty or `OP_RETURN`: never in a filter)
pub fn output_item(script: &[u8]) -> Option<Vec<u8>> {
    let first = *script.first()?;
    (first != OP_RETURN).then(|| [&[OUTPUT_TAG][..], script].concat())
}

/// `0x11 || txid (internal order) || I2LEOSP_32(index)`
pub fn input_item(txid: &[u8; 32], index: u32) -> Vec<u8> {
    [&[INPUT_TAG][..], txid, &index.to_le_bytes()].concat()
}

/// `CompactBlock.transparent_filter` of `block`
pub fn transparent_filter(block: &Block) -> Vec<u8> {
    Gcs::transparent(&block.header().hash).encode_set(&transparent_items(block))
}

/// Bitcoin's CompactSize
fn compact_size(n: u64) -> Vec<u8> {
    match (u8::try_from(n), u16::try_from(n), u32::try_from(n)) {
        (Ok(small), _, _) if small < 0xfd => vec![small],
        (_, Ok(n), _) => [&[0xfd][..], &n.to_le_bytes()].concat(),
        (_, _, Ok(n)) => [&[0xfe][..], &n.to_le_bytes()].concat(),
        _ => [&[0xff][..], &n.to_le_bytes()].concat(),
    }
}

/// MSB-first bits into bytes, the last byte zero-padded
struct BitWriter<'a> {
    out: &'a mut Vec<u8>,
    byte: u8,
    used: u8,
}

impl BitWriter<'_> {
    /// `value >> p` ones, a zero, then `p` low bits
    fn golomb_rice(&mut self, value: u64, p: u8) {
        for _ in 0..value >> p {
            self.bit(true);
        }
        self.bit(false);
        for at in (0..p).rev() {
            self.bit((value >> at) & 1 == 1);
        }
    }

    fn bit(&mut self, set: bool) {
        self.byte |= u8::from(set) << (7 - self.used);
        self.used += 1;
        if self.used == 8 {
            self.out.push(self.byte);
            (self.byte, self.used) = (0, 0);
        }
    }

    fn flush(&mut self) {
        if self.used > 0 {
            self.out.push(self.byte);
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::Value;
    use zcash_script::script::Code;
    use zcash_transparent::address::Script;
    use zingod_source::testing::{p2pkh, MockChain};

    use super::*;

    fn unhex(hex: &str) -> Vec<u8> {
        let byte = |at: usize| u8::from_str_radix(&hex[at..at + 2], 16).expect("hex");
        (0..hex.len()).step_by(2).map(byte).collect()
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    /// BIP 158's published testnet vectors (`bip-0158/testnet-19.json`, each block reduced to its
    /// output scripts), basic filter at P = 19, M = 784931: every non-empty, non-`OP_RETURN`
    /// output script + every spent script, keyed by the block hash → the published filter
    #[test]
    fn bip158_published_vectors_encode_byte_for_byte() {
        let vectors: Value =
            serde_json::from_str(include_str!("../tests/data/bip158_testnet-19.json"))
                .expect("json");
        let rows = vectors.as_array().expect("rows");
        for row in rows {
            let height = row["height"].as_u64().expect("height");
            let mut hash = unhex(row["hash"].as_str().expect("hash"));
            hash.reverse();
            let scripts = |field: &str| {
                let scripts = row[field].as_array().expect("scripts").iter();
                scripts.map(|script| unhex(script.as_str().expect("script")))
            };
            let items: BTreeSet<Vec<u8>> = scripts("output_scripts")
                .filter(|script| script.first().is_some_and(|first| *first != OP_RETURN))
                .chain(scripts("spent_scripts").filter(|script| !script.is_empty()))
                .collect();
            let half = |at: usize| u64::from_le_bytes(hash[at..at + 8].try_into().expect("8"));
            let gcs = Gcs { k0: half(0), k1: half(8), p: 19, m: 784_931 };

            let filter = gcs.encode_set(&items);

            let note = row["notes"].as_str().unwrap_or_default();
            let published = row["filter"].as_str().expect("filter");
            assert_eq!(hex(&filter), published, "block {height} ({note})");
        }
        assert_eq!(rows.len(), 10, "every published vector");
    }

    /// v2's P, M over sets of 0 ..= 2 000 generated items under varied keys: bytes =
    /// `tests/data/gcs_p28_m401884653.json` (rust-bitcoin 0.32's `GcsFilterWriter` over the same
    /// generator)
    #[test]
    fn v2_parameters_encode_as_rust_bitcoin_does() {
        let golden: Value =
            serde_json::from_str(include_str!("../tests/data/gcs_p28_m401884653.json"))
                .expect("json");
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            state
        };
        let counts: Vec<u64> = golden
            .as_array()
            .expect("cases")
            .iter()
            .map(|c| c["items"].as_u64().expect("items"))
            .collect();
        assert_eq!(
            counts,
            [0, 1, 2, 3, 17, 255, 256, 2_000],
            "golden cases (both CompactSize widths)"
        );
        for (case, count) in counts.into_iter().enumerate() {
            let (k0, k1) = (next(), next());
            let items: Vec<Vec<u8>> = (0..count)
                .map(|_| {
                    let len = usize::try_from(next() % 40 + 1).expect("small");
                    (0..len).map(|_| next().to_le_bytes()[0]).collect()
                })
                .collect();
            let gcs = Gcs { k0, k1, p: P, m: M };

            let ours = gcs.encode(&items);

            let theirs = golden[case]["filter"].as_str().expect("filter");
            assert_eq!(hex(&ours), theirs, "{count} items: ours vs rust-bitcoin's");
        }
    }

    /// `tests/data/transparent_filter_golden.json` (rust-bitcoin-generated, for zingolib): our
    /// key derivation and encoding reproduce it
    #[test]
    fn transparent_filter_golden_vector_reproduces() {
        let golden: Value =
            serde_json::from_str(include_str!("../tests/data/transparent_filter_golden.json"))
                .expect("json");
        let field = |name: &str| golden[name].as_str().expect(name);
        let hash = BlockHash(unhex(field("block_hash_internal")).try_into().expect("32 bytes"));
        let items: Vec<Vec<u8>> = golden["items"]
            .as_array()
            .expect("items")
            .iter()
            .map(|item| unhex(item.as_str().expect("hex")))
            .collect();
        let gcs = Gcs::transparent(&hash);
        let key = (format!("{:#018x}", gcs.k0), format!("{:#018x}", gcs.k1), gcs.p, gcs.m);
        let golden_key =
            (field("siphash_k0").to_owned(), field("siphash_k1").to_owned(), 28, 401_884_653);
        assert_eq!(key, golden_key, "(k0, k1, P, M) off the block hash");

        let filter = gcs.encode(&items);

        assert_eq!(hex(&filter), field("filter"), "filter of the golden items");
        assert_eq!(hex(&gcs.encode(Vec::<Vec<u8>>::new())), field("empty_filter"), "no items");
    }

    /// Block 2: coinbase paying bob (P2PKH), a tx spending block 1's two coinbase outputs, paying
    /// bob, P2SH, `OP_RETURN`, an empty script and bob again: items = the two distinct spendable
    /// scripts + the two outpoints (no `OP_RETURN`, empty script, duplicate or coinbase input);
    /// the filter = those four under the block's key
    #[test]
    fn a_blocks_transparent_filter_holds_its_spendable_scripts_and_spent_outpoints() {
        let (alice, bob) = (p2pkh([0xaa; 20]), p2pkh([0xbb; 20]));
        let p2sh = Script(Code([&[0xa9, 0x14][..], &[0xcc; 20], &[0x87]].concat()));
        let op_return = Script(Code(vec![0x6a, 0x04, 0xde, 0xad, 0xbe, 0xef]));
        let empty = Script(Code(Vec::new()));
        let mut chain = MockChain::regtest();
        let one = chain.mine(|b| b.coinbase(|c| c.pay(&alice, 30_000).pay(&alice, 20_000)));
        let (first, second) = (chain.output(one, 0, 0), chain.output(one, 0, 1));
        let two = chain.mine(|b| {
            b.coinbase(|c| c.pay(&bob, 10_000)).tx(|t| {
                t.spend(first.clone())
                    .spend(second.clone())
                    .pay(&bob, 10_000)
                    .pay(&p2sh, 10_000)
                    .pay(&op_return, 0)
                    .pay(&empty, 1_000)
                    .pay(&bob, 9_000)
                    .fee(20_000)
            })
        });
        let block = chain.block(two.hash);

        let items = transparent_items(block);
        let filter = transparent_filter(block);

        let script = |script: &Script| output_item(&script.0 .0);
        let expected: BTreeSet<Vec<u8>> = [
            script(&bob).expect("p2pkh"),
            script(&p2sh).expect("p2sh"),
            input_item(first.hash(), first.n()),
            input_item(second.hash(), second.n()),
        ]
        .into_iter()
        .collect();
        let shown = |set: &BTreeSet<Vec<u8>>| set.iter().map(|item| hex(item)).collect::<Vec<_>>();
        assert_eq!(shown(&items), shown(&expected), "block 2's items");
        assert_eq!((script(&op_return), script(&empty)), (None, None), "never items");
        let keyed = Gcs::transparent(&two.hash).encode_set(&expected);
        assert_eq!(hex(&filter), hex(&keyed), "filter = the four items under block 2's key");
    }
}
