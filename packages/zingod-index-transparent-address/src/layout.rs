//! Disk layouts of the three maps (`receives`, `spent`, `pq_receives`) + the records they hold
//!
//! - locators (height, vout) big-endian (keys compare as bytes: byte order = key order)
//! - receive value = little-endian quantity
//! - derived `Ord` = key byte order (pinned by a test below)

use zcash_protocol::consensus::BlockHeight;
use zcash_protocol::value::Zatoshis;
use zcash_protocol::TxId;

use crate::address::{AddressKey, AddressKind, PqKey, COMMITMENT, HASH160};

const TXID: usize = 32;
/// `height ‖ txid ‖ vout`: both receive maps' key tail
const LOCATION: usize = 4 + TXID + 4;

pub(crate) const RECEIVE_KEY: usize = AddressKey::LEN + LOCATION;
pub(crate) const PQ_RECEIVE_KEY: usize = PqKey::LEN + LOCATION;
pub(crate) const RECEIVE_VALUE: usize = 8;
pub(crate) const SPENT_KEY: usize = TXID + 4;
pub(crate) const SPEND: usize = 4 + TXID;

/// One output paid to the receiver a scan asked for (either receive map's row, receiver dropped)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Received {
    pub(crate) height: BlockHeight,
    pub(crate) txid: TxId,
    pub(crate) vout: u32,
    pub(crate) value: Zatoshis,
}

/// `addr ‖ height ‖ txid ‖ vout` (range-scanned per address: height directly after it)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ReceiveKey {
    pub(crate) address: AddressKey,
    pub(crate) height: BlockHeight,
    pub(crate) txid: TxId,
    pub(crate) vout: u32,
}

impl ReceiveKey {
    /// Lowest key `address` can hold at `height` (a scan bound, never a stored row)
    pub(crate) fn first(address: AddressKey, height: BlockHeight) -> Self {
        Self { address, height, txid: TxId::from_bytes([0u8; TXID]), vout: 0 }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReceiveRow {
    pub(crate) key: ReceiveKey,
    pub(crate) value: Zatoshis,
}

impl ReceiveRow {
    pub(crate) fn received(&self) -> Received {
        let ReceiveKey { height, txid, vout, .. } = self.key;
        Received { height, txid, vout, value: self.value }
    }
}

/// `lock ‖ height ‖ txid ‖ vout` (range-scanned per lock: height directly after it)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct PqReceiveKey {
    pub(crate) lock: PqKey,
    pub(crate) height: BlockHeight,
    pub(crate) txid: TxId,
    pub(crate) vout: u32,
}

impl PqReceiveKey {
    /// Lowest key `lock` can hold at `height` (a scan bound, never a stored row)
    pub(crate) fn first(lock: PqKey, height: BlockHeight) -> Self {
        Self { lock, height, txid: TxId::from_bytes([0u8; TXID]), vout: 0 }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PqReceiveRow {
    pub(crate) key: PqReceiveKey,
    pub(crate) value: Zatoshis,
}

impl PqReceiveRow {
    pub(crate) fn received(&self) -> Received {
        let PqReceiveKey { height, txid, vout, .. } = self.key;
        Received { height, txid, vout, value: self.value }
    }
}

/// What spent an outpoint (a `spent` row's value)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Spend {
    pub(crate) height: BlockHeight,
    pub(crate) spender: TxId,
}

fn encode_location(height: BlockHeight, txid: &TxId, vout: u32) -> [u8; LOCATION] {
    let mut out = [0u8; LOCATION];
    out[..4].copy_from_slice(&u32::from(height).to_be_bytes());
    out[4..4 + TXID].copy_from_slice(txid.as_ref());
    out[4 + TXID..].copy_from_slice(&vout.to_be_bytes());
    out
}

fn decode_location(location: &[u8]) -> (BlockHeight, TxId, u32) {
    let location: &[u8; LOCATION] = location.try_into().expect("LOCATION-wide key tail");
    let field = |at: usize| -> [u8; 4] { location[at..at + 4].try_into().expect("4-byte field") };
    let txid = <[u8; TXID]>::try_from(&location[4..4 + TXID]).expect("32-byte txid");
    let height = BlockHeight::from_u32(u32::from_be_bytes(field(0)));
    (height, TxId::from_bytes(txid), u32::from_be_bytes(field(4 + TXID)))
}

pub(crate) fn encode_receive_key(key: &ReceiveKey) -> [u8; RECEIVE_KEY] {
    let mut out = [0u8; RECEIVE_KEY];
    out[..HASH160].copy_from_slice(&key.address.hash);
    out[HASH160] = key.address.kind.encode();
    let location = encode_location(key.height, &key.txid, key.vout);
    out[AddressKey::LEN..].copy_from_slice(&location);
    out
}

pub(crate) fn encode_receive(row: &ReceiveRow) -> ([u8; RECEIVE_KEY], [u8; RECEIVE_VALUE]) {
    (encode_receive_key(&row.key), row.value.into_u64().to_le_bytes())
}

/// Panics on an unknown kind tag or a value above the money supply (rows = sealed, checksummed
/// `encode_receive` output)
pub(crate) fn decode_receive(key: &[u8; RECEIVE_KEY], value: &[u8; RECEIVE_VALUE]) -> ReceiveRow {
    let address = AddressKey {
        hash: key[..HASH160].try_into().expect("20-byte hash"),
        kind: AddressKind::decode(key[HASH160]).expect("receives: kind tag from encode_receive"),
    };
    let (height, txid, vout) = decode_location(&key[AddressKey::LEN..]);
    ReceiveRow {
        key: ReceiveKey { address, height, txid, vout },
        value: Zatoshis::from_u64(u64::from_le_bytes(*value))
            .expect("receives: value within the money supply (from encode_receive)"),
    }
}

pub(crate) fn encode_pq_receive_key(key: &PqReceiveKey) -> [u8; PQ_RECEIVE_KEY] {
    let mut out = [0u8; PQ_RECEIVE_KEY];
    out[..COMMITMENT].copy_from_slice(&key.lock.commitment);
    out[COMMITMENT] = key.lock.format;
    out[COMMITMENT + 1] = key.lock.scheme;
    let location = encode_location(key.height, &key.txid, key.vout);
    out[PqKey::LEN..].copy_from_slice(&location);
    out
}

pub(crate) fn encode_pq_receive(row: &PqReceiveRow) -> ([u8; PQ_RECEIVE_KEY], [u8; RECEIVE_VALUE]) {
    (encode_pq_receive_key(&row.key), row.value.into_u64().to_le_bytes())
}

/// Panics on a value above the money supply (rows = sealed, checksummed `encode_pq_receive`
/// output; every format + scheme byte is a lock, ZIP 273 assignment = consensus's to check)
pub(crate) fn decode_pq_receive(
    key: &[u8; PQ_RECEIVE_KEY],
    value: &[u8; RECEIVE_VALUE],
) -> PqReceiveRow {
    let lock = PqKey {
        commitment: key[..COMMITMENT].try_into().expect("32-byte commitment"),
        format: key[COMMITMENT],
        scheme: key[COMMITMENT + 1],
    };
    let (height, txid, vout) = decode_location(&key[PqKey::LEN..]);
    PqReceiveRow {
        key: PqReceiveKey { lock, height, txid, vout },
        value: Zatoshis::from_u64(u64::from_le_bytes(*value))
            .expect("pq_receives: value within the money supply (from encode_pq_receive)"),
    }
}

/// `txid ‖ vout` big-endian (spent output = spend row's key)
pub(crate) fn encode_spent_key(txid: &TxId, vout: u32) -> [u8; SPENT_KEY] {
    let mut out = [0u8; SPENT_KEY];
    out[..TXID].copy_from_slice(txid.as_ref());
    out[TXID..].copy_from_slice(&vout.to_be_bytes());
    out
}

/// `height ‖ spender` (key = `encode_spent_key`)
pub(crate) fn encode_spend(spend: &Spend) -> [u8; SPEND] {
    let mut out = [0u8; SPEND];
    out[..4].copy_from_slice(&u32::from(spend.height).to_be_bytes());
    out[4..].copy_from_slice(spend.spender.as_ref());
    out
}

pub(crate) fn decode_spend(bytes: &[u8; SPEND]) -> Spend {
    let (height, spender) = bytes.split_at(4);
    Spend {
        height: BlockHeight::from_u32(u32::from_be_bytes(
            height.try_into().expect("4-byte height"),
        )),
        spender: TxId::from_bytes(<[u8; TXID]>::try_from(spender).expect("32-byte txid")),
    }
}

#[cfg(test)]
mod tests {
    use zingod_source::testing::h;

    use super::*;

    /// Corrupt rows panic naming the invariant, never decode to a guess
    #[test]
    #[should_panic(expected = "receives: value within the money supply")]
    fn a_receive_value_above_the_money_supply_panics() {
        let receive = ReceiveKey {
            address: AddressKey::p2pkh([0x11; HASH160]),
            height: h(7),
            txid: TxId::from_bytes([0x22; TXID]),
            vout: 0,
        };
        decode_receive(&encode_receive_key(&receive), &u64::MAX.to_le_bytes());
    }

    #[test]
    #[should_panic(expected = "receives: kind tag from encode_receive")]
    fn a_receive_of_an_unknown_kind_panics() {
        let receive = ReceiveKey {
            address: AddressKey::p2pkh([0x11; HASH160]),
            height: h(7),
            txid: TxId::from_bytes([0x22; TXID]),
            vout: 0,
        };
        let mut key = encode_receive_key(&receive);
        key[HASH160] = 0x03;
        decode_receive(&key, &5u64.to_le_bytes());
    }

    /// `Ord` = the encoding byte for byte, every level of the composite key (range reads compare
    /// bytes: a disagreement silently reorders a scan)
    #[test]
    fn receive_keys_sort_like_their_encoded_bytes() {
        let addr = AddressKey::p2pkh([0x11; HASH160]);
        let txid = TxId::from_bytes([0x22; TXID]);
        let zat = |n| Zatoshis::from_u64(n).expect("in supply");
        let h = BlockHeight::from_u32;

        // ascending in each key part, one part changed at a time (address = hash, then kind)
        let ascending = [
            ReceiveKey { address: AddressKey::opaque(), height: h(9), txid, vout: 0 },
            ReceiveKey { address: AddressKey::p2pkh([0x11; HASH160]), height: h(7), txid, vout: 0 },
            ReceiveKey { address: addr, height: h(7), txid, vout: 1 },
            ReceiveKey {
                address: addr,
                height: h(7),
                txid: TxId::from_bytes([0x23; TXID]),
                vout: 0,
            },
            ReceiveKey {
                address: addr,
                height: h(8),
                txid: TxId::from_bytes([0x00; TXID]),
                vout: 0,
            },
            ReceiveKey { address: AddressKey::p2sh([0x11; HASH160]), height: h(0), txid, vout: 0 },
            ReceiveKey { address: AddressKey::p2pkh([0x12; HASH160]), height: h(0), txid, vout: 0 },
        ];
        for pair in ascending.windows(2) {
            let (low, high) = (pair[0], pair[1]);
            assert!(low < high, "{low:?} !< {high:?}");
            let (low_bytes, high_bytes) = (encode_receive_key(&low), encode_receive_key(&high));
            assert!(low_bytes < high_bytes, "encoding != Ord: {low:?} vs {high:?}");
            let row = ReceiveRow { key: low, value: zat(5) };
            assert_eq!(decode_receive(&low_bytes, &5u64.to_le_bytes()), row, "{low:?} round trip");
        }
    }

    /// `receives` row: hash ‖ kind ‖ height ‖ txid ‖ vout (big-endian) → zats (little-endian, a
    /// quantity)
    #[test]
    fn a_receive_row_is_its_golden_bytes_and_round_trips() {
        let receive = ReceiveRow {
            key: ReceiveKey {
                address: AddressKey::p2sh([0x09; HASH160]),
                height: h(0x0102_0304),
                txid: TxId::from_bytes([0x22; TXID]),
                vout: 0x0506_0708,
            },
            value: Zatoshis::from_u64(0x0a0b_0c0d).expect("in supply"),
        };
        let hex = |bytes: &[u8]| bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>();

        let (key, value) = encode_receive(&receive);

        let row = [&key[..], &value[..]].concat();
        let golden: [(&str, String); 6] = [
            ("key: address hash", "09".repeat(HASH160)),
            ("key: kind p2sh", "01".into()),
            ("key: height BE", "01020304".into()),
            ("key: txid", "22".repeat(TXID)),
            ("key: vout BE", "05060708".into()),
            ("value: zats LE", "0d0c0b0a00000000".into()),
        ];
        let mut at = 0;
        for (field, expected) in golden {
            let width = expected.len() / 2;
            assert_eq!(row.get(at..at + width).map(hex), Some(expected), "{field} at byte {at}");
            at += width;
        }
        assert_eq!(hex(&row[at..]), "", "trailing bytes after byte {at}");
        assert_eq!(decode_receive(&key, &value), receive, "decode(encode(receive))");
    }

    /// `pq_receives` row: commitment ‖ format ‖ scheme ‖ height ‖ txid ‖ vout (big-endian) → zats
    /// (little-endian, a quantity)
    ///
    /// - `Ord` = the encoding byte for byte: commitment, then format, scheme, height
    #[test]
    fn a_pq_receive_row_is_its_golden_bytes_round_trips_and_sorts_like_them() {
        let lock = PqKey { commitment: [0x09; COMMITMENT], format: 0x00, scheme: 0x01 };
        let receive = PqReceiveRow {
            key: PqReceiveKey {
                lock,
                height: h(0x0102_0304),
                txid: TxId::from_bytes([0x22; TXID]),
                vout: 0x0506_0708,
            },
            value: Zatoshis::from_u64(0x0a0b_0c0d).expect("in supply"),
        };
        let hex = |bytes: &[u8]| bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>();

        let (key, value) = encode_pq_receive(&receive);

        let row = [&key[..], &value[..]].concat();
        let golden: [(&str, String); 7] = [
            ("key: commitment", "09".repeat(COMMITMENT)),
            ("key: format", "00".into()),
            ("key: scheme", "01".into()),
            ("key: height BE", "01020304".into()),
            ("key: txid", "22".repeat(TXID)),
            ("key: vout BE", "05060708".into()),
            ("value: zats LE", "0d0c0b0a00000000".into()),
        ];
        let mut at = 0;
        for (field, expected) in golden {
            let width = expected.len() / 2;
            assert_eq!(row.get(at..at + width).map(hex), Some(expected), "{field} at byte {at}");
            at += width;
        }
        assert_eq!(hex(&row[at..]), "", "trailing bytes after byte {at}");
        assert_eq!(decode_pq_receive(&key, &value), receive, "decode(encode(receive))");

        // ascending in each key part, one part changed at a time
        let txid = TxId::from_bytes([0x22; TXID]);
        let ascending = [
            PqReceiveKey { lock, height: h(7), txid, vout: 0 },
            PqReceiveKey { lock, height: h(7), txid, vout: 1 },
            PqReceiveKey { lock, height: h(8), txid: TxId::from_bytes([0x00; TXID]), vout: 0 },
            PqReceiveKey { lock: PqKey { scheme: 0x02, ..lock }, height: h(0), txid, vout: 0 },
            PqReceiveKey { lock: PqKey { format: 0x01, ..lock }, height: h(0), txid, vout: 0 },
            PqReceiveKey {
                lock: PqKey { commitment: [0x0a; COMMITMENT], format: 0x00, scheme: 0x00 },
                height: h(0),
                txid,
                vout: 0,
            },
        ];
        for pair in ascending.windows(2) {
            let (low, high) = (pair[0], pair[1]);
            assert!(low < high, "{low:?} !< {high:?}");
            let (low_bytes, high_bytes) =
                (encode_pq_receive_key(&low), encode_pq_receive_key(&high));
            assert!(low_bytes < high_bytes, "encoding != Ord: {low:?} vs {high:?}");
        }
    }

    /// `spent` row: txid ‖ vout (big-endian) → height ‖ spender
    #[test]
    fn a_spent_row_is_its_golden_bytes_and_round_trips() {
        let (txid, vout) = (TxId::from_bytes([0x22; TXID]), 0x0102_0304);
        let spend = Spend { height: h(0x0506_0708), spender: TxId::from_bytes([0x44; TXID]) };
        let hex = |bytes: &[u8]| bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>();

        let row = [&encode_spent_key(&txid, vout)[..], &encode_spend(&spend)[..]].concat();

        let golden: [(&str, String); 4] = [
            ("key: spent txid", "22".repeat(TXID)),
            ("key: spent vout BE", "01020304".into()),
            ("value: height BE", "05060708".into()),
            ("value: spender txid", "44".repeat(TXID)),
        ];
        let mut at = 0;
        for (field, expected) in golden {
            let width = expected.len() / 2;
            assert_eq!(row.get(at..at + width).map(hex), Some(expected), "{field} at byte {at}");
            at += width;
        }
        assert_eq!(hex(&row[at..]), "", "trailing bytes after byte {at}");
        assert_eq!(decode_spend(&encode_spend(&spend)), spend, "decode(encode(spend))");
    }
}
