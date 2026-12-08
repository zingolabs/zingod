//! [`BlockAuth`] → the stored, wire-ready light client protocol v2 `BlockAuth` record

use bytes::Bytes;
use prost::Message;
use zingod_primitives::types::{ActionDigestNodes, Block, BlockAuth, TxAuth, TxDigestNodes};
use zingod_proto::frame::{frame_into, FRAME_HEADER};
use zingod_proto::proto::lightclient_v2 as v2;

/// `block` + its `auth` → gRPC-framed v2 `BlockAuth`, one `TxAuthData` per transaction
///
/// - version 4 or earlier = its txid, else its digest nodes (an absent part = empty bytes)
pub fn encode_block_auth(block: &Block, auth: &BlockAuth) -> Bytes {
    let transactions = block.transactions().iter().zip(&auth.transactions).map(|(tx, auth)| {
        let data = match auth {
            TxAuth::Legacy => v2::tx_auth_data::Data::Txid(tx.txid.as_ref().to_vec()),
            TxAuth::Digests(nodes) => v2::tx_auth_data::Data::Digests(digest_nodes(nodes)),
        };
        v2::TxAuthData { data: Some(data) }
    });
    let record = v2::BlockAuth {
        height: u64::from(block.header().height),
        header: auth.header.clone(),
        transactions: transactions.collect(),
    };
    let mut framed = Vec::with_capacity(FRAME_HEADER + record.encoded_len());
    frame_into(&mut framed, |out| record.encode_raw(out));
    Bytes::from(framed)
}

fn digest_nodes(nodes: &TxDigestNodes) -> v2::DigestNodes {
    let bytes = |digest: Option<[u8; 32]>| digest.map_or_else(Vec::new, |digest| digest.to_vec());
    let sapling = nodes.sapling.as_ref();
    let actions = |bundle: Option<&ActionDigestNodes>| match bundle {
        None => (Vec::new(), Vec::new(), 0, 0, Vec::new()),
        Some(bundle) => (
            bundle.memos.to_vec(),
            bundle.noncompact.to_vec(),
            u32::from(bundle.flags),
            bundle.value_balance,
            bytes(bundle.anchor),
        ),
    };
    let (
        orchard_memos_digest,
        orchard_noncompact_digest,
        orchard_flags,
        orchard_value_balance,
        orchard_anchor,
    ) = actions(nodes.orchard.as_ref());
    let (
        ironwood_memos_digest,
        ironwood_noncompact_digest,
        ironwood_flags,
        ironwood_value_balance,
        _,
    ) = actions(nodes.ironwood.as_ref());
    v2::DigestNodes {
        tx_version: nodes.version,
        header_digest: nodes.header.to_vec(),
        transparent_digest: nodes.transparent.to_vec(),
        sapling_spends_noncompact_digest: bytes(sapling.and_then(|s| s.spends_noncompact)),
        sapling_outputs_memos_digest: bytes(sapling.and_then(|s| s.outputs_memos)),
        sapling_outputs_noncompact_digest: bytes(sapling.and_then(|s| s.outputs_noncompact)),
        sapling_value_balance: sapling.map_or(0, |s| s.value_balance),
        orchard_memos_digest,
        orchard_noncompact_digest,
        orchard_flags,
        orchard_value_balance,
        orchard_anchor,
        ironwood_memos_digest,
        ironwood_noncompact_digest,
        ironwood_flags,
        ironwood_value_balance,
        sequence_digest: bytes(nodes.sequence),
    }
}

/// One framed record's `header` (`None` = unwalkable)
///
/// - walks `height` (1) then `header` (2) only, never the transactions
pub(crate) fn record_header(record: &[u8]) -> Option<&[u8]> {
    use prost::encoding::{decode_key, decode_varint, WireType};
    let mut message = record.get(FRAME_HEADER..)?;
    while !message.is_empty() {
        match decode_key(&mut message).ok()? {
            (1, WireType::Varint) => {
                decode_varint(&mut message).ok()?;
            }
            (2, WireType::LengthDelimited) => {
                let len = usize::try_from(decode_varint(&mut message).ok()?).ok()?;
                return message.get(..len);
            }
            _ => return None,
        }
    }
    None
}
