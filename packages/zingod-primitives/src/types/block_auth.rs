//! What a block's consensus bytes add for light client protocol v2 verification: the header as
//! mined, each transaction's txid digest tree nodes, `hashAuthDataRoot`

/// One block's verification data, in block order (`decode_block` attaches it to its `Block`)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockAuth {
    pub header: Vec<u8>,
    pub transactions: Vec<TxAuth>,
    pub auth_data_root: [u8; 32],
}

/// `Legacy` = version 4 or earlier (txid = SHA-256d of its bytes: no digest tree)
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxAuth {
    Legacy,
    Digests(Box<TxDigestNodes>),
}

/// ZIP 244 / ZIP 229 txid digest tree nodes a compact transaction cannot rebuild
///
/// - `None` = that part absent from the transaction (its digest = the empty one)
/// - `sequence` = T.2b (with `vin` + `vout`, rebuilds `transparent`)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TxDigestNodes {
    pub version: u32,
    pub header: [u8; 32],
    pub transparent: [u8; 32],
    pub sequence: Option<[u8; 32]>,
    pub sapling: Option<SaplingDigestNodes>,
    pub orchard: Option<ActionDigestNodes>,
    pub ironwood: Option<ActionDigestNodes>,
}

/// `None` = no spend (`spends_noncompact`), no output (`outputs_*`)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaplingDigestNodes {
    pub spends_noncompact: Option<[u8; 32]>,
    pub outputs_memos: Option<[u8; 32]>,
    pub outputs_noncompact: Option<[u8; 32]>,
    pub value_balance: i64,
}

/// One Orchard-shaped bundle's (`anchor` `None` = a format whose txid digest leaves it out)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionDigestNodes {
    pub memos: [u8; 32],
    pub noncompact: [u8; 32],
    pub flags: u8,
    pub value_balance: i64,
    pub anchor: Option<[u8; 32]>,
}

impl BlockAuth {
    /// Bytes held in memory: inline + every allocation's capacity
    pub fn footprint(&self) -> usize {
        let boxed = |tx: &TxAuth| match tx {
            TxAuth::Legacy => 0,
            TxAuth::Digests(_) => size_of::<TxDigestNodes>(),
        };
        size_of::<Self>()
            + self.header.capacity()
            + size_of::<TxAuth>() * self.transactions.capacity()
            + self.transactions.iter().map(boxed).sum::<usize>()
    }
}
