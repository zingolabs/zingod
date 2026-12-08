//! Every index Zingod folds, and each one's store declaration

use zcash_protocol::consensus::NetworkType;
use zingod_persistence::{Schema, Tables};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IndexKind {
    CompactBlock,
    TreeState,
    TransparentAddress,
    BlockHash,
    UtxoSet,
    TxidLocation,
    #[cfg(feature = "lcp-v2")]
    CompactBlockV2,
    #[cfg(feature = "verification")]
    VerificationV2,
}

impl IndexKind {
    const COUNT: usize =
        6 + cfg!(feature = "lcp-v2") as usize + cfg!(feature = "verification") as usize;

    /// Fold order (utxo-set before both compact-block indexes: its fees, tree-state before
    /// compact-block-v2 + verification-v2: its nodes, its roots)
    pub const ALL: [Self; Self::COUNT] = [
        Self::UtxoSet,
        Self::CompactBlock,
        Self::BlockHash,
        Self::TreeState,
        #[cfg(feature = "lcp-v2")]
        Self::CompactBlockV2,
        #[cfg(feature = "verification")]
        Self::VerificationV2,
        Self::TransparentAddress,
        Self::TxidLocation,
    ];

    /// One spelling everywhere (metric label, `/status`, task, default dir, index-snapshot entry,
    /// the store's name in its MANIFEST)
    pub const fn name(self) -> &'static str {
        match self {
            Self::CompactBlock => "compact_block",
            Self::TreeState => "tree_state",
            Self::TransparentAddress => "transparent_address",
            Self::BlockHash => "block_hash",
            Self::UtxoSet => "utxo_set",
            Self::TxidLocation => "txid_location",
            #[cfg(feature = "lcp-v2")]
            Self::CompactBlockV2 => "compact_block_v2",
            #[cfg(feature = "verification")]
            Self::VerificationV2 => "verification_v2",
        }
    }
}

/// `kind`'s store on `network` (directory bound to that network: another one's = refused at open)
pub const fn schema(kind: IndexKind, format: u16, network: NetworkType, tables: Tables) -> Schema {
    let scope = match network {
        NetworkType::Main => "main",
        NetworkType::Test => "test",
        NetworkType::Regtest => "regtest",
    };
    Schema::new(kind.name(), format, scope, tables)
}
