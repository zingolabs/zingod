//! Every index by [`IndexKind`]: one match per question (a new index = one arm in each + its
//! [`Views`] reader)

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;

use zcash_protocol::consensus::NetworkType;
use zingod_index_compact_block::{CompactBlockIndexWriter, CompactBlockReader};
use zingod_index_transparent_address::{TransparentAddressIndexWriter, TransparentAddressReader};
use zingod_index_tree_state::{TreeStateIndexWriter, TreeStateReader};
use zingod_index_utxo_set::{UtxoSetIndexWriter, UtxoSetReader};
use zingod_internal_block_hash_to_height::{BlockHashIndexWriter, BlockHashReader};
use zingod_internal_txid_location::{TxidLocationIndexWriter, TxidLocationReader};
use zingod_persistence::{BlockChanges, MapRead, OverlayView, Schema, SequenceRead, Store};
use zingod_primitives::types::{Block, BlockFees};
use zingod_sync::{FeeSink, IndexHandle, IndexKind, Subscription};

use crate::publish::Views;

#[derive(Debug, thiserror::Error)]
pub enum FoldError {
    #[error("utxo_set: {0}")]
    UtxoSet(#[from] zingod_index_utxo_set::FoldError),
    #[error("tree_state: {0}")]
    TreeState(#[from] zingod_index_tree_state::FoldError),
    #[cfg(feature = "verification")]
    #[error("verification_v2: {0}")]
    VerificationV2(#[from] zingod_index_verification_v2::FoldError),
}

/// `kind`'s store layout on `network`
pub fn schema(kind: IndexKind, network: NetworkType) -> Schema {
    match kind {
        IndexKind::CompactBlock => zingod_index_compact_block::schema(network),
        IndexKind::UtxoSet => zingod_index_utxo_set::schema(network),
        IndexKind::BlockHash => zingod_internal_block_hash_to_height::schema(network),
        IndexKind::TreeState => zingod_index_tree_state::schema(network),
        IndexKind::TransparentAddress => zingod_index_transparent_address::schema(network),
        IndexKind::TxidLocation => zingod_internal_txid_location::schema(network),
        #[cfg(feature = "lcp-v2")]
        IndexKind::CompactBlockV2 => zingod_index_compact_block_v2::schema(network),
        #[cfg(feature = "verification")]
        IndexKind::VerificationV2 => zingod_index_verification_v2::schema(network),
    }
}

/// Bytes `kind`'s store buffers before committing on its own
pub fn write_buffer(kind: IndexKind) -> NonZeroUsize {
    match kind {
        IndexKind::CompactBlock => zingod_index_compact_block::WRITE_BUFFER,
        IndexKind::UtxoSet => zingod_index_utxo_set::WRITE_BUFFER,
        IndexKind::BlockHash => zingod_internal_block_hash_to_height::WRITE_BUFFER,
        IndexKind::TreeState => zingod_index_tree_state::WRITE_BUFFER,
        IndexKind::TransparentAddress => zingod_index_transparent_address::WRITE_BUFFER,
        IndexKind::TxidLocation => zingod_internal_txid_location::WRITE_BUFFER,
        #[cfg(feature = "lcp-v2")]
        IndexKind::CompactBlockV2 => zingod_index_compact_block_v2::WRITE_BUFFER,
        #[cfg(feature = "verification")]
        IndexKind::VerificationV2 => zingod_index_verification_v2::WRITE_BUFFER,
    }
}

/// `kind`'s own fold of `block` onto `parent` into `out`
///
/// - utxo-set → `Some` its fees, compact-block's input (`fees`): fold in [`IndexKind::ALL`] order
/// - panics: compact-block without `fees`
pub fn fold(
    kind: IndexKind,
    parent: impl SequenceRead + MapRead,
    block: &Block,
    fees: Option<&BlockFees>,
    out: &mut BlockChanges,
) -> Result<Option<BlockFees>, FoldError> {
    match kind {
        IndexKind::UtxoSet => {
            let parent = UtxoSetReader::new(parent);
            return Ok(Some(zingod_index_utxo_set::fold(&parent, block, out)?));
        }
        IndexKind::CompactBlock => {
            let parent = CompactBlockReader::new(parent);
            let fees = fees.expect("compact-block folds after utxo-set's fees");
            zingod_index_compact_block::fold(&parent, block, fees, out);
        }
        IndexKind::BlockHash => {
            let parent = BlockHashReader::new(parent);
            zingod_internal_block_hash_to_height::fold(&parent, block, out);
        }
        IndexKind::TreeState => {
            let parent = TreeStateReader::new(parent);
            zingod_index_tree_state::fold(&parent, block, out)?;
        }
        IndexKind::TransparentAddress => {
            let parent = TransparentAddressReader::new(parent);
            zingod_index_transparent_address::fold(&parent, block, out);
        }
        IndexKind::TxidLocation => {
            let parent = TxidLocationReader::new(parent);
            zingod_internal_txid_location::fold(&parent, block, out);
        }
        #[cfg(feature = "lcp-v2")]
        IndexKind::CompactBlockV2 => {
            panic!("lcp-v2 folds with tree-state's nodes: `fold_compact_block_v2`")
        }
        #[cfg(feature = "verification")]
        IndexKind::VerificationV2 => {
            panic!("verification-v2 folds with tree-state's roots: `fold_verification_v2`")
        }
    }
    Ok(None)
}

/// A writer's `run`, unstarted: given its finalized stream, follows it through `Shutdown`
pub(crate) type WriterRun = Box<dyn FnOnce(Subscription<Block>) -> RunFuture + Send>;
type RunFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

pub(crate) fn boxed<F: Future<Output = ()> + Send + 'static>(run: F) -> RunFuture {
    Box::pin(run)
}

/// utxo-set's fees → compact-block's writer (one pairing per daemon)
pub struct FeeWiring {
    sink: Option<FeeSink>,
    compact_block: Option<Subscription<BlockFees>>,
    #[cfg(feature = "lcp-v2")]
    pub(crate) v2: crate::compact_block_v2::V2Wiring,
}

impl FeeWiring {
    /// `compact_block` = its fee queue's bytes (`None` = compact-block off: fees reach no one)
    pub fn new(compact_block: Option<NonZeroUsize>) -> Self {
        let mut sink = FeeSink::new();
        let name = IndexKind::CompactBlock.name();
        let compact_block = compact_block.map(|queue| sink.subscribe(name, queue));
        Self {
            sink: Some(sink),
            compact_block,
            #[cfg(feature = "lcp-v2")]
            v2: crate::compact_block_v2::V2Wiring::default(),
        }
    }

    /// compact-block-v2 on: fees + tree-state's nodes to it, `queue` bytes per input
    ///
    /// - panics: after utxo-set's writer took the fee sink
    #[cfg(feature = "lcp-v2")]
    pub fn compact_block_v2(&mut self, queue: NonZeroUsize) {
        let fees = self.sink.as_mut().expect("lcp-v2 subscribed before utxo-set's writer");
        self.v2 = crate::compact_block_v2::V2Wiring::subscribed(fees, queue);
    }
}

/// `kind`'s writer over `store` (opened with [`schema`]): its handle, its `run`
///
/// - panics: utxo-set or compact-block wired twice off one `fees`
pub fn writer<S>(
    kind: IndexKind,
    store: S,
    fees: &mut FeeWiring,
) -> (IndexHandle<S::View>, WriterRun)
where
    S: Store<View: SequenceRead + MapRead> + Send + 'static,
{
    match kind {
        IndexKind::UtxoSet => {
            let (writer, sink) = (UtxoSetIndexWriter::new(store), fees.sink.take());
            let sink = sink.expect("one utxo-set per fee wiring");
            (writer.handle(), Box::new(move |blocks| boxed(writer.run(blocks, sink))))
        }
        IndexKind::CompactBlock => {
            let (writer, fees) = (CompactBlockIndexWriter::new(store), fees.compact_block.take());
            let fees = fees.expect("one compact-block per fee wiring, subscribed");
            (writer.handle(), Box::new(move |blocks| boxed(writer.run(blocks, fees))))
        }
        IndexKind::BlockHash => {
            let writer = BlockHashIndexWriter::new(store);
            (writer.handle(), Box::new(move |blocks| boxed(writer.run(blocks))))
        }
        IndexKind::TreeState => {
            let writer = TreeStateIndexWriter::new(store);
            #[cfg(feature = "lcp-v2")]
            if let Some((sink, roots)) = fees.v2.take_tree_nodes() {
                let handle = writer.handle();
                return (
                    handle,
                    Box::new(move |blocks| boxed(writer.run_with_nodes(blocks, sink, roots))),
                );
            }
            (writer.handle(), Box::new(move |blocks| boxed(writer.run(blocks))))
        }
        #[cfg(feature = "lcp-v2")]
        IndexKind::CompactBlockV2 => crate::compact_block_v2::writer(store, fees),
        #[cfg(feature = "verification")]
        IndexKind::VerificationV2 => crate::verification_v2::writer(store, fees),
        IndexKind::TransparentAddress => {
            let writer = TransparentAddressIndexWriter::new(store);
            (writer.handle(), Box::new(move |blocks| boxed(writer.run(blocks))))
        }
        IndexKind::TxidLocation => {
            let writer = TxidLocationIndexWriter::new(store);
            (writer.handle(), Box::new(move |blocks| boxed(writer.run(blocks))))
        }
    }
}

impl<V: SequenceRead> Views<V> {
    pub fn compact_block(&self) -> Option<CompactBlockReader<OverlayView<V>>> {
        let view = self.view(IndexKind::CompactBlock)?;
        Some(CompactBlockReader::new(view))
    }

    pub fn tree_state(&self) -> Option<TreeStateReader<OverlayView<V>>> {
        Some(TreeStateReader::new(self.view(IndexKind::TreeState)?))
    }
}

impl<V: MapRead> Views<V> {
    pub fn block_hash(&self) -> Option<BlockHashReader<OverlayView<V>>> {
        Some(BlockHashReader::new(self.view(IndexKind::BlockHash)?))
    }

    pub fn txid_location(&self) -> Option<TxidLocationReader<OverlayView<V>>> {
        Some(TxidLocationReader::new(self.view(IndexKind::TxidLocation)?))
    }

    pub fn transparent_address(&self) -> Option<TransparentAddressReader<OverlayView<V>>> {
        let view = self.view(IndexKind::TransparentAddress)?;
        Some(TransparentAddressReader::new(view))
    }
}

impl<V: SequenceRead + MapRead> Views<V> {
    /// Fold parents + a peer quorum's prevouts (no route reads utxo-set)
    pub fn utxo_set(&self) -> Option<UtxoSetReader<OverlayView<V>>> {
        Some(UtxoSetReader::new(self.view(IndexKind::UtxoSet)?))
    }
}
