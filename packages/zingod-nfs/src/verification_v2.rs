//! verification-v2's wiring (feature `verification`): its input, writer, fold, reader
//!
//! - input: tree-state's nodes with each tree's root (roots asked for only with it subscribed)

use std::num::NonZeroUsize;

use zcash_protocol::local_consensus::LocalNetwork;
use zingod_index_tree_state::TreeStateReader;
use zingod_index_verification_v2::{VerificationIndexWriter, VerificationReader};
use zingod_persistence::{BlockChanges, MapRead, Overlay, OverlayView, SequenceRead, Store};
use zingod_primitives::types::{Block, BlockTreeNodes};
use zingod_sync::{IndexHandle, IndexKind, Subscription};

use crate::indexes::{boxed, FeeWiring, FoldError, WriterRun};
use crate::publish::Views;

/// Its writer's inputs: tree-state's rooted nodes, the chain's schedule
pub(crate) type Feed = (Subscription<BlockTreeNodes>, LocalNetwork);

impl FeeWiring {
    /// verification-v2 on: tree-state's nodes to it too, each with its trees' roots
    ///
    /// - panics: compact-block-v2 not subscribed first, or after tree-state's writer took the sink
    pub fn verification_v2(&mut self, queue: NonZeroUsize, schedule: LocalNetwork) {
        let nodes = self.v2.rooted_nodes(IndexKind::VerificationV2.name(), queue);
        self.v2.verification = Some((nodes, schedule));
    }
}

/// panics: verification-v2 not subscribed ([`FeeWiring::verification_v2`]) or wired twice
pub(crate) fn writer<S>(store: S, fees: &mut FeeWiring) -> (IndexHandle<S::View>, WriterRun)
where
    S: Store<View: SequenceRead + MapRead> + Send + 'static,
{
    let feed = fees.v2.verification.take().expect("one verification-v2 per wiring, subscribed");
    let (nodes, schedule) = feed;
    let writer = VerificationIndexWriter::new(store, schedule);
    (writer.handle(), Box::new(move |blocks| boxed(writer.run(blocks, nodes))))
}

/// verification-v2's own fold of `block` onto `parent` into `out` (`nodes` with their roots)
pub fn fold_verification_v2(
    parent: impl SequenceRead,
    schedule: &LocalNetwork,
    block: &Block,
    nodes: &BlockTreeNodes,
    out: &mut BlockChanges,
) -> Result<(), FoldError> {
    let parent = VerificationReader::new(parent);
    Ok(zingod_index_verification_v2::fold(&parent, schedule, block, nodes, out)?)
}

/// [`fold_verification_v2`] at one [`fold_block`](crate::fold::fold_block) step: `view` =
/// verification-v2's own under `parent`
///
/// - `tree_state` + `nodes` = tree-state's fold of `block`, `None` (durable at `block`) = read back
/// - roots: off tree-state as of `block`, either way
/// - panics: tree-state disabled, `parent` never [`scheduled`](Views::scheduled)
pub(crate) fn fold_at<V: SequenceRead>(
    parent: &Views<V>,
    tree_state: Option<&Overlay>,
    block: &Block,
    nodes: Option<BlockTreeNodes>,
    view: OverlayView<V>,
    out: &mut BlockChanges,
) -> Result<(), FoldError> {
    let below = parent.view(IndexKind::TreeState).expect("a v2 index folds with tree-state");
    let tree_state = TreeStateReader::new(match tree_state {
        Some(layer) => OverlayView::new(below.durable().clone(), layer.clone()),
        None => below,
    });
    let mut nodes = nodes.unwrap_or_else(|| tree_state.block_tree_nodes(block));
    nodes.roots = Some(tree_state.tree_roots(nodes.height, None).1);
    fold_verification_v2(view, &parent.schedule(), block, &nodes, out)
}

impl<V: SequenceRead> Views<V> {
    pub fn verification_v2(&self) -> Option<VerificationReader<OverlayView<V>>> {
        Some(VerificationReader::new(self.view(IndexKind::VerificationV2)?))
    }
}
