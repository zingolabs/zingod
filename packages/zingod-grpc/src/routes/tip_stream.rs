//! `StreamTip`: the feeder (each publish → the [`TipLog`], one validator fetch + one encode per
//! block) and the handler (a stream = [`TipLog::join`], then its cursor)

use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt as _, TryStreamExt as _};
use http::Response;
use tonic::{body::Body, Status};
use tracing::{debug, Instrument as _, Span};
use zcash_protocol::consensus::{pow_target_spacing, BlockHeight};
use zcash_protocol::BlockHash;
use zingod_chainview::MempoolEntry;
use zingod_grpc_snapshot::GrpcSnapshots;
use zingod_index_compact_block_v2::{encode_transaction, CompactBlockV2Reader};
use zingod_persistence::{OverlayView, PinnedView};
use zingod_primitives::types::BlockRef;
use zingod_proto::proto::lightclient_v2 as v2;
use zingod_proto::proto::lightclient_v2::stream_tip_response::Event;
use zingod_source::ChainDataSource;
use zingod_sync::IndexKind;
use zingod_traffic::TrafficBalancer;

use super::v2::{block_height, full_block};
use crate::read_pool::ReadPool;
use crate::tip_log::{framed, tip_log, TipBlock, TipLog, TipWriter};
use crate::wire;

/// Quiet stretch after which every stream is sent `tip` (draft ZIP "Tip stream")
pub(super) const TIP_INTERVAL: Duration = Duration::from_secs(30);

/// Least reach an operator may set: 100 blocks (draft ZIP "Tip stream": a `from` 100 below the
/// tip accepted)
pub const MIN_TIP_STREAM_DEPTH: Duration = Duration::from_secs(100 * 75);

/// `[serve] tip_stream_depth_secs` default
pub const DEFAULT_TIP_STREAM_DEPTH: Duration = Duration::from_secs(4 * 60 * 60);

/// Blocks fetched at once while a whole window fills
const FILL_FETCHES: usize = 8;

/// A `StreamTip`'s `from` (missing, or its hash not 32 bytes = `INVALID_ARGUMENT`)
pub(crate) fn from(request: v2::StreamTipRequest) -> Result<(BlockHeight, BlockHash), Status> {
    let from = request.from.ok_or_else(|| Status::invalid_argument(""))?;
    let hash = from.hash.try_into().map_err(|_| Status::invalid_argument(""))?;
    Ok((block_height(from.height), BlockHash(hash)))
}

/// `StreamTip`: every served block after `from`, the mempool, then the log as it grows (`from`
/// refused as [`TipLog::join`] refuses it, before any event)
pub(crate) async fn stream_tip(
    log: &Arc<TipLog>,
    from: (BlockHeight, BlockHash),
) -> Result<Response<Body>, Status> {
    let (opening, cursor) = log.join(from).await?;
    let events = futures::stream::unfold(cursor, |mut cursor| async move {
        let event = cursor.next().await?;
        Some((event, cursor))
    });
    Ok(wire::streaming(futures::stream::iter(opening.into_iter().map(Ok)).chain(events)))
}

/// What the feeder reads each publish
pub(crate) struct TipSources<S, V> {
    pub(crate) snapshots: GrpcSnapshots<V>,
    pub(crate) validators: TrafficBalancer<S>,
    pub(crate) reads: ReadPool,
}

/// `fed` = (v2 top, served tip) the log's chain was last followed to
struct Feeder<S, V> {
    sources: TipSources<S, V>,
    depth: Duration,
    writer: TipWriter,
    fed: Option<(BlockHeight, BlockRef)>,
}

/// A log fed from here until `sources.snapshots`' publisher stops (`depth` = reach, as time at
/// the target block spacing)
pub(crate) fn spawn<S: ChainDataSource, V: PinnedView>(
    sources: TipSources<S, V>,
    depth: Duration,
) -> Arc<TipLog> {
    let (log, writer) = tip_log(TIP_INTERVAL);
    let feeder = Feeder { sources, depth, writer, fed: None };
    tokio::spawn(feeder.run().instrument(Span::current()));
    log
}

impl<S: ChainDataSource, V: PinnedView> Feeder<S, V> {
    async fn run(mut self) {
        let mut published = self.sources.snapshots.published();
        loop {
            // seen before the pass: a publish during it starts the next
            published.borrow_and_update();
            if let Err(status) = self.advance().await {
                debug!(code = ?status.code(), "Tip stream: block not fed, retried next publish");
            }
            if published.changed().await.is_err() {
                return;
            }
        }
    }

    /// The latest publish into the log: the chain when the served tip moved, then the mempool
    /// (departures only once the served tip is the best: behind it a tx gone from the listing
    /// may be in the next block)
    async fn advance(&mut self) -> Result<(), Status> {
        let snapshot = self.sources.snapshots.load();
        let Ok(served) = snapshot.served() else { return Ok(()) };
        let Some(reader) = served.views().compact_block_v2() else { return Ok(()) };
        let through = served.answers_through(IndexKind::CompactBlockV2);
        let now = (through, served.tip());
        if self.fed != Some(now) {
            let spacing = pow_target_spacing(&served.params().schedule, through);
            let depth = self.depth.as_secs() / spacing.as_secs().max(1);
            self.follow(&reader, through, u32::try_from(depth).unwrap_or(u32::MAX)).await?;
            self.fed = Some(now);
        }
        let Ok(mempool) = snapshot.mempool() else { return Ok(()) };
        let tips = snapshot.tips();
        let in_step = tips.served.is_some() && tips.served == tips.best;
        self.writer.mempool(mempool.entries(), in_step, mempool_add);
        Ok(())
    }

    /// Log's chain → the served chain through `through`
    ///
    /// - some of it still served: `rollback` past the rest, then each new block
    /// - none of it (startup, a reorg past reach): the `depth` blocks below `through`, whole
    async fn follow(
        &mut self,
        reader: &CompactBlockV2Reader<OverlayView<V>>,
        through: BlockHeight,
        depth: u32,
    ) -> Result<(), Status> {
        let held = self.writer.held();
        let floor = BlockHeight::from(u32::from(through).saturating_sub(depth));
        let (probe, holding) = (reader.clone(), held.len());
        let on_chain = move || {
            let served = |(height, hash): &(BlockHeight, BlockHash)| {
                *height <= through && probe.block_hash(*height) == Some(*hash)
            };
            (held.iter().rposition(served).map_or(0, |at| at + 1), probe.block_hash(floor))
        };
        let (kept, base) = self.sources.reads.read(on_chain).await?;
        let sources = &self.sources;
        let block = |height: u32| block(sources, reader, BlockHeight::from(height));
        if kept == 0 {
            let base = base.expect("v2 view holds 0..=answers_through");
            let window = u32::from(floor) + 1..=u32::from(through);
            let blocks = futures::stream::iter(window).map(block).buffered(FILL_FETCHES);
            let blocks = blocks.try_collect().await?;
            self.writer.restart((floor, base), blocks);
            return Ok(());
        }
        if kept < holding {
            self.writer.roll_back(kept);
        }
        let next = u32::from(self.writer.held()[kept - 1].0) + 1;
        let depth = usize::try_from(depth).expect("u32 fits usize");
        for height in next..=u32::from(through) {
            let block = block(height).await?;
            self.writer.extend(block, depth);
        }
        Ok(())
    }
}

/// Served block at `height`: its record + a member's bytes, framed
async fn block<S: ChainDataSource, V: PinnedView>(
    sources: &TipSources<S, V>,
    reader: &CompactBlockV2Reader<OverlayView<V>>,
    height: BlockHeight,
) -> Result<TipBlock, Status> {
    let probe = reader.clone();
    let stored = move || probe.block(height).zip(probe.block_hash(height));
    let (record, hash) =
        sources.reads.read(stored).await?.expect("v2 view holds 0..=answers_through");
    let (frame, txids) = full_block(&sources.validators, &sources.reads, record, hash).await?;
    Ok(TipBlock { at: (height, hash), frame, txids })
}

/// Framed `mempool_add` (`None` = bytes the chain view admitted that do not decode in full)
fn mempool_add(entry: &MempoolEntry) -> Option<bytes::Bytes> {
    let (tx, full) = zingod_source::decode_full_transaction(&entry.raw).ok()?;
    let fee = entry.fee.and_then(|fee| u32::try_from(fee.into_u64()).ok()).unwrap_or(0);
    Some(framed(Event::MempoolAdd(encode_transaction(0, &tx, &full, fee))))
}
