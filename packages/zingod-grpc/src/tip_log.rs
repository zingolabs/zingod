//! `StreamTip`'s source (draft ZIP "Tip stream"): one log of framed events, a stream = a cursor
//!
//! ```text
//!  TipWriter ─▶ restart · roll_back · extend · mempool ─┐
//!  `heartbeat` with no write ─▶ tip ────────────────────┤
//!                                                       ▼
//!    Log { chain: served blocks in reach,  pooled: mempool announced,  events: [..] }
//!  join(from) ─▶ chain after `from` ─▶ pooled (one buffer) ─▶ TipCursor: events[seq..]
//! ```
//!
//! - event framed once, shared by refcount (>= 16 KiB uncopied through `Coalesced`)
//! - per stream: one cursor; per event: one read lock + one `Bytes` clone

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::{Arc, OnceLock, RwLock, RwLockReadGuard};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::watch;
use tokio::time::Instant;
use tonic::Status;
use zcash_protocol::consensus::BlockHeight;
use zcash_protocol::{BlockHash, TxId};
use zingod_chainview::MempoolEntry;
use zingod_proto::proto::lightclient_v2 as v2;
use zingod_proto::proto::lightclient_v2::stream_tip_response::Event;

use crate::wire;

type BlockAt = (BlockHeight, BlockHash);
type TxKey = [u8; 32];

/// One framed `StreamTipResponse`
pub(crate) fn framed(event: Event) -> Bytes {
    wire::frame(&v2::StreamTipResponse { event: Some(event) })
}

fn block_id((height, hash): BlockAt) -> v2::BlockId {
    v2::BlockId { height: u64::from(height), hash: hash.0.to_vec() }
}

/// Served block as the log takes it: `frame` = its framed `block` event
pub(crate) struct TipBlock {
    pub(crate) at: BlockAt,
    pub(crate) frame: Bytes,
    pub(crate) txids: Vec<TxId>,
}

/// `next` = seq of the first event after this block's own
struct Held {
    block: TipBlock,
    next: u64,
}

/// - `chain` = contiguous heights, oldest first; its front = the lowest `from` (frame unsent);
///   empty = never started
/// - `mined` = `chain`'s txids (the mempool listing lags a block: never announced)
/// - `pooled` = mempool as announced, txid order; `opening` = its frames joined, per change
/// - `events[i]` = seq `first + i`; a cursor below `first` = out of reach
struct Log {
    chain: VecDeque<Held>,
    mined: HashSet<TxId>,
    pooled: BTreeMap<TxKey, Bytes>,
    opening: OnceLock<Bytes>,
    events: VecDeque<Bytes>,
    first: u64,
    last_write: Instant,
    closed: bool,
}

impl Log {
    fn end(&self) -> u64 {
        self.first + u64::try_from(self.events.len()).expect("usize = u64 (64-bit targets only)")
    }

    /// `block` onto the chain (its txids leave `pooled` unannounced: mined, not removed)
    fn hold(&mut self, block: TipBlock) {
        let before = self.pooled.len();
        block.txids.iter().for_each(|txid| _ = self.pooled.remove(txid.as_ref()));
        if self.pooled.len() != before {
            self.opening = OnceLock::new();
        }
        self.mined.extend(&block.txids);
        self.chain.push_back(Held { block, next: self.end() });
    }

    fn release(&mut self, gone: Vec<Held>) {
        let txids = gone.iter().flat_map(|held| &held.block.txids);
        txids.for_each(|txid| _ = self.mined.remove(txid));
    }

    /// Blocks after `from`, then the mempool, + the seq of what follows
    fn join(&self, (height, hash): BlockAt) -> Result<(Vec<Bytes>, u64), Status> {
        let reach = self.chain.front().zip(self.chain.back());
        let (front, top) = reach.map(|(front, top)| (front.block.at.0, top.block.at.0)).unzip();
        if Some(height) < front || Some(height) > top {
            return Err(Status::out_of_range(""));
        }
        let index = u32::from(height) - front.map_or(0, u32::from);
        let index = usize::try_from(index).expect("u32 fits usize");
        if self.chain[index].block.at.1 != hash {
            return Err(Status::not_found(""));
        }
        let joined = || self.pooled.values().flat_map(|frame| frame.iter().copied()).collect();
        let opening = self.opening.get_or_init(|| Bytes::from_iter::<Vec<u8>>(joined())).clone();
        let blocks = self.chain.range(index + 1..).map(|held| held.block.frame.clone());
        Ok((blocks.chain((!opening.is_empty()).then_some(opening)).collect(), self.end()))
    }
}

/// Every `StreamTip`'s source (`wake` = once per write)
pub(crate) struct TipLog {
    log: RwLock<Log>,
    wake: watch::Sender<()>,
}

/// One log + its one writer; `tip` appended by itself after `heartbeat` with no write
pub(crate) fn tip_log(heartbeat: Duration) -> (Arc<TipLog>, TipWriter) {
    let log = Log {
        chain: VecDeque::new(),
        mined: HashSet::new(),
        pooled: BTreeMap::new(),
        opening: OnceLock::new(),
        events: VecDeque::new(),
        first: 0,
        last_write: Instant::now(),
        closed: false,
    };
    let log = Arc::new(TipLog { log: RwLock::new(log), wake: watch::Sender::new(()) });
    tokio::spawn(Arc::clone(&log).beat(heartbeat));
    (Arc::clone(&log), TipWriter(log))
}

impl TipLog {
    fn read(&self) -> RwLockReadGuard<'_, Log> {
        self.log.read().expect("tip log lock poisoned")
    }

    /// One write: the quiet stretch restarted, every stream woken
    fn write<T>(&self, write: impl FnOnce(&mut Log) -> T) -> T {
        let written = {
            let mut log = self.log.write().expect("tip log lock poisoned");
            log.last_write = Instant::now();
            write(&mut log)
        };
        self.wake.send_replace(());
        written
    }

    /// `tip` = the top held block, each `heartbeat` no write fills (until the writer drops)
    async fn beat(self: Arc<Self>, heartbeat: Duration) {
        loop {
            let (due, closed) = {
                let log = self.read();
                (log.last_write + heartbeat, log.closed)
            };
            if closed {
                return;
            }
            tokio::time::sleep_until(due).await;
            if self.read().last_write + heartbeat > Instant::now() {
                continue;
            }
            self.write(|log| {
                let top = log.chain.back().map(|held| held.block.at);
                log.events.extend(top.map(|top| framed(Event::Tip(block_id(top)))));
            });
        }
    }

    /// What a stream from `from` opens with (the blocks after it, then the mempool as one
    /// buffer) + its cursor
    ///
    /// - waits out the first fill
    /// - above the top or below reach = `OUT_OF_RANGE`; another hash at its height = `NOT_FOUND`
    /// - the writer gone = `UNAVAILABLE`
    pub(crate) async fn join(
        self: &Arc<Self>,
        from: BlockAt,
    ) -> Result<(Vec<Bytes>, TipCursor), Status> {
        let mut woken = self.wake.subscribe();
        loop {
            {
                let log = self.read();
                if log.closed {
                    return Err(Status::unavailable(""));
                }
                if !log.chain.is_empty() {
                    let (opening, seq) = log.join(from)?;
                    return Ok((opening, TipCursor { log: Arc::clone(self), woken, seq }));
                }
            }
            woken.changed().await.map_err(|_| Status::unavailable(""))?;
        }
    }
}

/// One stream past its opening
pub(crate) struct TipCursor {
    log: Arc<TipLog>,
    woken: watch::Receiver<()>,
    seq: u64,
}

impl TipCursor {
    /// Next event, shared bytes (cancel-safe: `seq` moves only with an event returned)
    ///
    /// - `None` = the writer stopped
    /// - `OUT_OF_RANGE` = fell out of reach, or a reorg past it (reconnect from a block held)
    pub(crate) async fn next(&mut self) -> Option<Result<Bytes, Status>> {
        loop {
            self.woken.borrow_and_update();
            {
                let log = self.log.read();
                let Some(index) = self.seq.checked_sub(log.first) else {
                    return Some(Err(Status::out_of_range("")));
                };
                let index = usize::try_from(index).expect("usize = u64 (64-bit targets only)");
                if let Some(event) = log.events.get(index) {
                    self.seq += 1;
                    return Some(Ok(event.clone()));
                }
                if log.closed {
                    return None;
                }
            }
            self.woken.changed().await.ok()?;
        }
    }
}

/// The log's one writer (dropped = every stream ends)
pub(crate) struct TipWriter(Arc<TipLog>);

impl Drop for TipWriter {
    fn drop(&mut self) {
        self.0.write(|log| log.closed = true);
    }
}

impl TipWriter {
    /// Each held block, oldest first
    pub(crate) fn held(&self) -> Vec<BlockAt> {
        self.0.read().chain.iter().map(|held| held.block.at).collect()
    }

    /// Whole window at once (startup, or a reorg past reach): `blocks` above `base`, no event,
    /// every open cursor out of reach
    pub(crate) fn restart(&mut self, base: BlockAt, blocks: Vec<TipBlock>) {
        self.0.write(|log| {
            log.first = log.end() + 1;
            log.events.clear();
            log.chain.clear();
            log.mined.clear();
            let base = TipBlock { at: base, frame: Bytes::new(), txids: Vec::new() };
            std::iter::once(base).chain(blocks).for_each(|block| log.hold(block));
        });
    }

    /// `held()[kept..]` left the served chain → `rollback` to `held()[kept - 1]`
    pub(crate) fn roll_back(&mut self, kept: usize) {
        self.0.write(|log| {
            let orphaned = log.chain.drain(kept..).collect();
            log.release(orphaned);
            let top = log.chain.back().expect("kept >= 1").block.at;
            log.events.push_back(framed(Event::Rollback(block_id(top))));
        });
    }

    /// Next served block; at most `depth` blocks stay above the front, events before the
    /// front's own dropped
    pub(crate) fn extend(&mut self, block: TipBlock, depth: usize) {
        self.0.write(|log| {
            log.events.push_back(block.frame.clone());
            log.hold(block);
            let over = log.chain.len().saturating_sub(depth + 1);
            let gone = log.chain.drain(..over).collect();
            log.release(gone);
            let keep = log.chain.front().expect("just held").next;
            while log.first < keep {
                log.events.pop_front();
                log.first += 1;
            }
        });
    }

    /// The servable mempool now: `mempool_add` per tx neither announced nor held in a block
    /// (`frame` once each, `None` = skipped), then `mempool_remove` per tx gone iff `departures`
    /// (each in txid order)
    pub(crate) fn mempool(
        &mut self,
        listed: impl Iterator<Item = MempoolEntry>,
        departures: bool,
        frame: impl Fn(&MempoolEntry) -> Option<Bytes>,
    ) {
        let listed: BTreeMap<TxKey, MempoolEntry> =
            listed.map(|entry| (*entry.txid.as_ref(), entry)).collect();
        // framed under the read lock (one writer: nothing moves before the write)
        let (adds, removes) = {
            let log = self.0.read();
            let fresh = |(txid, entry): (&TxKey, &MempoolEntry)| {
                let known = log.pooled.contains_key(txid) || log.mined.contains(&entry.txid);
                (!known).then(|| frame(entry)).flatten().map(|frame| (*txid, frame))
            };
            let adds: Vec<(TxKey, Bytes)> = listed.iter().filter_map(fresh).collect();
            let gone = log.pooled.keys().filter(|txid| departures && !listed.contains_key(*txid));
            (adds, gone.copied().collect::<Vec<TxKey>>())
        };
        if adds.is_empty() && removes.is_empty() {
            return;
        }
        self.0.write(|log| {
            for (txid, frame) in adds {
                log.events.push_back(frame.clone());
                log.pooled.insert(txid, frame);
            }
            for txid in removes {
                log.pooled.remove(&txid);
                log.events.push_back(framed(Event::MempoolRemove(txid.to_vec())));
            }
            log.opening = OnceLock::new();
        });
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use futures::FutureExt as _;
    use tonic::Code;
    use zcash_protocol::consensus::BlockHeight;
    use zcash_protocol::{BlockHash, TxId};
    use zingod_chainview::{MempoolEntry, Projection};
    use zingod_proto::proto::lightclient_v2 as v2;
    use zingod_proto::proto::lightclient_v2::stream_tip_response::Event;

    use super::{framed, tip_log, TipBlock};
    use crate::testing::decode_frames;

    /// One log, 2 blocks of reach, a 30 s heartbeat, from base 10 (hash byte = the branch):
    /// - before the first fill a join waits; after it: the blocks after `from`, no event replayed
    /// - `from` below reach or above the top = `OUT_OF_RANGE`, another branch's = `NOT_FOUND`
    /// - mempool: txs new to the log announced in txid order, never one a held block mined; a
    ///   joiner's mempool = one buffer shared by every joiner; departures only when asked
    /// - a block mining an announced tx: no removal, gone from the next joiner's mempool
    /// - reorg: `rollback` to the last block kept, then the new branch
    /// - 30 s with no write: `tip` = the top
    /// - a cursor the log trimmed past, or open across a restart = `OUT_OF_RANGE`
    /// - the writer dropped: cursors end, joins `UNAVAILABLE`
    #[tokio::test(start_paused = true)]
    async fn every_stream_reads_one_log_from_its_own_block() {
        let at = |height: u32, branch: u8| (BlockHeight::from(height), BlockHash([branch; 32]));
        let txid = |seed: u8| TxId::from_bytes([seed; 32]);
        let block_event = |height: u32, branch: u8| {
            let hash = vec![branch; 32];
            framed(Event::Block(v2::Block {
                height: u64::from(height),
                hash,
                ..Default::default()
            }))
        };
        let block = |height: u32, branch: u8, mines: &[u8]| TipBlock {
            at: at(height, branch),
            frame: block_event(height, branch),
            txids: mines.iter().copied().map(txid).collect(),
        };
        let listed = |seeds: &[u8]| {
            let entry = |seed: &u8| MempoolEntry {
                txid: txid(*seed),
                raw: Bytes::from(vec![*seed]),
                fee: None,
                projection: Projection::default(),
            };
            seeds.iter().map(entry).collect::<Vec<_>>().into_iter()
        };
        let add = |entry: &MempoolEntry| {
            let tx = v2::Transaction { txid: entry.txid.as_ref().to_vec(), ..Default::default() };
            Some(framed(Event::MempoolAdd(tx)))
        };
        // event as asserted: (kind, height or tx seed, branch)
        let seen = |frames: &[Bytes]| -> Vec<(&'static str, u64, u8)> {
            let events = decode_frames::<v2::StreamTipResponse>(&frames.concat());
            let seen = |event: v2::StreamTipResponse| match event.event.expect("event set") {
                Event::Block(block) => ("block", block.height, block.hash[0]),
                Event::Rollback(id) => ("rollback", id.height, id.hash[0]),
                Event::Tip(id) => ("tip", id.height, id.hash[0]),
                Event::MempoolAdd(tx) => ("add", u64::from(tx.txid[0]), 0),
                Event::MempoolRemove(txid) => ("remove", u64::from(txid[0]), 0),
            };
            events.into_iter().map(seen).collect()
        };
        let code = |refused: Result<_, tonic::Status>| {
            refused.map(|_: (Vec<Bytes>, _)| ()).map_err(|s| s.code())
        };
        let (log, mut writer) = tip_log(std::time::Duration::from_secs(30));

        assert!(log.join(at(10, 0)).now_or_never().is_none(), "nothing fed: a join waits");
        writer.restart(at(10, 0), vec![block(11, 0, &[1]), block(12, 0, &[])]);
        let (opening, mut early) = log.join(at(10, 0)).await.expect("from the base");
        assert_eq!(seen(&opening), [("block", 11, 0), ("block", 12, 0)], "from 10: 11, 12");
        let (_, mut idle) = log.join(at(12, 0)).await.expect("from the top");
        #[rustfmt::skip]
        let refusals = [
            ("below reach",    at(9, 0),  Code::OutOfRange),
            ("above the top",  at(13, 0), Code::OutOfRange),
            ("another branch", at(11, 7), Code::NotFound),
        ];
        for (case, from, refused) in refusals {
            assert_eq!(code(log.join(from).await), Err(refused), "{case}");
        }

        writer.mempool(listed(&[3, 2, 1]), true, add);
        let next = [early.next().await, early.next().await].map(|event| event.expect("open"));
        let arrivals = next.map(|event| event.expect("in reach"));
        assert_eq!(seen(&arrivals), [("add", 2, 0), ("add", 3, 0)], "tx 1 mined in 11: unsent");
        let (first, _) = log.join(at(12, 0)).await.expect("joins");
        let (second, _) = log.join(at(12, 0)).await.expect("joins");
        assert_eq!(
            seen(&first),
            [("add", 2, 0), ("add", 3, 0)],
            "a joiner at the top: the mempool"
        );
        assert_eq!(first[0].as_ptr(), second[0].as_ptr(), "one mempool buffer, every joiner");

        writer.extend(block(13, 0, &[2]), 2);
        writer.mempool(listed(&[]), false, add);
        writer.mempool(listed(&[]), true, add);
        writer.roll_back(2);
        writer.extend(block(13, 1, &[]), 2);
        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
        let mut followed = Vec::new();
        for _ in 0..5 {
            followed.push(early.next().await.expect("open").expect("in reach"));
        }
        #[rustfmt::skip]
        let expected = [
            ("block", 13, 0), ("remove", 3, 0), ("rollback", 12, 0), ("block", 13, 1), ("tip", 13, 1),
        ];
        assert_eq!(
            seen(&followed),
            expected,
            "13 mines tx 2 (no removal), tx 3 leaves, reorg, tip"
        );
        assert_eq!(
            code(log.join(at(10, 0)).await),
            Err(Code::OutOfRange),
            "10 trimmed out of reach"
        );
        let (rejoined, mut live) = log.join(at(11, 0)).await.expect("the new front");
        assert_eq!(seen(&rejoined), [("block", 12, 0), ("block", 13, 1)], "the chain, no rollback");
        assert_eq!(followed[3].as_ptr(), rejoined[1].as_ptr(), "13': one buffer, tail + joiner");

        writer.extend(block(14, 1, &[]), 2);
        writer.extend(block(15, 1, &[]), 2);
        let trimmed = idle.next().await.expect("open").map_err(|status| status.code());
        assert_eq!(trimmed, Err(Code::OutOfRange), "a cursor 3 blocks behind 2 of reach");
        writer.restart(at(20, 2), vec![]);
        let restarted = live.next().await.expect("open").map_err(|status| status.code());
        assert_eq!(restarted, Err(Code::OutOfRange), "a cursor open across a restart");

        let (opening, mut last) = log.join(at(20, 2)).await.expect("the new base");
        assert_eq!(seen(&opening), [], "nothing above the base, an empty mempool");
        drop(writer);
        assert!(last.next().await.is_none(), "writer gone: the stream ends");
        assert_eq!(code(log.join(at(20, 2)).await), Err(Code::Unavailable), "writer gone: no join");
    }
}
