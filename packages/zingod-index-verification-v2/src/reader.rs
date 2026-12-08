//! Typed reads over any `SequenceRead` view (an `NfsPublication`'s layered view, the durable
//! store, a fold's parent alike)

use std::collections::BTreeSet;

use bytes::Bytes;
use primitive_types::U256;
use zcash_protocol::consensus::{BlockHeight, NetworkUpgrade, Parameters};
use zcash_protocol::local_consensus::LocalNetwork;
use zingod_consensus::history::{root, Epoch, Node};
use zingod_persistence::{SequenceRead, View};

use crate::auth::record_header;
use crate::history::{self, HistoryProof, LeafProof, ProofError};
use crate::{AUTH, AUTH_DATA_ROOTS, FILTER_HEADERS, HISTORY};

/// Records one [`VerificationReader::auth_range`] reads
const WINDOW_RECORDS: u32 = 256;

/// Ceiling on one range window's bytes (one chunk handed to the socket)
const WINDOW_BYTES: usize = 1 << 20;

#[derive(Clone)]
pub struct VerificationReader<V> {
    view: V,
}

impl<V: View> std::fmt::Debug for VerificationReader<V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VerificationReader").field("tip", &self.view.tip()).finish()
    }
}

impl<V: SequenceRead> VerificationReader<V> {
    pub fn new(view: V) -> Self {
        Self { view }
    }

    pub(crate) fn view(&self) -> &V {
        &self.view
    }

    /// Framed v2 `BlockAuth`, wire-ready (`None` = not held)
    pub fn block_auth(&self, at: BlockHeight) -> Option<Bytes> {
        self.view.sequence(AUTH).record(u64::from(at))
    }

    /// Framed `BlockAuth` records from `first` toward `last` (both inclusive, both held, either
    /// direction), walk order, + the last height reached
    ///
    /// - <= [`WINDOW_RECORDS`] read, cut to [`WINDOW_BYTES`] (always >= 1 record)
    pub fn auth_range(&self, first: BlockHeight, last: BlockHeight) -> (Vec<Bytes>, BlockHeight) {
        let descending = first > last;
        let far = match descending {
            false => (first + (WINDOW_RECORDS - 1)).min(last),
            true => first.saturating_sub(WINDOW_RECORDS - 1).max(last),
        };
        let (low, high) = (first.min(far), first.max(far));
        let mut records = self.view.sequence(AUTH).records(u64::from(low)..u64::from(high) + 1);
        if descending {
            records.reverse();
        }
        let mut bytes = 0;
        let within = |record: &&Bytes| {
            bytes += record.len();
            bytes <= WINDOW_BYTES
        };
        let kept = records.iter().take_while(within).count().max(1);
        records.truncate(kept);
        let walked = u32::try_from(kept - 1).expect("kept <= WINDOW_RECORDS");
        (records, if descending { first - walked } else { first + walked })
    }

    /// `header_h` for each height `low..=high` (both held), ascending
    pub fn filter_headers(&self, low: BlockHeight, high: BlockHeight) -> Vec<[u8; 32]> {
        let records =
            self.view.sequence(FILTER_HEADERS).records(u64::from(low)..u64::from(high) + 1);
        records.iter().map(|record| record[..].try_into().expect("32-byte records")).collect()
    }

    /// `header_h` of the block below `height` (all zeros below genesis)
    pub(crate) fn previous_filter_header(&self, height: BlockHeight) -> [u8; 32] {
        let Some(below) = u32::from(height).checked_sub(1) else { return [0; 32] };
        let record = self.view.sequence(FILTER_HEADERS).record(u64::from(below));
        let record =
            record.unwrap_or_else(|| panic!("verification_v2: no filter header at {below}"));
        record[..].try_into().expect("32-byte records")
    }

    /// Stored node of `epoch`'s tree: level `level`, last leaf `index` (panics: not held = corrupt)
    fn node_bytes(&self, epoch: &Epoch, level: u32, index: u64) -> Vec<u8> {
        let height = epoch.height(index);
        let record = self.view.sequence(HISTORY).record(u64::from(height));
        let node = record.as_deref().and_then(|record| history::record_node(record, level));
        node.unwrap_or_else(|| panic!("verification_v2: no level {level} node at {height}"))
            .to_vec()
    }

    pub(crate) fn node(&self, epoch: &Epoch, level: u32, index: u64) -> Node {
        let bytes = self.node_bytes(epoch, level, index);
        let node = epoch.decode(&bytes);
        node.unwrap_or_else(|| panic!("verification_v2: level {level} node {index} decodes"))
    }

    /// Tree the block at `tip` commits to: its epoch + leaf count (`None` = none: genesis, or
    /// the block below is below Heartwood)
    fn committed_tree(schedule: &LocalNetwork, tip: BlockHeight) -> Option<(Epoch, u64)> {
        let below = BlockHeight::from(u32::from(tip).checked_sub(1)?);
        let epoch = Epoch::at(schedule, below)?;
        Some((epoch, epoch.leaf(below) + 1))
    }

    /// `hashChainHistoryRoot` the block at `tip` commits to, off the held nodes (`None` = no tree)
    pub(crate) fn history_root(
        &self,
        schedule: &LocalNetwork,
        tip: BlockHeight,
    ) -> Option<[u8; 32]> {
        let (epoch, leaves) = Self::committed_tree(schedule, tip)?;
        root(history::peaks(leaves).map(|(level, index)| self.node(&epoch, level, index)))
    }

    /// Leaf whose work range holds `point` (work of the leaves before it <= `point` < that + its
    /// own), in `epoch`'s tree of `count` leaves (`None` = `point` >= the tree's total work)
    fn leaf_at_work(&self, epoch: &Epoch, count: u64, mut point: U256) -> Option<u64> {
        for (mut level, mut last) in history::peaks(count) {
            let work = self.node(epoch, level, last).work();
            if point >= work {
                point -= work;
                continue;
            }
            while level > 0 {
                level -= 1;
                let left = self.node(epoch, level, last - (1 << level)).work();
                match point >= left {
                    true => point -= left,
                    false => last -= 1 << level,
                }
            }
            return Some(last);
        }
        None
    }

    /// The tree the held block at `tip` commits to, proven for each of `leaves`, then the leaf
    /// at each of `work_points` (`nSubTreeTotalWork`'s encoding), each in request order
    ///
    /// - `auth_data_root` from NU5 (`hashBlockCommitments` = root ‖ it ‖ 32 zero bytes, hashed)
    /// - panics: `tip` not held
    pub fn history_proof(
        &self,
        schedule: &LocalNetwork,
        tip: BlockHeight,
        leaves: &[BlockHeight],
        work_points: &[[u8; 32]],
    ) -> Result<HistoryProof, ProofError> {
        let (epoch, count) =
            Self::committed_tree(schedule, tip).ok_or(ProofError::NoTree { tip })?;
        let header = |at: BlockHeight| {
            let record = self.block_auth(at);
            let header = record.as_deref().and_then(record_header).map(<[u8]>::to_vec);
            header.unwrap_or_else(|| panic!("verification_v2: no header at held {at}"))
        };
        let auth_data_root = |at: BlockHeight| {
            schedule.is_nu_active(NetworkUpgrade::Nu5, at).then(|| {
                let record = self.view.sequence(AUTH_DATA_ROOTS).record(u64::from(at));
                let record =
                    record.unwrap_or_else(|| panic!("verification_v2: no auth root at {at}"));
                record[..].try_into().expect("32-byte records")
            })
        };
        let by_height = leaves.iter().map(|&height| match height < epoch.start || height >= tip {
            true => Err(ProofError::NotALeaf { leaf: height, tip, first: epoch.start }),
            false => Ok(epoch.leaf(height)),
        });
        let by_work = work_points.iter().map(|point| {
            let point = U256::from_little_endian(point);
            self.leaf_at_work(&epoch, count, point).ok_or(ProofError::PastTotalWork { tip })
        });
        let proven: Vec<u64> = by_height.chain(by_work).collect::<Result<_, _>>()?;
        let siblings: BTreeSet<(u32, u64)> =
            proven.iter().flat_map(|&index| history::path(index, count)).collect();
        let node = |(level, at): (u32, u64)| self.node_bytes(&epoch, level, at);
        let leaf = |&index: &u64| {
            let height = epoch.height(index);
            LeafProof {
                height,
                header: header(height),
                node: node((0, index)),
                auth_data_root: auth_data_root(height),
            }
        };
        Ok(HistoryProof {
            tip_header: header(tip),
            auth_data_root: auth_data_root(tip),
            peaks: history::peaks(count).map(node).collect(),
            leaves: proven.iter().map(leaf).collect(),
            nodes: siblings.into_iter().map(node).collect(),
        })
    }
}
