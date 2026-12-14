use zcash_protocol::consensus::{BlockHeight, BranchId};
use zcash_protocol::value::{ZatBalance, Zatoshis};
use zcash_protocol::{ShieldedPool, TxId};
use zcash_transparent::address::Script;
use zcash_transparent::bundle::{pq, OutPoint};

use super::{CompactCiphertext, EphemeralKey, NoteCommitment, Nullifier};

/// - `txid`: pre-v5 = SHA-256d of the bytes, v5+ = ZIP-244 id
/// - No position (slot = [`Block::transactions`](super::Block::transactions) order, mempool: none)
/// - `ironwood` = Orchard-shaped, own field (own tree, value balance, compact-block filter)
/// - `expiry_height` `None` = never expires, `branch` `None` = pre-v5 (no branch id embedded)
/// - `zip233_delta` = v7 `mValuePoolDeltas[6]` (ZIP 233, ≤ 0 = removed from circulation, 0 pre-v7)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transaction {
    pub txid: TxId,
    pub expiry_height: Option<BlockHeight>,
    pub branch: Option<BranchId>,
    pub transparent: TransparentData,
    pub sprout: SproutData,
    pub sapling: SaplingData,
    pub orchard: OrchardData,
    pub ironwood: OrchardData,
    pub zip233_delta: ZatBalance,
}

impl Transaction {
    /// Heap bytes held (allocation capacities, inline struct excluded)
    pub(crate) fn heap_size(&self) -> usize {
        fn slots<T>(items: &Vec<T>) -> usize {
            size_of::<T>() * items.capacity()
        }
        let transparent = &self.transparent;
        let script = |output: &TransparentOutput| match &output.lock {
            TransparentLock::Script(script) => script.0 .0.capacity(),
            TransparentLock::Pq(_) => 0,
        };
        let scripts: usize = transparent.outputs.iter().map(script).sum();
        slots(&transparent.inputs)
            + slots(&transparent.pq_inputs)
            + slots(&transparent.outputs)
            + scripts
            + slots(&self.sapling.spends)
            + slots(&self.sapling.outputs)
            + slots(&self.orchard.actions)
            + slots(&self.ironwood.actions)
    }

    /// Nullifiers revealed in `pool`, in order (sapling spends, orchard / ironwood actions)
    pub fn nullifiers(&self, pool: ShieldedPool) -> impl Iterator<Item = Nullifier> + '_ {
        self.per_pool(
            pool,
            &self.sapling.spends,
            |spend| spend.nullifier,
            |action| action.nullifier,
        )
    }

    /// Leaves appended to `pool`'s tree, in order (sapling `cmu`s, orchard / ironwood `cmx`s)
    pub fn note_commitments(
        &self,
        pool: ShieldedPool,
    ) -> impl Iterator<Item = NoteCommitment> + '_ {
        self.per_pool(pool, &self.sapling.outputs, |output| output.cmu, |action| action.cmx)
    }

    /// `sapling` items for Sapling, else `pool`'s actions, each mapped to `T`
    fn per_pool<'a, S, T: 'a>(
        &'a self,
        pool: ShieldedPool,
        sapling: &'a [S],
        from_sapling: fn(&S) -> T,
        from_action: fn(&OrchardAction) -> T,
    ) -> impl Iterator<Item = T> + 'a {
        let (sapling, actions) = match pool {
            ShieldedPool::Sapling => (sapling, &[][..]),
            ShieldedPool::Orchard => (&[][..], &self.orchard.actions[..]),
            ShieldedPool::Ironwood => (&[][..], &self.ironwood.actions[..]),
        };
        sapling.iter().map(from_sapling).chain(actions.iter().map(from_action))
    }

    pub fn value_balance(&self, pool: ShieldedPool) -> ZatBalance {
        match pool {
            ShieldedPool::Sapling => self.sapling.value_balance,
            ShieldedPool::Orchard => self.orchard.value_balance,
            ShieldedPool::Ironwood => self.ironwood.value_balance,
        }
    }
}

/// - `coinbase`: no `inputs` (v1–v6: its one null-prevout input elided, protocol.pdf §3.11;
///   v7: has none, ZIP 248)
/// - `inputs`, `pq_inputs`: each = the outpoint it spends (`pq_inputs` = v7's ZIP 273 list, only
///   those may spend a post-quantum output)
/// - `outputs`: position = outpoint index (ZIP 273: one index space, v7's post-quantum outputs
///   after its legacy ones)
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TransparentData {
    pub coinbase: bool,
    pub inputs: Vec<OutPoint>,
    pub pq_inputs: Vec<OutPoint>,
    pub outputs: Vec<TransparentOutput>,
}

impl TransparentData {
    /// Every outpoint spent: `inputs`, then `pq_inputs`
    pub fn spent(&self) -> impl Iterator<Item = &OutPoint> + Clone {
        self.inputs.iter().chain(&self.pq_inputs)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransparentOutput {
    pub value: Zatoshis,
    pub lock: TransparentLock,
}

/// What an output is locked to: a legacy `scriptPubKey`, or a ZIP 273 post-quantum lock
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransparentLock {
    Script(Script),
    Pq(PqLock),
}

/// ZIP 273 post-quantum output's lock (`commitment` = to the body that may spend it)
///
/// - `format`, `scheme`: as written, unassigned bytes included (consensus checks assignment)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PqLock {
    pub format: pq::Format,
    pub scheme: pq::Scheme,
    pub commitment: pq::Commitment,
}

/// Value only (no compact-format fields)
///
/// - `value_balance` = Σ `vpub_new` − Σ `vpub_old`, v2–v4 (+ = into the transparent value pool,
///   protocol.pdf §4.12)
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SproutData {
    pub value_balance: ZatBalance,
}

/// `value_balance` = `valueBalanceSapling` (+ = into the transparent value pool, spec §4.13)
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SaplingData {
    pub spends: Vec<SaplingSpend>,
    pub outputs: Vec<SaplingOutput>,
    pub value_balance: ZatBalance,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaplingSpend {
    pub nullifier: Nullifier,
}

/// `enc_ciphertext` = compact head (52 bytes, enough to scan)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaplingOutput {
    pub cmu: NoteCommitment,
    pub ephemeral_key: EphemeralKey,
    pub enc_ciphertext: CompactCiphertext,
}

/// - Action = spend + output
/// - `value_balance` = `valueBalanceOrchard` / `valueBalanceIronwood` (+ = into the transparent
///   value pool, protocol.pdf §4.14, ZIP-229)
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrchardData {
    pub actions: Vec<OrchardAction>,
    pub value_balance: ZatBalance,
}

/// `enc_ciphertext` = compact head (52 bytes, enough to scan)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrchardAction {
    pub nullifier: Nullifier,
    pub cmx: NoteCommitment,
    pub ephemeral_key: EphemeralKey,
    pub enc_ciphertext: CompactCiphertext,
}
