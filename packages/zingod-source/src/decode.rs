//! Consensus bytes → domain types: `getblock <h> 0` blocks and standalone mempool transactions
//!
//! - librustzcash's byte tier (`CompressedTransaction`): txid for every version, curve points
//!   left compressed (nothing here needs them decompressed)
//! - wire boundary: malformed input → typed `DecodeError`, never a panic
//! - byte tier checks structure only: every amount is range-checked here, every v7 transaction
//!   passes `check_v7_encoded_rules` (ZIP 248's rules that need no curve point)

use std::io;
use std::ops::Range;

use zcash_encoding::CompactSize;
use zcash_primitives::transaction::bytes::{
    BundleType, LegacyTransparentBundleBytes, OrchardActionBytes, OrchardBundleBytes,
    PqOutputBytes, SaplingBundleBytes, SaplingOutputBytes, SaplingSpendBytes, SproutBundleBytes,
    TransactionBodyBytes, TransparentInputEffectingBytes, TransparentOutPointBytes,
    TransparentOutputBytes, TransparentOutputValueBytes, V7OrchardBundleBytes,
    V7TransactionBodyBytes,
};
use zcash_primitives::transaction::{CompressedTransaction, V7ValidationError};
use zcash_protocol::consensus::{BlockHeight, BranchId};
use zcash_protocol::value::{ZatBalance, Zatoshis};
use zcash_protocol::{BlockHash, TxId};
use zcash_transparent::address::Script;
use zcash_transparent::bundle::OutPoint;
use zingod_primitives::types::{
    Block, BlockRef, CompactCiphertext, CompactDifficulty, CompactDifficultyError, DecodedHeader,
    EphemeralKey, HeaderBytes, HeaderError, NoteCommitment, Nullifier, OrchardAction, OrchardData,
    PqLock, SaplingData, SaplingOutput, SaplingSpend, SproutData, Transaction, TransparentData,
    TransparentLock, TransparentOutput,
};

use crate::{FailureMode, NonDomainError, QueryError};

/// Bytes that do not decode into a domain block or transaction (one variant per rejection)
#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("malformed consensus bytes: {0}")]
    Malformed(#[from] io::Error),
    #[error("{0} trailing bytes after the last transaction")]
    Trailing(usize),
    #[error("block has no transactions")]
    NoTransactions,
    #[error("transaction 0 is not a coinbase")]
    NoCoinbase,
    #[error("transaction {0} is a second coinbase")]
    SecondCoinbase(usize),
    #[error("coinbase carries no BIP 34 height")]
    NoCoinbaseHeight,
    #[error("negative header version {0}")]
    NegativeVersion(i32),
    #[error("sprout JoinSplit values sum past the money supply")]
    SproutBalance,
    #[error("header: {0}")]
    Header(#[from] HeaderError),
    #[error("difficulty: {0}")]
    Difficulty(#[from] CompactDifficultyError),
    #[error("expiry height {0} above ZIP-203's 499999999")]
    ExpiryHeight(u32),
    #[error("transparent output value {0} outside the money supply")]
    OutputValue(i64),
    #[error("value balance {0} outside the money supply")]
    ValueBalance(i64),
    #[error("v4 Sapling value balance {0} with no spends or outputs")]
    EmptySaplingBalance(i64),
    #[error("v7 transaction-local consensus rule: {0}")]
    V7Rule(#[from] V7ValidationError),
}

/// ZIP-203: `nExpiryHeight` ≤ this, or the transaction is invalid on its own
const MAX_EXPIRY_HEIGHT: u32 = 499_999_999;

/// `getblock <h> 0` / p2p block bytes → [`Block`] (only block parse, every index projects from it)
pub fn decode_block(raw: &[u8]) -> Result<Block, DecodeError> {
    decode_block_with_spans(raw).map(|(block, _)| block)
}

/// [`decode_block`] + each transaction's byte span inside `raw`
pub(crate) fn decode_block_with_spans(
    raw: &[u8],
) -> Result<(Block, Vec<Range<usize>>), DecodeError> {
    let (header, mut rest) = HeaderBytes::split(raw)?;
    let count = CompactSize::read(&mut rest)?;
    // `rest` = a suffix of `raw`: its start = how far into `raw` the reads are
    let offset = |rest: &[u8]| raw.len() - rest.len();
    let (transactions, spans): (Vec<_>, Vec<_>) = (0..count)
        .map(|_| {
            let start = offset(rest);
            let tx = read_transaction(&mut rest)?;
            Ok((tx, start..offset(rest)))
        })
        .collect::<Result<Vec<_>, io::Error>>()?
        .into_iter()
        .unzip();
    reject_trailing(rest)?;

    let coinbase = transactions.first().ok_or(DecodeError::NoTransactions)?;
    if !is_coinbase(coinbase) {
        return Err(DecodeError::NoCoinbase);
    }
    if let Some(later) = transactions.iter().skip(1).position(is_coinbase) {
        return Err(DecodeError::SecondCoinbase(later + 1));
    }
    let header = block_header(&header, coinbase)?;
    let transactions = transactions.iter().map(transaction).collect::<Result<Vec<_>, _>>()?;
    Ok((Block::new(header, transactions), spans))
}

/// What submission checks before any push, from the bytes alone (a peer answers a push with
/// nothing, not even the txid)
///
/// - `expiry_height` `None` = never expires (0 on the wire, or pre-Overwinter)
/// - `branch` = v5+'s embedded consensus branch id (earlier versions carry none)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Prepared {
    pub txid: TxId,
    pub expiry_height: Option<BlockHeight>,
    pub branch: Option<BranchId>,
}

/// [`Prepared`] + [`decode_transaction`] off one parse (submission + peer admission: both
/// refuse what no index would take)
pub fn decode_prepared(raw: &[u8]) -> Result<(Prepared, Transaction), DecodeError> {
    let tx = read_whole(raw)?;
    Ok((prepared(&tx)?, transaction(&tx)?))
}

fn prepared(tx: &CompressedTransaction) -> Result<Prepared, DecodeError> {
    let expiry = u32::from(tx.expiry_height());
    if expiry > MAX_EXPIRY_HEIGHT {
        return Err(DecodeError::ExpiryHeight(expiry));
    }
    Ok(Prepared {
        txid: tx.txid(),
        expiry_height: (expiry != 0).then(|| BlockHeight::from(expiry)),
        branch: tx.consensus_branch_id(),
    })
}

/// One standalone transaction's bytes (mempool: no block, so no position) → [`Transaction`]
pub fn decode_transaction(raw: &[u8]) -> Result<Transaction, DecodeError> {
    transaction(&read_whole(raw)?)
}

/// Validator-served block bytes → [`Block`] (undecodable = the validator's bytes, `Parse`)
pub(crate) fn served_block<E>(raw: &[u8]) -> Result<Block, QueryError<E>>
where
    E: std::fmt::Debug + std::fmt::Display,
{
    decode_block(raw).map_err(|e| NonDomainError::from_cause(FailureMode::Parse, e).into())
}

/// - v5+ branch id unknown to this build = refused (byte tier keeps it raw)
/// - v7 bundle without a byte codec = refused by `read` (its txid needs that bundle's digest)
fn read_transaction(rest: &mut &[u8]) -> io::Result<CompressedTransaction> {
    let tx = CompressedTransaction::read(rest)?;
    tx.try_consensus_branch_id()?;
    Ok(tx)
}

/// `raw` = exactly one transaction
fn read_whole(mut raw: &[u8]) -> Result<CompressedTransaction, DecodeError> {
    let tx = read_transaction(&mut raw)?;
    reject_trailing(raw)?;
    Ok(tx)
}

/// `rest` = what the reads left unread
fn reject_trailing(rest: &[u8]) -> Result<(), DecodeError> {
    match rest.len() {
        0 => Ok(()),
        trailing => Err(DecodeError::Trailing(trailing)),
    }
}

/// `coinbase` = transaction 0, already checked to be a coinbase
fn block_header(
    raw: &HeaderBytes<'_>,
    coinbase: &CompressedTransaction,
) -> Result<DecodedHeader, DecodeError> {
    let version = raw.version();
    Ok(DecodedHeader {
        hash: raw.hash(),
        version: u32::try_from(version).map_err(|_| DecodeError::NegativeVersion(version))?,
        prev_hash: raw.prev_hash(),
        height: block_height(raw, coinbase)?,
        time: raw.time(),
        merkle_root: raw.merkle_root(),
        block_commitments: raw.block_commitments(),
        bits: CompactDifficulty::try_from_bits(raw.bits())?,
        nonce: raw.nonce(),
        solution: raw.equihash_solution(),
    })
}

/// - Genesis = height 0 (its coinbase predates BIP 34)
/// - Every later block's coinbase states its height
fn block_height(
    raw: &HeaderBytes<'_>,
    coinbase: &CompressedTransaction,
) -> Result<BlockHeight, DecodeError> {
    if raw.prev_hash() == BlockHash([0; 32]) {
        return Ok(BlockHeight::from(0));
    }
    coinbase_height(coinbase).ok_or(DecodeError::NoCoinbaseHeight)
}

/// v1–v6 transparent bundle (v7 = `None`: its transparent data = an effect bundle)
fn legacy_transparent(body: &TransactionBodyBytes) -> Option<&LegacyTransparentBundleBytes> {
    match body {
        TransactionBodyBytes::Legacy(body) => Some(body.transparent()),
        TransactionBodyBytes::V5(body) => Some(body.transparent()),
        TransactionBodyBytes::V6(body) => Some(body.transparent()),
        TransactionBodyBytes::V7(_) => None,
    }
}

/// zcashd `CTransaction::IsCoinBase`: exactly one input, its prevout null
fn spends_only_the_null_prevout(bundle: &LegacyTransparentBundleBytes) -> bool {
    matches!(bundle.inputs(), [input] if outpoint(input.prevout()) == OutPoint::NULL)
}

/// v7 = has a coinbase bundle, never a null prevout (ZIP 248 "Coinbase identification")
fn is_coinbase(tx: &CompressedTransaction) -> bool {
    match tx.body() {
        TransactionBodyBytes::V7(body) => body.coinbase().is_some(),
        body => legacy_transparent(body).is_some_and(spends_only_the_null_prevout),
    }
}

/// v7 = the coinbase bundle's `blockHeight`, earlier = BIP 34 push opening the input script
fn coinbase_height(coinbase: &CompressedTransaction) -> Option<BlockHeight> {
    match coinbase.body() {
        TransactionBodyBytes::V7(body) => Some(body.coinbase()?.block_height()),
        body => {
            let input = legacy_transparent(body)?.inputs().first()?;
            bip34_height(input.script_sig().as_bytes()).map(BlockHeight::from)
        }
    }
}

/// BIP 34 height push: `OP_1`..`OP_16`, or 1–4 little-endian bytes (minimal `CScriptNum`)
fn bip34_height(script: &[u8]) -> Option<u32> {
    match *script.first()? {
        op @ 0x51..=0x60 => Some(u32::from(op - 0x50)),
        len @ 1..=4 => {
            let mut le = [0u8; 4];
            le[..usize::from(len)].copy_from_slice(script.get(1..=usize::from(len))?);
            Some(u32::from_le_bytes(le))
        }
        _ => None,
    }
}

fn transaction(tx: &CompressedTransaction) -> Result<Transaction, DecodeError> {
    let txid = tx.txid();
    let (no_sprout, no_actions) = (SproutData::default, OrchardData::default);
    match tx.body() {
        TransactionBodyBytes::Legacy(body) => Ok(Transaction {
            txid,
            transparent: transparent(body.transparent())?,
            sprout: body.sprout().map_or_else(|| Ok(no_sprout()), sprout)?,
            sapling: match body.sapling() {
                None => SaplingData::default(),
                // no spends or outputs: `valueBalanceSapling` MUST be 0 (protocol.pdf#txnconsensus)
                Some(bundle) if bundle.is_empty() && bundle.value_balance() != 0 => {
                    return Err(DecodeError::EmptySaplingBalance(bundle.value_balance()));
                }
                Some(bundle) => SaplingData {
                    spends: bundle.spends().iter().map(|s| sapling_spend(s.nullifier())).collect(),
                    outputs: bundle
                        .outputs()
                        .iter()
                        .map(|o| sapling_output(o.cmu(), o.ephemeral_key(), o.enc_ciphertext()))
                        .collect(),
                    value_balance: balance(bundle.value_balance())?,
                },
            },
            orchard: no_actions(),
            ironwood: no_actions(),
            zip233_delta: ZatBalance::zero(),
        }),
        TransactionBodyBytes::V5(body) => Ok(Transaction {
            txid,
            transparent: transparent(body.transparent())?,
            sprout: no_sprout(),
            sapling: body.sapling().map_or_else(|| Ok(SaplingData::default()), sapling_bundle)?,
            orchard: body.orchard().map_or_else(|| Ok(no_actions()), orchard_bundle)?,
            ironwood: no_actions(),
            zip233_delta: ZatBalance::zero(),
        }),
        TransactionBodyBytes::V6(body) => Ok(Transaction {
            txid,
            transparent: transparent(body.transparent())?,
            sprout: no_sprout(),
            sapling: body.sapling().map_or_else(|| Ok(SaplingData::default()), sapling_bundle)?,
            orchard: body.orchard().map_or_else(|| Ok(no_actions()), orchard_bundle)?,
            ironwood: body.ironwood().map_or_else(|| Ok(no_actions()), orchard_bundle)?,
            zip233_delta: ZatBalance::zero(),
        }),
        TransactionBodyBytes::V7(body) => {
            tx.check_v7_encoded_rules()?;
            v7(txid, body)
        }
    }
}

/// ZIP 248: bundles keyed by type, each pool's value balance = its `mValuePoolDeltas` entry
///
/// - `body` = passed `check_v7_encoded_rules` (registry, a delta has its bundle, deltas sum to 0,
///   coinbase spends nothing, …: every ZIP 248 rule that needs no curve point)
/// - transparent, coinbase and fee deltas unread (fee = spent − outputs + the other deltas)
fn v7(txid: TxId, body: &V7TransactionBodyBytes) -> Result<Transaction, DecodeError> {
    let delta = |bundle: BundleType| balance(body.zec_value_pool_delta(bundle).unwrap_or(0));
    let coinbase = body.coinbase().is_some();
    let transparent = match body.transparent() {
        None => TransparentData { coinbase, ..TransparentData::default() },
        Some(effects) => {
            let prevout = |input: &TransparentInputEffectingBytes| outpoint(input.prevout());
            // ZIP 273: one outpoint index space, post-quantum output `j` = index `n + j`
            let mut outputs = transparent_outputs(effects.outputs())?;
            for output in effects.pq_outputs() {
                outputs.push(pq_output(output)?);
            }
            TransparentData {
                coinbase,
                inputs: effects.inputs().iter().map(prevout).collect(),
                pq_inputs: effects.pq_inputs().iter().map(prevout).collect(),
                outputs,
            }
        }
    };
    let (spends, shielded_outputs) =
        body.sapling().map_or((&[][..], &[][..]), |bundle| (bundle.spends(), bundle.outputs()));
    fn actions(bundle: Option<&V7OrchardBundleBytes>) -> &[OrchardActionBytes] {
        bundle.map_or(&[], V7OrchardBundleBytes::actions)
    }
    Ok(Transaction {
        txid,
        transparent,
        sprout: SproutData::default(),
        sapling: sapling(spends, shielded_outputs, delta(BundleType::SAPLING)?),
        orchard: orchard_shaped(actions(body.orchard()), delta(BundleType::ORCHARD)?),
        ironwood: orchard_shaped(actions(body.ironwood()), delta(BundleType::IRONWOOD)?),
        zip233_delta: delta(BundleType::ZIP233_NSM)?,
    })
}

fn transparent(bundle: &LegacyTransparentBundleBytes) -> Result<TransparentData, DecodeError> {
    let coinbase = spends_only_the_null_prevout(bundle);
    // coinbase input: null prevout, no value (protocol.pdf#coinbasetransactions §3.11)
    let inputs = match coinbase {
        true => Vec::new(),
        false => bundle.inputs().iter().map(|input| outpoint(input.prevout())).collect(),
    };
    let outputs = transparent_outputs(bundle.outputs())?;
    Ok(TransparentData { coinbase, inputs, pq_inputs: Vec::new(), outputs })
}

fn outpoint(prevout: &TransparentOutPointBytes) -> OutPoint {
    OutPoint::from(*prevout)
}

fn transparent_outputs(
    outputs: &[TransparentOutputBytes],
) -> Result<Vec<TransparentOutput>, DecodeError> {
    let decoded = outputs.iter().map(|output| {
        Ok(TransparentOutput {
            value: output_value(output.value())?,
            lock: TransparentLock::Script(Script::from(output.script_pubkey().clone())),
        })
    });
    decoded.collect()
}

fn pq_output(output: &PqOutputBytes) -> Result<TransparentOutput, DecodeError> {
    let lock = PqLock {
        format: output.format(),
        scheme: output.scheme(),
        commitment: *output.commitment(),
    };
    Ok(TransparentOutput { value: output_value(output.value())?, lock: TransparentLock::Pq(lock) })
}

fn output_value(value: TransparentOutputValueBytes) -> Result<Zatoshis, DecodeError> {
    let value = value.to_i64();
    Zatoshis::from_nonnegative_i64(value).map_err(|_| DecodeError::OutputValue(value))
}

/// `value_balance` = Σ `vpub_new` − Σ `vpub_old` (protocol.pdf#joinsplit §3.5)
fn sprout(bundle: &SproutBundleBytes) -> Result<SproutData, DecodeError> {
    let signed = |vpub: u64| Zatoshis::from_u64(vpub).map(ZatBalance::from).ok();
    let net = bundle.joinsplits().iter().try_fold(ZatBalance::zero(), |net, joinsplit| {
        (net + signed(joinsplit.vpub_new())?)? - signed(joinsplit.vpub_old())?
    });
    Ok(SproutData { value_balance: net.ok_or(DecodeError::SproutBalance)? })
}

/// A shielded value balance or v7 value pool delta, within ±the money supply
fn balance(raw: i64) -> Result<ZatBalance, DecodeError> {
    ZatBalance::from_i64(raw).map_err(|_| DecodeError::ValueBalance(raw))
}

fn sapling_spend(nullifier: &[u8; 32]) -> SaplingSpend {
    SaplingSpend { nullifier: Nullifier(*nullifier) }
}

fn sapling_output(cmu: &[u8; 32], ephemeral_key: &[u8; 32], note: &[u8; 580]) -> SaplingOutput {
    SaplingOutput {
        cmu: NoteCommitment(*cmu),
        ephemeral_key: EphemeralKey(*ephemeral_key),
        enc_ciphertext: CompactCiphertext::prefix_of(note),
    }
}

/// v5+ layout (v4's descriptions carry their proofs inline: other types, same fields)
fn sapling(
    spends: &[SaplingSpendBytes],
    outputs: &[SaplingOutputBytes],
    value_balance: ZatBalance,
) -> SaplingData {
    SaplingData {
        spends: spends.iter().map(|spend| sapling_spend(spend.nullifier())).collect(),
        outputs: outputs
            .iter()
            .map(|o| sapling_output(o.cmu(), o.ephemeral_key(), o.enc_ciphertext()))
            .collect(),
        value_balance,
    }
}

fn sapling_bundle(bundle: &SaplingBundleBytes) -> Result<SaplingData, DecodeError> {
    Ok(sapling(bundle.spends(), bundle.outputs(), balance(bundle.value_balance())?))
}

fn orchard_bundle(bundle: &OrchardBundleBytes) -> Result<OrchardData, DecodeError> {
    Ok(orchard_shaped(bundle.actions(), balance(bundle.value_balance())?))
}

/// Orchard + Ironwood: one action shape, so one projection
fn orchard_shaped(actions: &[OrchardActionBytes], value_balance: ZatBalance) -> OrchardData {
    let actions = actions.iter().map(|action| OrchardAction {
        nullifier: Nullifier(*action.nullifier()),
        cmx: NoteCommitment(*action.cmx()),
        ephemeral_key: EphemeralKey(*action.ephemeral_key()),
        enc_ciphertext: CompactCiphertext::prefix_of(action.enc_ciphertext()),
    });
    OrchardData { actions: actions.collect(), value_balance }
}

/// Transaction `index`'s own bytes inside block `raw`, iff that block is `at` (hash, coinbase
/// height) with the body its header commits to and that transaction is `txid` (`None` = any
/// other bytes: a misanswer)
///
/// - v5 authorizing data (proofs, signatures) unchecked: committed only through
///   `hashBlockCommitments`, never the merkle root
pub fn mined_transaction(raw: &[u8], at: BlockRef, index: u32, txid: TxId) -> Option<Vec<u8>> {
    let (block, spans) = decode_block_with_spans(raw).ok()?;
    let header = block.header();
    let ours = header.hash == at.hash && header.height == at.height && block.check_body().is_ok();
    let index = usize::try_from(index).ok()?;
    let mined = block.transactions().get(index).is_some_and(|tx| tx.txid == txid);
    let span = spans.into_iter().nth(index)?;
    (ours && mined).then(|| raw[span].to_vec())
}

#[cfg(test)]
mod tests {
    use proptest::{prop_assert, prop_assert_eq};
    use zcash_primitives::block::BlockHeader;
    use zcash_primitives::transaction::{Transaction as Librustzcash, TxVersion};
    use zcash_transparent::bundle::pq;

    use super::*;
    use crate::testing::fixtures::{self, HEIGHTS, V7_TESTNET};
    use crate::testing::raw_transaction;

    /// Mainnet 2,000,000 (every pool): each tx decoded alone = its decode inside the block
    #[test]
    fn each_tx_of_a_mainnet_block_decodes_alone_identically() {
        let raw = fixtures::block(2_000_000);

        let (block, spans) = decode_block_with_spans(&raw).expect("block decodes");

        assert_eq!(spans.len(), block.transactions().len(), "one span per transaction");
        for (index, (span, in_block)) in spans.into_iter().zip(block.transactions()).enumerate() {
            let alone = decode_transaction(&raw[span]).expect("standalone decodes");
            let txid = in_block.txid;
            assert_eq!(format!("{alone:?}"), format!("{in_block:?}"), "tx {index} ({txid})");
        }
    }

    #[test]
    fn garbage_and_trailing_bytes_are_refused() {
        let raw = fixtures::block(2_000_000);
        let first = decode_block_with_spans(&raw).expect("block decodes").1[0].clone();

        let garbage = decode_transaction(&[0u8; 8]);
        let padded_tx = decode_transaction(&[&raw[first], &[0]].concat());
        let padded_block = decode_block(&[&raw[..], &[0]].concat());

        assert!(matches!(garbage, Err(DecodeError::Malformed(_))), "8 zero bytes: {garbage:?}");
        let padded_tx = padded_tx.map(|tx| tx.txid);
        assert!(matches!(padded_tx, Err(DecodeError::Trailing(1))), "tx + 1 byte: {padded_tx:?}");
        let padded_block = padded_block.map(|block| block.block_ref());
        assert!(
            matches!(padded_block, Err(DecodeError::Trailing(1))),
            "block + 1 byte: {padded_block:?}"
        );
    }

    /// Mainnet 2,000,000: each cut = the bytes librustzcash's own reader consumes for that tx
    /// (oracle independent of `decode_block_with_spans`)
    #[test]
    fn a_mined_transaction_comes_out_of_its_block_by_position() {
        let raw = fixtures::block(2_000_000);
        let block = decode_block(&raw).expect("block decodes");
        let at = block.block_ref();
        let branch = BranchId::for_height(
            &zcash_protocol::consensus::MainNetwork,
            BlockHeight::from(2_000_000),
        );
        let mut reader = raw.as_slice();
        BlockHeader::read(&mut reader).expect("header");
        let count = CompactSize::read(&mut reader).expect("tx count");
        let decoded = u64::try_from(block.transactions().len()).expect("usize <= u64");
        assert_eq!(count, decoded, "tx count = decoded txs");

        for (index, tx) in (0u32..).zip(block.transactions()) {
            let start = raw.len() - reader.len();
            let reference = Librustzcash::read(&mut reader, branch).expect("librustzcash reads");
            let own = &raw[start..raw.len() - reader.len()];

            let cut = mined_transaction(&raw, at, index, tx.txid);

            assert_eq!(reference.txid(), tx.txid, "tx {index}: librustzcash txid = decoded");
            assert_eq!(cut.as_deref(), Some(own), "tx {index} ({}): cut bytes = its own", tx.txid);
        }
    }

    /// Nothing for another block, another txid, a body its header does not commit to, a position
    /// past the last tx
    #[test]
    fn a_mined_transaction_is_absent_unless_block_txid_body_and_position_match() {
        const INSIDE_TX_ONE: usize = 40;
        let raw = fixtures::block(2_000_000);
        let (block, spans) = decode_block_with_spans(&raw).expect("block decodes");
        let (at, txs) = (block.block_ref(), block.transactions());
        let mut tampered = raw.clone();
        tampered[spans[1].start + INSIDE_TX_ONE] ^= 1;
        let elsewhere = BlockRef { height: at.height + 1, ..at };
        let past_last = u32::try_from(txs.len()).expect("a small block");

        let absent = |cut: Option<Vec<u8>>| cut.map(|bytes| bytes.len());
        assert_eq!(absent(mined_transaction(&raw, elsewhere, 1, txs[1].txid)), None, "other block");
        assert_eq!(absent(mined_transaction(&raw, at, 1, txs[2].txid)), None, "tx 2's txid at 1");
        assert_eq!(absent(mined_transaction(&tampered, at, 1, txs[1].txid)), None, "body edited");
        assert_eq!(absent(mined_transaction(&raw, at, past_last, txs[1].txid)), None, "past last");
    }

    const PREV_HASH: Range<usize> = 4..36;

    /// Header prefix located by librustzcash's reader (independent of `HeaderBytes::split`)
    #[test]
    fn each_fixture_header_hashes_links_reencodes_and_roots_its_txids() {
        for height in HEIGHTS {
            let raw = fixtures::block(height);
            let mut rest = raw.as_slice();
            BlockHeader::read(&mut rest).expect("header");
            let header_bytes = &raw[..raw.len() - rest.len()];

            let decoded = decode_block(&raw).expect("block decodes");

            let header = decoded.header();
            let sha256d = BlockHash(zingod_primitives::sha256d(header_bytes));
            assert_eq!(header.hash, sha256d, "{height}: hash = SHA-256d of the header bytes");
            let prev: [u8; 32] = header_bytes[PREV_HASH].try_into().expect("32 bytes");
            assert_eq!(header.prev_hash, BlockHash(prev), "{height}: prev_hash at bytes 4..36");
            let reencoded = crate::testing::encode_header(header);
            assert!(reencoded == header_bytes, "{height}: encode_header round-trips the header");
            assert_eq!(decoded.check_body(), Ok(()), "{height}: txids rebuild the merkle root");
        }
    }

    /// Testnet 4,732,458 (bytes the network mined) against zebra's `getblock … 2` of it
    ///
    /// - coinbase: Ironwood only, no transparent output; takes subsidy 26,017,186 + fees 40,800
    /// - each spend: 1 post-quantum input (value = zebra's rendering of `1f5390b7…`'s output),
    ///   post-quantum outputs at the outpoint indexes after its legacy ones, fee = −its fee delta
    #[test]
    fn a_mined_v7_block_decodes_to_zebras_rendering_of_it() {
        use zcash_protocol::TxId;
        use zingod_primitives::types::{Fee, FeeError, TransparentLock};

        #[derive(Debug, PartialEq)]
        struct Rendered {
            txid: String,
            coinbase: bool,
            legacy_inputs: usize,
            pq_inputs: Vec<String>,
            outputs: Vec<(u64, String)>,
            ironwood: (usize, i64),
            fee: Result<Fee, FeeError>,
        }
        const P2PKH: &str = "script 76a9141fe10fc0bcefbbd3dcf471283b01f7cd7864f2d488ac";
        const FUNDING: &str = "1f5390b764a25a508055949cb08a56cc2acf916940f8fe62b3cdb90b8139c8bc";
        let bonsai = |commitment: &str| format!("pq format 0 scheme 1 {commitment}");
        let paid = |zats| Fee::Paid(Zatoshis::from_u64(zats).expect("in supply"));
        let expected = [
            Rendered {
                txid: "6b78e9d523ce1ba9e3042dd13e45d6dbfecb74a4dad47b75cfec19e963117913".into(),
                coinbase: true,
                legacy_inputs: 0,
                pq_inputs: vec![],
                outputs: vec![],
                ironwood: (1, -26_057_986),
                fee: Ok(Fee::Coinbase),
            },
            Rendered {
                txid: "b30049bcb593e22da045936ecf0416771bab07443fb10efb8a31bf6523a3c73a".into(),
                coinbase: false,
                legacy_inputs: 0,
                pq_inputs: vec![format!("{FUNDING}:37")],
                outputs: vec![
                    (46_561, P2PKH.into()),
                    (
                        76_248,
                        bonsai("52d012bf63705e0be47cd994c89103f93f3b02b12c6cf45b33e276e701eeec00"),
                    ),
                    (
                        54_172,
                        bonsai("e3d33b0aa2397a0dbd66bfc4bf0d0ee6be5507f1501cc19b7840974ac2d6fb43"),
                    ),
                ],
                ironwood: (0, 0),
                fee: Ok(paid(20_400)),
            },
            Rendered {
                txid: "096925c4bdfb764bcac6829fb3d45bc7edc5f505093f5fff3d5b12eb6ab4c1dc".into(),
                coinbase: false,
                legacy_inputs: 0,
                pq_inputs: vec![format!("{FUNDING}:32")],
                outputs: vec![
                    (8_426, P2PKH.into()),
                    (2_790, P2PKH.into()),
                    (46_973, P2PKH.into()),
                    (
                        74_449,
                        bonsai("995c5e3e987ea402d1c3f8b18e7e8b52a4b56299a73647f2ac200b4621d8851b"),
                    ),
                ],
                ironwood: (0, 0),
                fee: Ok(paid(20_400)),
            },
        ];
        // zebra's `valueZat` of each transaction's spent outputs (`FUNDING`'s 37 and 32)
        let spent = [0, 197_381, 153_038];

        let block = decode_block(&fixtures::block(V7_TESTNET)).expect("block decodes");

        let rendered = block.transactions().iter().zip(spent).map(|(tx, spent)| {
            let lock = |lock: &TransparentLock| match lock {
                TransparentLock::Script(script) => {
                    format!("script {}", const_hex::encode(&script.0 .0))
                }
                TransparentLock::Pq(lock) => format!(
                    "pq format {} scheme {} {}",
                    lock.format.to_byte(),
                    lock.scheme.to_byte(),
                    const_hex::encode(lock.commitment.as_bytes())
                ),
            };
            let outpoint =
                |spent: &OutPoint| format!("{}:{}", TxId::from_bytes(*spent.hash()), spent.n());
            Rendered {
                txid: tx.txid.to_string(),
                coinbase: tx.transparent.coinbase,
                legacy_inputs: tx.transparent.inputs.len(),
                pq_inputs: tx.transparent.pq_inputs.iter().map(outpoint).collect(),
                outputs: (tx.transparent.outputs.iter())
                    .map(|output| (u64::from(output.value), lock(&output.lock)))
                    .collect(),
                ironwood: (tx.ironwood.actions.len(), i64::from(tx.ironwood.value_balance)),
                fee: tx.fee(Zatoshis::from_u64(spent).expect("in supply")),
            }
        });
        let rendered: Vec<Rendered> = rendered.collect();
        assert_eq!(rendered, expected, "testnet {V7_TESTNET}: zingod's decode vs zebra's");
        let height = u32::from(block.header().height);
        assert_eq!(height, V7_TESTNET, "height = the coinbase bundle's");
    }

    /// v4 tx with no Sapling spends or outputs: decodes iff its `valueBalanceSapling` = 0
    /// (protocol.pdf#txnconsensus)
    #[test]
    fn a_v4_sapling_balance_with_no_spends_or_outputs_is_refused_unless_zero() {
        use zcash_primitives::transaction::bytes::{
            LegacyTransactionBodyBytes, TransactionBytes, V4SaplingBundleBytes,
        };

        for balance in [0, 1, -1] {
            let sapling = V4SaplingBundleBytes::from_parts(balance, Vec::new(), Vec::new());
            let transparent = LegacyTransparentBundleBytes::default();
            let body =
                LegacyTransactionBodyBytes::from_parts(transparent, Some(sapling), None, None)
                    .expect("no binding signature beside an empty Sapling bundle");
            let body = TransactionBodyBytes::Legacy(body);
            let tx = TransactionBytes::from_parts(TxVersion::V4, None, 0, 0.into(), body);
            let mut raw = Vec::new();
            tx.expect("a legacy body under a v4 header").write(&mut raw).expect("a Vec write");

            let decoded = decode_transaction(&raw).map(|tx| tx.sapling.value_balance);

            match balance {
                0 => assert!(matches!(decoded, Ok(zero) if zero == ZatBalance::zero())),
                stated => assert!(
                    matches!(decoded, Err(DecodeError::EmptySaplingBalance(b)) if b == stated),
                    "balance {stated}: {decoded:?}"
                ),
            }
        }
    }

    /// v4 tx with two JoinSplits (3 000 → 10 000, then 500 → 0): decoded Sprout balance =
    /// Σ vpub_new − Σ vpub_old = 6 500 (no fixture block and no `arb_tx` carries JoinSplits)
    #[test]
    fn sprout_value_balance_nets_every_joinsplit() {
        use zcash_primitives::transaction::bytes::{
            LegacyTransactionBodyBytes, SproutJoinSplitBytes, SproutProofBytes, TransactionBytes,
            V4SaplingBundleBytes,
        };

        let joinsplit = |old: u64, new: u64| {
            SproutJoinSplitBytes::from_parts(
                old,
                new,
                [1; 32],
                [[2; 32]; 2],
                [[3; 32]; 2],
                [4; 32],
                [5; 32],
                [[6; 32]; 2],
                SproutProofBytes::Groth([7; 192]),
                [[8; 601]; 2],
            )
        };
        let joinsplits = vec![joinsplit(3_000, 10_000), joinsplit(500, 0)];
        let sprout = SproutBundleBytes::from_parts(joinsplits, [9; 32], [10; 64]);
        let body = LegacyTransactionBodyBytes::from_parts(
            LegacyTransparentBundleBytes::default(),
            Some(V4SaplingBundleBytes::from_parts(0, Vec::new(), Vec::new())),
            Some(sprout.expect("two JoinSplits")),
            None,
        );
        let body = TransactionBodyBytes::Legacy(body.expect("no binding sig, no Sapling data"));
        let tx = TransactionBytes::from_parts(TxVersion::V4, None, 0, 0.into(), body);
        let mut raw = Vec::new();
        tx.expect("a v4 body").write(&mut raw).expect("writes");

        let decoded = decode_transaction(&raw).expect("decodes");

        let balance = i64::from(decoded.sprout.value_balance);
        assert_eq!(balance, 6_500, "(10 000 + 0) − (3 000 + 500)");
    }

    /// One NU8 block of two v7 transactions (ZIP 248), written by librustzcash's byte tier
    ///
    /// - coinbase = its coinbase bundle (no null prevout): block height = the bundle's 7
    /// - payment: each pool = its effect bundle + its value pool delta, fee = what the deltas
    ///   leave (10 000 spent − 9 000 paid + 200 + 50 − 75 − 300 removed by ZIP 233 = 875)
    /// - ZIP 273: its post-quantum input after its legacy one, its post-quantum output (3 000)
    ///   after its legacy one (6 000) = outpoint index 1
    /// - refused naming the rule: a second coinbase, a delta outside ZIP 248's registry or
    ///   without its bundle, deltas not summing to 0, a value outside the money supply, a
    ///   coinbase spending an input of either kind
    #[test]
    fn a_v7_block_decodes_by_its_bundles_and_value_pool_deltas() {
        use zcash_primitives::transaction::bytes::{
            BundleVariant, CoinbaseBundleBytes, OrchardSignatureBytes, PqOutputBytes,
            SaplingSignatureBytes, SighashInfo, TransactionBytes, TransparentAuthBytes,
            TransparentEffectsBytes, TransparentInputAuthBytes, TransparentInputEffectingBytes,
            TransparentOutputValueBytes, TransparentScriptBytes, V7AuthBundleBytes,
            V7EffectBundleBytes, V7OrchardAuthBytes, V7SaplingAuthBytes, V7SaplingBundleBytes,
            ValuePoolDeltaBytes,
        };
        use zcash_primitives::transaction::V7ConsensusError;
        use zingod_primitives::types::{BlockCommitments, EquihashSolution, Fee, MerkleRoot};

        /// ZIP 248 `proofsOrchard` length for one action: 2720 + 2272 × `nActionsOrchard`
        const ONE_ACTION_PROOF: usize = 2720 + 2272;

        let nu8 = u32::from(BranchId::Nu8);
        let written = |expiry: u32,
                       deltas: &[(u64, i64)],
                       effects: Vec<V7EffectBundleBytes>,
                       auth: Vec<V7AuthBundleBytes>| {
            let delta = |&(bundle, zats): &(u64, i64)| {
                let bundle = BundleType::new(bundle).expect("a bundle type");
                ValuePoolDeltaBytes::from_parts(bundle, BundleVariant::DEFAULT, zats)
                    .expect("a nonzero delta")
            };
            let deltas = deltas.iter().map(delta).collect();
            let body = V7TransactionBodyBytes::from_parts(deltas, effects, auth);
            let tx =
                TransactionBytes::from_v7_parts(nu8, expiry.into(), body.expect("canonical maps"));
            let mut raw = Vec::new();
            tx.expect("NU8's branch id").write(&mut raw).expect("a Vec takes every write");
            raw
        };
        let transparent_auth = |inputs: usize, pq_inputs: usize| {
            let unlocked = TransparentInputAuthBytes::from_parts(
                SighashInfo::V0,
                TransparentScriptBytes::from_bytes(vec![0x51]),
            );
            V7AuthBundleBytes::Transparent(TransparentAuthBytes::from_parts(
                vec![unlocked.clone(); inputs],
                vec![unlocked; pq_inputs],
            ))
        };
        let sapling_auth = V7AuthBundleBytes::Sapling(V7SaplingAuthBytes::from_parts(
            Some([5; 32]),
            vec![[6; 192]],
            vec![SaplingSignatureBytes::from_parts(SighashInfo::V0, [7; 64])],
            vec![[8; 192]],
            Some(SaplingSignatureBytes::from_parts(SighashInfo::V0, [9; 64])),
        ));
        let one_action_auth = || {
            V7OrchardAuthBytes::from_parts(
                Some([5; 32]),
                vec![6; ONE_ACTION_PROOF],
                vec![OrchardSignatureBytes::from_parts(SighashInfo::V0, [7; 64])],
                Some(OrchardSignatureBytes::from_parts(SighashInfo::V0, [9; 64])),
            )
        };
        let script = Script(zcash_script::script::Code(vec![0x51]));
        let output = |zats: i64| {
            let value = TransparentOutputValueBytes::from_i64(zats);
            TransparentOutputBytes::from_parts(value, (&script).into())
        };
        let spent = OutPoint::new([0xaa; 32], 1);
        let input = TransparentInputEffectingBytes::from_parts((&spent).into(), u32::MAX);
        let pq_spent = OutPoint::new([0xbb; 32], 2);
        let pq_input = TransparentInputEffectingBytes::from_parts((&pq_spent).into(), u32::MAX);
        let pq_output = |zats: i64| {
            PqOutputBytes::from_parts(
                TransparentOutputValueBytes::from_i64(zats),
                pq::Format::V0,
                pq::Scheme::BONSAI,
                pq::Commitment::from_bytes([0xcc; 32]),
            )
        };
        let transparent = |inputs, outputs, pq_inputs, pq_outputs| {
            let effects =
                TransparentEffectsBytes::from_parts(inputs, outputs, pq_inputs, pq_outputs, 0);
            V7EffectBundleBytes::Transparent(effects)
        };
        let coinbase_bundle = || {
            let bundle =
                CoinbaseBundleBytes::from_parts(7.into(), 500, Vec::new(), vec![0x5a], None);
            V7EffectBundleBytes::Coinbase(bundle.expect("no lockbox deposits"))
        };
        let action = |tag: u8| {
            OrchardActionBytes::from_parts(
                [1; 32],
                [tag; 32],
                [2; 32],
                [tag + 1; 32],
                [3; 32],
                [tag; 580],
                [4; 80],
            )
        };
        let sapling = V7EffectBundleBytes::Sapling(V7SaplingBundleBytes::from_parts(
            vec![SaplingSpendBytes::from_parts([1; 32], [0x10; 32], [2; 32])],
            vec![SaplingOutputBytes::from_parts(
                [1; 32],
                [0x11; 32],
                [3; 32],
                [0x12; 580],
                [4; 80],
            )],
        ));
        let orchard = V7EffectBundleBytes::Orchard(V7OrchardBundleBytes::from_parts(
            vec![action(0x20)],
            0b11,
        ));
        let ironwood = V7EffectBundleBytes::Ironwood(V7OrchardBundleBytes::from_parts(
            vec![action(0x30)],
            0b11,
        ));
        let (transparent_id, coinbase_id, fee_id) = (
            BundleType::TRANSPARENT.to_u64(),
            BundleType::COINBASE.to_u64(),
            BundleType::FEE.to_u64(),
        );
        let (sapling_id, orchard_id, ironwood_id, zip233_id) = (
            BundleType::SAPLING.to_u64(),
            BundleType::ORCHARD.to_u64(),
            BundleType::IRONWOOD.to_u64(),
            BundleType::ZIP233_NSM.to_u64(),
        );
        // ZIP 248: coinbase delta = subsidy 500 − ⌊6 × fees 875 / 10⌋, expiry = its block height
        let coinbase = written(
            7,
            &[(transparent_id, -850), (coinbase_id, -25), (fee_id, 875)],
            vec![transparent(vec![], vec![output(850)], vec![], vec![]), coinbase_bundle()],
            vec![],
        );
        let payment_deltas = [
            (transparent_id, 1_000),
            (sapling_id, 200),
            (orchard_id, 50),
            (ironwood_id, -75),
            (fee_id, -875),
            (zip233_id, -300),
        ];
        let payment = written(
            20,
            &payment_deltas,
            vec![
                transparent(
                    vec![input.clone()],
                    vec![output(6_000)],
                    vec![pq_input.clone()],
                    vec![pq_output(3_000)],
                ),
                sapling,
                orchard,
                ironwood.clone(),
            ],
            vec![
                transparent_auth(1, 1),
                sapling_auth,
                V7AuthBundleBytes::Orchard(one_action_auth()),
                V7AuthBundleBytes::Ironwood(one_action_auth()),
            ],
        );
        let txid =
            |raw: &[u8]| CompressedTransaction::read(raw).expect("librustzcash reads it").txid();
        let header = DecodedHeader {
            hash: BlockHash([0; 32]),
            version: 4,
            prev_hash: BlockHash([0x77; 32]),
            height: 7.into(),
            time: 1_700_000_000,
            merkle_root: MerkleRoot([0; 32]),
            block_commitments: BlockCommitments([0; 32]),
            bits: CompactDifficulty::try_from_bits(0x200f_0f0f).expect("regtest nBits"),
            nonce: [0; 32],
            solution: EquihashSolution::Regtest([0; 36]),
        };
        let raw = [&crate::testing::encode_header(&header)[..], &[2], &coinbase, &payment].concat();

        let block = decode_block(&raw).expect("a v7 block decodes");
        let header_bytes = crate::testing::encode_header(&header);
        let two_coinbases = decode_block(&[&header_bytes[..], &[2], &coinbase, &coinbase].concat());
        let refused = two_coinbases.map(|block| block.header().hash);
        assert!(matches!(refused, Err(DecodeError::SecondCoinbase(1))), "2 coinbases: {refused:?}");

        let compact = |tag: u8| CompactCiphertext([tag; 52]);
        let pool_action = |tag: u8| OrchardAction {
            nullifier: Nullifier([tag; 32]),
            cmx: NoteCommitment([tag + 1; 32]),
            ephemeral_key: EphemeralKey([3; 32]),
            enc_ciphertext: compact(tag),
        };
        let paid = |zats: u64| TransparentOutput {
            value: Zatoshis::from_u64(zats).expect("in supply"),
            lock: TransparentLock::Script(script.clone()),
        };
        let pq_paid = TransparentOutput {
            value: Zatoshis::from_u64(3_000).expect("in supply"),
            lock: TransparentLock::Pq(PqLock {
                format: pq::Format::V0,
                scheme: pq::Scheme::BONSAI,
                commitment: pq::Commitment::from_bytes([0xcc; 32]),
            }),
        };
        let zats = |zats: i64| ZatBalance::from_i64(zats).expect("in supply");
        let expected = [
            Transaction {
                txid: txid(&coinbase),
                transparent: TransparentData {
                    coinbase: true,
                    inputs: vec![],
                    pq_inputs: vec![],
                    outputs: vec![paid(850)],
                },
                sprout: SproutData::default(),
                sapling: SaplingData::default(),
                orchard: OrchardData::default(),
                ironwood: OrchardData::default(),
                zip233_delta: zats(0),
            },
            Transaction {
                txid: txid(&payment),
                transparent: TransparentData {
                    coinbase: false,
                    inputs: vec![spent.clone()],
                    pq_inputs: vec![pq_spent.clone()],
                    outputs: vec![paid(6_000), pq_paid],
                },
                sprout: SproutData::default(),
                sapling: SaplingData {
                    spends: vec![SaplingSpend { nullifier: Nullifier([0x10; 32]) }],
                    outputs: vec![SaplingOutput {
                        cmu: NoteCommitment([0x11; 32]),
                        ephemeral_key: EphemeralKey([3; 32]),
                        enc_ciphertext: compact(0x12),
                    }],
                    value_balance: zats(200),
                },
                orchard: OrchardData { actions: vec![pool_action(0x20)], value_balance: zats(50) },
                ironwood: OrchardData {
                    actions: vec![pool_action(0x30)],
                    value_balance: zats(-75),
                },
                zip233_delta: zats(-300),
            },
        ];
        assert_eq!(u32::from(block.header().height), 7, "height = the coinbase bundle's");
        assert_eq!(format!("{:#?}", block.transactions()), format!("{expected:#?}"));
        let ten_thousand = Zatoshis::from_u64(10_000).expect("in supply");
        let fees: Vec<_> = block.transactions().iter().map(|tx| tx.fee(ten_thousand)).collect();
        let fee = Fee::Paid(Zatoshis::from_u64(875).expect("in supply"));
        assert_eq!(fees, [Ok(Fee::Coinbase), Ok(fee)], "payment: −its fee delta");

        let over_supply = 21_000_000 * 100_000_000 + 1;
        let pq_over_supply = || transparent(vec![], vec![], vec![], vec![pq_output(over_supply)]);
        let spending = || transparent(vec![input.clone()], vec![output(850)], vec![], vec![]);
        let pq_spending = || transparent(vec![], vec![output(850)], vec![pq_input.clone()], vec![]);
        let ironwood_auth = || vec![V7AuthBundleBytes::Ironwood(one_action_auth())];
        type Refusal = fn(&V7ValidationError) -> bool;
        #[rustfmt::skip]
        let refused: [(&str, Vec<u8>, Refusal); 7] = [
            ("a PQ output > supply",
             written(20, &[(transparent_id, -over_supply)], vec![pq_over_supply()], vec![]),
             |r| matches!(r, V7ValidationError::Consensus(V7ConsensusError::InvalidPqOutputValue { index: 0 }))),
            ("bundle type 7's delta",
             written(20, &[(fee_id, -5), (7, 5)], vec![], vec![]),
             |r| matches!(r, V7ValidationError::UnknownBundleType { .. })),
            ("an Ironwood delta > supply",
             written(20, &[(ironwood_id, over_supply)], vec![ironwood.clone()], ironwood_auth()),
             |r| matches!(r, V7ValidationError::InvalidBundle { .. })),
            ("a delta without its bundle",
             written(20, &[(ironwood_id, 5), (fee_id, -5)], vec![], vec![]),
             |r| matches!(r, V7ValidationError::MissingEffectBundle { .. })),
            ("deltas that sum to 1",
             written(20, &[(transparent_id, 876), (fee_id, -875)], vec![spending()], vec![transparent_auth(1, 0)]),
             |r| matches!(r, V7ValidationError::Consensus(V7ConsensusError::ValueImbalance { sum: 1 }))),
            ("a coinbase's input",
             written(7, &[(coinbase_id, 500)], vec![spending(), coinbase_bundle()], vec![transparent_auth(1, 0)]),
             |r| matches!(r, V7ValidationError::Consensus(V7ConsensusError::CoinbaseTransparentInputs { tx_in_count: 1 }))),
            ("a coinbase's PQ input",
             written(7, &[(coinbase_id, 500)], vec![pq_spending(), coinbase_bundle()], vec![transparent_auth(0, 1)]),
             |r| matches!(r, V7ValidationError::Consensus(V7ConsensusError::CoinbaseTransparentInputs { tx_in_count: 1 }))),
        ];
        for (case, raw, is_the_rule) in refused {
            let decoded = decode_transaction(&raw).map(|tx| tx.txid);
            assert!(
                matches!(&decoded, Err(DecodeError::V7Rule(refused)) if is_the_rule(refused)),
                "{case}: {decoded:?}"
            );
            let submitted = decode_prepared(&raw).map(|(prepared, _)| prepared.txid);
            assert!(
                matches!(&submitted, Err(DecodeError::V7Rule(refused)) if is_the_rule(refused)),
                "{case}: refused on submission alike: {submitted:?}"
            );
        }
    }

    /// ZIP 203: expiry ≤ 499 999 999 prepares, one above is refused naming it
    #[test]
    fn expiry_at_the_zip_203_ceiling_prepares_and_one_above_is_refused() {
        let (_, at_ceiling) = raw_transaction(0, MAX_EXPIRY_HEIGHT);
        let (_, above) = raw_transaction(0, MAX_EXPIRY_HEIGHT + 1);

        let at_ceiling = decode_prepared(&at_ceiling).map(|(prepared, _)| prepared.expiry_height);
        let above = decode_prepared(&above).map(|(prepared, _)| prepared.expiry_height);

        let ceiling = BlockHeight::from(MAX_EXPIRY_HEIGHT);
        assert!(matches!(at_ceiling, Ok(Some(e)) if e == ceiling), "at ceiling: {at_ceiling:?}");
        assert!(
            matches!(above, Err(DecodeError::ExpiryHeight(e)) if e == MAX_EXPIRY_HEIGHT + 1),
            "ceiling + 1: {above:?}"
        );
    }

    /// `arb_tx` draw, its Debug a one-line summary (a full `Debug` = pages per shrink step)
    struct Arb(Librustzcash);

    impl std::fmt::Debug for Arb {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            let tx = &self.0;
            let transparent =
                tx.transparent_bundle().map_or((0, 0), |b| (b.vin().len(), b.vout().len()));
            let sapling = tx
                .sapling_bundle()
                .map_or((0, 0), |b| (b.shielded_spends().len(), b.shielded_outputs().len()));
            let orchard = tx.orchard_bundle().map_or(0, |b| b.actions().len());
            let ironwood = tx.ironwood_bundle().map_or(0, |b| b.actions().len());
            write!(
                f,
                "{:?} {:?} txid {} expiry {}: vin/vout {transparent:?}, sapling spends/outputs \
                 {sapling:?}, orchard actions {orchard}, ironwood actions {ironwood}",
                tx.version(),
                tx.consensus_branch_id(),
                tx.txid(),
                u32::from(tx.expiry_height()),
            )
        }
    }

    fn arb_any_served_format() -> impl proptest::strategy::Strategy<Value = Arb> {
        use proptest::strategy::Strategy;
        use zcash_primitives::transaction::testing::arb_tx;
        proptest::prop_oneof![
            arb_tx(BranchId::Sapling),
            arb_tx(BranchId::Nu5),
            arb_tx(BranchId::Nu6_3),
            arb_tx(BranchId::Nu8),
        ]
        .prop_map(Arb)
    }

    fn written(tx: &Librustzcash) -> Vec<u8> {
        let mut raw = Vec::new();
        tx.write(&mut raw).expect("a Vec takes every write");
        raw
    }

    /// `(nullifier, cmx)` per action + the bundle's value balance
    type Actions = (Vec<([u8; 32], [u8; 32])>, i64);

    proptest::proptest! {
        // arb_tx filters ~80 draws per case (signing-key prop_filter): reject cap scales w/ cases
        #![proptest_config(proptest::prelude::ProptestConfig {
            max_local_rejects: u32::MAX,
            ..proptest::prelude::ProptestConfig::with_cases(64)
        })]

        /// librustzcash-written txs of every format Zingod serves (Sapling v4, NU5 v5, NU6.3 v6
        /// with Ironwood, NU8 v7 with a ZIP 233 amount) decode to their source
        ///
        /// - v7: `arb_tx` keeps no consensus rule, so decode's verdict = librustzcash's typed
        ///   rules on the same bytes, and the fields compared = the projection `v7` alone
        #[test]
        fn transactions_decode_to_their_source(tx in arb_any_served_format()) {
            let (tx, raw) = (&tx.0, written(&tx.0));
            let compressed = read_whole(&raw).expect("librustzcash's byte tier reads its own bytes");

            let decoded = match compressed.body() {
                TransactionBodyBytes::V7(body) => {
                    let verdict = decode_transaction(&raw).map(|decoded| decoded.txid);
                    let typed = Librustzcash::read(&raw[..], tx.consensus_branch_id())
                        .expect("librustzcash reads its own bytes")
                        .check_v7_consensus_rules();
                    prop_assert_eq!(
                        verdict.is_ok(),
                        typed.is_ok(),
                        "v7 rules: zingod {:?} vs librustzcash's typed {:?}",
                        verdict,
                        typed
                    );
                    v7(compressed.txid(), body).expect("a v7 body projects")
                }
                _ => decode_transaction(&raw).expect("decodes"),
            };

            prop_assert_eq!(decoded.txid, tx.txid(), "txid: bytes vs the source's typed digest");
            let transparent = tx.transparent_bundle();
            let spent: Vec<OutPoint> = decoded.transparent.inputs.clone();
            let source_spent: Vec<OutPoint> =
                transparent.map_or(vec![], |b| b.vin().iter().map(|i| i.prevout().clone()).collect());
            prop_assert_eq!(spent, source_spent, "transparent prevouts, input order");
            let source_pq_spent: Vec<OutPoint> = transparent
                .map_or(vec![], |b| b.pq_inputs().iter().map(|i| i.prevout().clone()).collect());
            prop_assert_eq!(&decoded.transparent.pq_inputs, &source_pq_spent, "PQ prevouts");
            let source_vout = transparent.into_iter().flat_map(|b| b.vout()).map(|o| {
                TransparentOutput {
                    value: o.value(),
                    lock: TransparentLock::Script(o.script_pubkey().clone()),
                }
            });
            let source_pq_vout = transparent.into_iter().flat_map(|b| b.pq_outputs()).map(|o| {
                let lock =
                    PqLock { format: pq::Format::V0, scheme: o.scheme(), commitment: *o.commitment() };
                TransparentOutput { value: o.value(), lock: TransparentLock::Pq(lock) }
            });
            let source_outputs: Vec<TransparentOutput> = source_vout.chain(source_pq_vout).collect();
            prop_assert_eq!(
                &decoded.transparent.outputs,
                &source_outputs,
                "transparent outputs, outpoint order (legacy, then PQ)"
            );
            let removed = -i64::from(ZatBalance::from(tx.zip233_amount()));
            prop_assert_eq!(i64::from(decoded.zip233_delta), removed, "ZIP 233 delta (0 before v7)");
            let sapling = tx.sapling_bundle();
            let spends: Vec<_> = decoded.sapling.spends.iter().map(|s| s.nullifier.0).collect();
            let source_spends: Vec<_> = sapling
                .map_or(vec![], |b| b.shielded_spends().iter().map(|s| s.nullifier().0).collect());
            prop_assert_eq!(spends, source_spends, "sapling spend nullifiers");
            let cmus: Vec<_> = decoded.sapling.outputs.iter().map(|o| o.cmu.0).collect();
            let source_cmus: Vec<_> = sapling.map_or(vec![], |b| {
                b.shielded_outputs().iter().map(|o| o.cmu().to_bytes()).collect()
            });
            prop_assert_eq!(cmus, source_cmus, "sapling output cmus");
            let sapling_balance = sapling.map_or(0, |b| i64::from(*b.value_balance()));
            let decoded_balance = i64::from(decoded.sapling.value_balance);
            prop_assert_eq!(decoded_balance, sapling_balance, "sapling value balance");
            let source_actions = |bundle: Option<&orchard::Bundle<_, ZatBalance>>| -> Actions {
                let actions = bundle.map_or(vec![], |b| {
                    b.actions().iter().map(|a| (a.nullifier().to_bytes(), a.cmx().to_bytes())).collect()
                });
                (actions, bundle.map_or(0, |b| i64::from(*b.value_balance())))
            };
            let decoded_actions = |pool: &OrchardData| -> Actions {
                let actions = pool.actions.iter().map(|a| (a.nullifier.0, a.cmx.0)).collect();
                (actions, i64::from(pool.value_balance))
            };
            prop_assert_eq!(
                decoded_actions(&decoded.orchard),
                source_actions(tx.orchard_bundle()),
                "orchard (nullifier, cmx) per action, value balance"
            );
            prop_assert_eq!(
                decoded_actions(&decoded.ironwood),
                source_actions(tx.ironwood_bundle()),
                "ironwood (nullifier, cmx) per action, value balance"
            );
        }

        /// - submission facts = the source's own: txid, expiry (`0` = none), branch id only where
        ///   the format embeds one
        /// - refused: expiry past ZIP 203's ceiling, trailing or truncated bytes
        #[test]
        fn a_prepared_transaction_carries_its_own_txid_expiry_and_branch(
            tx in arb_any_served_format()
        ) {
            let (tx, raw) = (&tx.0, written(&tx.0));
            let expiry = u32::from(tx.expiry_height());

            // `prepared` itself: `arb_tx`'s v7 draws break ZIP 248 rules `decode_prepared` refuses
            let prepare = |raw: &[u8]| read_whole(raw).and_then(|tx| prepared(&tx));
            let prepared = prepare(&raw);

            if expiry > MAX_EXPIRY_HEIGHT {
                let refused = prepared.map(|p| p.txid);
                let named = matches!(refused, Err(DecodeError::ExpiryHeight(e)) if e == expiry);
                prop_assert!(named, "expiry {} past the ceiling: {:?}", expiry, refused);
                return Ok(());
            }
            let prepared = prepared.expect("expiry within ZIP 203: prepares");
            let reference = Librustzcash::read(&raw[..], tx.consensus_branch_id())
                .expect("librustzcash reads its own bytes");
            prop_assert_eq!(prepared.txid, reference.txid(), "txid");
            let stated = (expiry != 0).then_some(expiry);
            prop_assert_eq!(prepared.expiry_height.map(u32::from), stated, "expiry (0 = none)");
            let embeds = !matches!(tx.version(), TxVersion::Sprout(_) | TxVersion::V3 | TxVersion::V4);
            let branch = embeds.then(|| tx.consensus_branch_id());
            prop_assert_eq!(prepared.branch, branch, "branch id, embedded from v5 on");
            let padded = prepare(&[&raw[..], &[0]].concat()).map(|p| p.txid);
            let padded_named = matches!(padded, Err(DecodeError::Trailing(1)));
            prop_assert!(padded_named, "padded by 1 byte: {:?}", padded);
            let truncated = prepare(&raw[..raw.len() - 1]).map(|p| p.txid);
            let truncated_named = matches!(truncated, Err(DecodeError::Malformed(_)));
            prop_assert!(truncated_named, "last byte cut: {:?}", truncated);
        }
    }

    /// Push forms zcashd/zebra emit: `OP_n` for 1–16, minimal LE bytes above (sign byte at 128)
    #[test]
    fn bip34_heights_decode_in_every_push_form() {
        #[rustfmt::skip]
        let cases: [(&[u8], Option<u32>); 9] = [
            (&[0x51],                         Some(1)),
            (&[0x60],                         Some(16)),
            (&[0x01, 0x11],                   Some(17)),
            (&[0x02, 0x80, 0x00],             Some(128)),
            (&[0x03, 0x40, 0x42, 0x0f],       Some(1_000_000)),
            (&[0x03, 0x2f, 0x4f, 0x34],       Some(3_428_143)),
            (&[0x04, 0x00, 0x00, 0x80, 0x00], Some(8_388_608)),
            (&[0x03, 0x40, 0x42],             None),
            (&[0x00],                         None),
        ];
        for (script, height) in cases {
            assert_eq!(bip34_height(script), height, "script {script:02x?}");
        }
    }
}
