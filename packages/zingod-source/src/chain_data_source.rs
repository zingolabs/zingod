//! [`ChainDataSource`]: every question Zingod asks a trusted validator's RPC, one port
//!
//! - `Err(QueryError::Domain(_))` = the validator's answer (never worth asking again)
//! - `Err(QueryError::Unsupported)` = it has no such method (an older node: ask another)
//! - `Err(QueryError::NonDomain(_))` = no answer (unreachable, timed out, undecodable)
//! - batched questions: one `Result` per item inside the batch's own `NonDomainError`

use std::future::Future;

use zcash_protocol::consensus::BlockHeight;
use zcash_protocol::value::Zatoshis;
use zcash_protocol::{BlockHash, TxId};
use zingod_primitives::types::{Block, TransactionLocation};

use crate::{BlockchainInfo, NodeRelease, NonDomainError, PeerInfo, QueryError};

/// Trusted validator's RPC, as every Zingod consumer asks it
///
/// - production = `ZcashLegacyRpcClient` or `ZebraIndexerGrpcClient` (`zingod`'s
///   `validator_client`)
/// - tests = `ZcashLegacyRpcClient` against `testing::MockValidator`, `ZebraIndexerGrpcClient`
///   against a fake indexer (`tests/block_parity.rs`)
pub trait ChainDataSource: Send + Sync + 'static {
    /// `getblock <hash> 0`: best-chain block `hash`, decoded from consensus bytes
    fn get_block_by_hash(
        &self,
        hash: BlockHash,
    ) -> impl Future<Output = Result<Block, QueryError<GetBlockByHashError>>> + Send;

    /// `getblock <hash> 0`: best-chain block `hash`'s consensus bytes, undecoded (light client
    /// protocol v2 `GetBlock`: fields the domain [`Block`] drops)
    #[cfg(feature = "lcp-v2")]
    fn get_raw_block_by_hash(
        &self,
        hash: BlockHash,
    ) -> impl Future<Output = Result<Vec<u8>, QueryError<GetBlockByHashError>>> + Send;

    /// `getblock "<h>" 0` per height, batched: best-chain blocks, `heights` order, decoded
    ///
    /// - any height absent = `HeightNotFound` for it (batch = all or nothing)
    fn get_blocks_by_height(
        &self,
        heights: &[BlockHeight],
    ) -> impl Future<Output = Result<Vec<Block>, QueryError<GetAtHeightError>>> + Send;

    /// `getblockheader <height> false` per height, batched: ancestry + raw headers, no bodies
    ///
    /// - one item per height, `heights` order
    fn get_block_links(
        &self,
        heights: &[BlockHeight],
    ) -> impl Future<Output = Result<BlockLinks, NonDomainError>> + Send;

    /// Poll in one round trip (the poll composition's one home)
    ///
    /// - `getblockchaininfo` + `getrawmempool true` + `getblockhash <h>` per `holds` height
    /// - with `metadata`: `getpeerinfo` + `getinfo` + `getdeprecationinfo` too ([`Telemetry`])
    /// - `Err` = no tip read (transport, or the info unparseable)
    fn get_poll_reading(
        &self,
        metadata: bool,
        holds: &[BlockHeight],
    ) -> impl Future<Output = Result<PollReading, NonDomainError>> + Send;

    /// `getrawtransaction <txid> 0` per listed mempool transaction, batched by `encoded_len`
    ///
    /// - one item per entry, `listed` order
    fn get_raw_mempool_transactions(
        &self,
        listed: &[MempoolListed],
    ) -> impl Future<Output = Result<RawMempoolTransactions, NonDomainError>> + Send;

    /// `getrawtransaction <txid> 1`: bytes + where it was found (mined vs mempool)
    fn get_transaction(
        &self,
        txid: TxId,
    ) -> impl Future<Output = Result<TransactionResponse, QueryError<GetTransactionError>>> + Send;

    /// `sendrawtransaction`: the one write
    ///
    /// - not idempotent (an error ≠ proof an earlier attempt went unaccepted)
    fn send_raw_transaction(
        &self,
        transaction: Vec<u8>,
    ) -> impl Future<Output = Result<TxId, QueryError<SendRawTransactionError>>> + Send;

    /// `checkadmission`: `sendrawtransaction`'s verdict, nothing admitted or relayed
    ///
    /// - zebra fork only (zcashd + stock zebrad: `Unsupported`)
    fn check_admission(
        &self,
        transaction: Vec<u8>,
    ) -> impl Future<Output = Result<TxId, QueryError<SendRawTransactionError>>> + Send;
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum GetAtHeightError {
    #[error("no block at height {0}")]
    HeightNotFound(BlockHeight),
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum GetBlockByHashError {
    #[error("block not found: {0}")]
    NotFound(BlockHash),
}

/// Best-chain block at a height: its consensus header bytes as served
///
/// - undecoded, unhashed (the header chain decodes once, on receipt)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockLink {
    pub header: Vec<u8>,
}

pub type BlockLinks = Vec<Result<BlockLink, GetAtHeightError>>;

/// Poll batch answers (`info` = tip the listing is tagged with)
///
/// - `held[i]` = its best-chain hash at `holds[i]`
/// - `HeightNotFound` = above its tip
/// - `NonDomain` = that item unanswered (rest of the poll stands)
#[derive(Debug)]
pub struct PollReading {
    pub info: BlockchainInfo,
    pub listing: Result<Vec<MempoolListed>, GetMempoolListingError>,
    pub held: Vec<Result<BlockHash, QueryError<GetAtHeightError>>>,
    pub metadata: Option<MetadataReading>,
}

/// Metadata poll: what answered + each failed read, named (a failure never fails the poll)
#[derive(Debug)]
pub struct MetadataReading {
    pub answered: Telemetry,
    pub failed: Vec<(&'static str, NonDomainError)>,
}

/// One validator's telemetry (`None` = unread: never answered, or its read failed)
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Telemetry {
    pub peers: Option<Vec<PeerInfo>>,
    pub release: Option<NodeRelease>,
}

impl Telemetry {
    /// `newer`'s answered reads over these (an unread one keeps the last)
    pub fn absorb(&mut self, newer: Telemetry) {
        let Telemetry { peers, release } = newer;
        self.peers = peers.or(self.peers.take());
        self.release = release.or(self.release.take());
    }
}

/// - `Unavailable` = no mempool on the node (no `getrawmempool`): stop asking
/// - `Inactive` = off until the node reaches the network tip (its own tip still valid)
#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum GetMempoolListingError {
    #[error("mempool unavailable")]
    Unavailable,
    #[error("mempool inactive: validator catching up to the network tip")]
    Inactive,
}

/// `fee` = what the validator computed admitting it (its UTXO set, not ours)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MempoolListed {
    pub txid: TxId,
    pub fee: Zatoshis,
    pub encoded_len: u32,
}

/// `NotFound` = mined or evicted between listing and fetch (normal race: skip it)
#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum GetRawMempoolTransactionError {
    #[error("transaction {0} not in mempool")]
    NotFound(TxId),
}

pub type RawMempoolTransactions = Vec<Result<Vec<u8>, GetRawMempoolTransactionError>>;

#[derive(Debug, Clone)]
pub struct TransactionResponse {
    pub bytes: Vec<u8>,
    pub location: TransactionLocation,
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum GetTransactionError {
    #[error("transaction not found: {0}")]
    NotFound(TxId),
}

/// Verdict on the transaction, as the validator's JSON-RPC error spelled it (`code` = its own)
///
/// - `Malformed`, `Expired` = also judged here before any validator (bytes, verified best)
#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum SendRawTransactionError {
    #[error("malformed transaction: {0}")]
    Malformed(String),
    #[error("expired transaction: {0}")]
    Expired(String),
    #[error("rejected by validator ({code}): {message}")]
    Rejected { code: i32, message: String },
}

/// JSON-RPC `RPC_TRANSACTION_ALREADY_IN_CHAIN`
const ALREADY_IN_CHAIN: i32 = -27;

/// Reasons naming a transaction the validator holds or mined
///
/// - zebrad/src/components/mempool/error.rs (`InMempool`, `AlreadyQueued`), storage.rs (`Mined`)
const KNOWN: [&str; 3] = [
    "transaction already exists in mempool",
    "already queued for download",
    "transaction was committed to the best chain",
];

/// Reasons naming an expiry the validator's own tip reached
///
/// - zebra-consensus `ExpiredTransaction`, zebrad mempool `Expired`, zcashd's reject reason
const EXPIRED: [&str; 3] = [
    "greater than its expiry",
    "best chain tip has reached transaction expiry height",
    "tx-overwinter-expired",
];

/// Reasons naming a spend the best chain or the mempool already holds
///
/// - zebrad mempool `SpendConflict`, `DuplicateSpend`; zebra-state + zebra-consensus
///   `Duplicate*Nullifier`, `DuplicateTransparentSpend`, `MissingTransparentOutput`; zcashd's
const DOUBLE_SPEND: [&str; 4] = [
    "has already spent some of its inputs",
    "inputs were spent, or nullifiers were revealed, in the best chain",
    "double-spend",
    "bad-txns-inputs-spent",
];

/// Why a submission was refused, as far as its verdict names it:
/// [`SendRawTransactionError::cause`] (`Other` = any other refusal, a fee too low included: no
/// verdict's text prices a fee)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectionCause {
    AlreadyKnown,
    Expired,
    DoubleSpend,
    Other,
}

impl SendRawTransactionError {
    /// JSON-RPC code of the verdict (`Malformed` = `-22`, `RPC_DESERIALIZATION_ERROR`; `Expired`
    /// = `-25`, zebrad's own for a consensus-invalid transaction)
    pub fn code(&self) -> i32 {
        match self {
            Self::Malformed(_) => -22,
            Self::Expired(_) => -25,
            Self::Rejected { code, .. } => *code,
        }
    }

    /// Validator's reason, verbatim
    pub fn message(&self) -> &str {
        match self {
            Self::Malformed(message) | Self::Expired(message) => message,
            Self::Rejected { message, .. } => message,
        }
    }

    /// A validator's verdict by its code + reason (no typed cause on the wire), first table hit
    /// in the order known, expired, double spend; anything else = `Other`
    pub fn cause(&self) -> RejectionCause {
        let (code, reason) = match self {
            Self::Malformed(_) => return RejectionCause::Other,
            Self::Expired(_) => return RejectionCause::Expired,
            Self::Rejected { code, message } => (*code, message),
        };
        let names = |table: &[&str]| table.iter().any(|phrase| reason.contains(phrase));
        if code == ALREADY_IN_CHAIN || names(&KNOWN) {
            RejectionCause::AlreadyKnown
        } else if names(&EXPIRED) {
            RejectionCause::Expired
        } else if names(&DOUBLE_SPEND) {
            RejectionCause::DoubleSpend
        } else {
            RejectionCause::Other
        }
    }
}

#[cfg(test)]
mod tests {
    use super::RejectionCause::{AlreadyKnown, DoubleSpend, Expired, Other};
    use super::SendRawTransactionError::{self, Malformed, Rejected};

    /// zebrad's + zcashd's reasons as their sources spell them → the cause each names; a reason
    /// no table holds (a fee refusal, a missing-or-spent input included) = `Other`
    #[test]
    fn a_verdicts_cause_is_read_off_its_code_and_reason() {
        let cached = |inner: &str| {
            format!(
                "any transaction with the same effects will be rejected from the mempool until \
                 the next chain tip block: {inner}"
            )
        };
        let context = |inner: &str| {
            format!("could not contextually validate transaction on best chain: {inner}")
        };
        let zip317 = |inner: &str| {
            format!(
                "failed to verify ZIP-317 transaction rules, transaction was not inserted to \
                 mempool: {inner}"
            )
        };
        let spent_in_mempool = "transaction rejected because another transaction in the mempool \
                                has already spent some of its inputs";
        let spent_on_chain =
            "transaction inputs were spent, or nullifiers were revealed, in the best chain";
        let nullifier = "orchard double-spend: duplicate nullifier: Nullifier(0x01), in finalized \
                         state: true";
        let past_expiry = "transaction must not be mined at a block Height(7) greater than its \
                           expiry Height(6), failing transaction 00ab";
        let no_utxo = "could not find transparent input UTXO in the best chain or mempool";
        #[rustfmt::skip]
        let verdicts = [
            // code, reason, cause
            (-27, "transaction already in block chain".to_owned(),                   AlreadyKnown),
            (-27, String::new(),                                                     AlreadyKnown),
            (-1,  "transaction already exists in mempool".to_owned(),                AlreadyKnown),
            (-1,  "transaction dropped because it is already queued for download".to_owned(), AlreadyKnown),
            (-1,  cached("transaction was committed to the best chain"),             AlreadyKnown),
            (-25, past_expiry.to_owned(),                                            Expired),
            (-1,  cached("best chain tip has reached transaction expiry height"),    Expired),
            (-26, "tx-overwinter-expired".to_owned(),                                Expired),
            (-1,  cached(spent_in_mempool),                                          DoubleSpend),
            (-1,  cached(spent_on_chain),                                            DoubleSpend),
            (-25, context(nullifier),                                                DoubleSpend),
            (-25, "bad-txns-inputs-spent".to_owned(),                                DoubleSpend),
            (-25, zip317("Unpaid actions is higher than the limit"),                 Other),
            (-25, zip317("Transaction fee is below the minimum fee rate"),           Other),
            (-25, no_utxo.to_owned(),                                                Other),
            (-25, "failed to validate tx: bad-txns-inputs-missingorspent".to_owned(), Other),
            (-1,  "transaction is non-standard".to_owned(),                          Other),
            (-25, "transaction uses an incorrect consensus branch id".to_owned(),    Other),
        ];
        for (code, message, cause) in verdicts {
            let verdict = Rejected { code, message: message.clone() };
            assert_eq!(verdict.cause(), cause, "{code} {message:?}");
        }

        let judged_here = [
            (Malformed("failed to fill whole buffer".into()), -22, Other),
            (SendRawTransactionError::Expired("tx-expiring-soon: 5 below 6".into()), -25, Expired),
        ];
        for (verdict, code, cause) in judged_here {
            assert_eq!((verdict.code(), verdict.cause()), (code, cause), "{verdict}");
        }
    }
}
