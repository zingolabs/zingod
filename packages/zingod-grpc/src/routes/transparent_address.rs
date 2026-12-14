//! Transparent-address methods: utxos and balances from the index, `GetTaddressTransactions`
//! (index names the txids, a validator supplies the bytes), all as of the served tip
//!
//! - an address = a legacy t-address or a PQ lookup address ([`decode_receiver`]), mixed freely

use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::Arc;

use zcash_protocol::consensus::NetworkType;
use zcash_protocol::value::{ZatBalance, Zatoshis};
use zcash_script::script::Evaluable;
use zingod_grpc_snapshot::GrpcSnapshot;
use zingod_index_transparent_address::{
    AddressUtxo, Receiver, ServeError, TransparentAddressReader,
};
use zingod_persistence::{OverlayView, PinnedView};
use zingod_proto::proto::service;
use zingod_source::ChainDataSource;
use zingod_traffic::TrafficBalancer;

use futures::StreamExt as _;
use http::Response;
use tonic::{body::Body, Status};

use super::address::{decode_receiver, encode_pq_lookup_address, MAX_ADDRESS_CHARS};
use super::args;
use crate::read_pool::ReadPool;
use crate::wire::{self, frame, streamed_response, unary_response};

/// One request's transparent-address index: the reader (as of the served tip, row-capped) + the
/// network its addresses parse in
pub(crate) struct AddressIndex<V> {
    pub(crate) reader: TransparentAddressReader<OverlayView<V>>,
    pub(crate) network: NetworkType,
    pub(crate) reads: ReadPool,
}

/// `GetAddressUtxos`: every utxo in one list message
pub(crate) async fn get_address_utxos<V: PinnedView>(
    address_index: AddressIndex<V>,
    request: service::GetAddressUtxosArg,
) -> Result<Response<Body>, Status> {
    let address_utxos = address_utxos(address_index, &request).await?;
    let reply = service::GetAddressUtxosReplyList { address_utxos };
    Ok(unary_response(wire::frame(&reply)))
}

/// `GetAddressUtxosStream`: one message per utxo
pub(crate) async fn get_address_utxos_stream<V: PinnedView>(
    address_index: AddressIndex<V>,
    request: service::GetAddressUtxosArg,
) -> Result<Response<Body>, Status> {
    let address_utxos = address_utxos(address_index, &request).await?;
    Ok(streamed_response(address_utxos.iter().map(wire::frame).collect()))
}

/// `GetTaddressBalance`: one `AddressList`, one total
pub(crate) async fn get_taddress_balance<V: PinnedView>(
    address_index: AddressIndex<V>,
    address_list: service::AddressList,
) -> Result<Response<Body>, Status> {
    let balance = total_balance(address_index, &address_list.addresses).await?;
    Ok(unary_response(wire::frame(&balance)))
}

/// `GetTaddressBalanceStream`: client-streaming (one framed `Address` each), one total
pub(crate) async fn get_taddress_balance_stream<V: PinnedView>(
    address_index: AddressIndex<V>,
    streamed: Vec<service::Address>,
) -> Result<Response<Body>, Status> {
    let addresses: Vec<String> = streamed.into_iter().map(|one| one.address).collect();

    let balance = total_balance(address_index, &addresses).await?;
    Ok(unary_response(wire::frame(&balance)))
}

/// `GetTaddressTransactions`: the index names the txids, a validator (else the peers' blocks)
/// supplies each one's bytes
pub(crate) async fn get_taddress_transactions<S: ChainDataSource, V: PinnedView>(
    address_index: AddressIndex<V>,
    validators: TrafficBalancer<S>,
    grpc_snapshot: Arc<GrpcSnapshot<V>>,
    filter: service::TransparentAddressBlockFilter,
) -> Result<Response<Body>, Status> {
    let reads = address_index.reads.clone();
    let txids = address_txids(address_index, filter).await?;
    Ok(streamed_raw_transactions(txids, validators, grpc_snapshot, reads))
}

/// Utxos of every requested address at or above `startHeight`, height order, capped at
/// `maxEntries` (shared by `GetAddressUtxos` and its stream)
///
/// - receiver spelled twice (case, metadata items) = asked once, answered as first spelled
/// - `maxEntries` bounds the index walk too (`first_utxos_of`), not only the reply
async fn address_utxos<V: PinnedView>(
    address_index: AddressIndex<V>,
    request: &service::GetAddressUtxosArg,
) -> Result<Vec<service::GetAddressUtxosReply>, Status> {
    let from = args::height(request.start_height, "startHeight")?;
    let max_entries = usize::try_from(request.max_entries).expect("u32 fits usize");
    let max_entries = NonZeroUsize::new(max_entries);
    let network = address_index.network;
    let mut asked: Vec<(&str, Receiver)> = Vec::new();
    let mut seen = HashSet::new();
    for encoded in &request.addresses {
        let receiver = receiver(encoded, network)?;
        if seen.insert(receiver) {
            asked.push((encoded, receiver));
        }
    }

    let receivers: Vec<Receiver> = asked.iter().map(|(_, receiver)| *receiver).collect();
    let reader = address_index.reader;
    let walk = address_index.reads.scan(move || match max_entries {
        Some(max_entries) => reader.first_utxos_of(&receivers, from, max_entries),
        None => reader.utxos_of(&receivers, from),
    });
    let utxos_per_receiver = walk.await?.map_err(serve_error_status)?;

    let mut address_utxos = Vec::new();
    for ((encoded, receiver), utxos) in asked.iter().zip(utxos_per_receiver) {
        let owner = utxo_owner(encoded, receiver, network);
        for utxo in &utxos {
            address_utxos.push(address_utxo_message(&owner, utxo));
        }
    }

    // `GetAddressUtxosArg` = height-ordered results (a per-address walk is, per address only)
    address_utxos.sort_by(|left, right| {
        (left.height, &left.txid, left.index).cmp(&(right.height, &right.txid, right.index))
    });
    if let Some(max_entries) = max_entries {
        address_utxos.truncate(max_entries.get());
    }
    Ok(address_utxos)
}

/// Sum over the distinct receivers (a repeated address counts once, however it is spelled)
///
/// - sum past `MAX_MONEY` = `FAILED_PRECONDITION`, as [`serve_error_status`]
async fn total_balance<V: PinnedView>(
    address_index: AddressIndex<V>,
    addresses: &[String],
) -> Result<service::Balance, Status> {
    let distinct: Vec<Receiver> = addresses
        .iter()
        .map(|encoded| receiver(encoded, address_index.network))
        .collect::<Result<HashSet<_>, _>>()?
        .into_iter()
        .collect();

    let reader = address_index.reader;
    let balances = address_index.reads.scan(move || reader.balances(&distinct)).await?;
    let total = balances.map_err(serve_error_status)?.into_iter().sum::<Option<Zatoshis>>();
    let total = total.ok_or_else(|| {
        Status::failed_precondition("these addresses' unspent total exceeds the money supply")
    })?;
    Ok(service::Balance { value_zat: i64::from(ZatBalance::from(total)) })
}

/// Txids touching the filter's address within its range, height order
async fn address_txids<V: PinnedView>(
    address_index: AddressIndex<V>,
    filter: service::TransparentAddressBlockFilter,
) -> Result<Vec<zcash_protocol::TxId>, Status> {
    let receiver = receiver(&filter.address, address_index.network)?;
    let range = filter.range.ok_or_else(|| Status::invalid_argument("range is required"))?;
    let bound = |id: Option<service::BlockId>, field: &str| {
        let id =
            id.ok_or_else(|| Status::invalid_argument(format!("range.{field} is required")))?;
        args::height(id.height, field)
    };
    let (start, end) = args::ordered(bound(range.start, "start")?, bound(range.end, "end")?)?;

    let reader = address_index.reader;
    let touching = address_index.reads.scan(move || reader.transactions(&receiver, start, end));
    touching.await?.map_err(serve_error_status)
}

/// One `RawTransaction` per txid, fetched lazily
///
/// - one fetch per poll (busy address = thousands)
/// - client that stops reading stops the round trips (HTTP/2 flow control paces)
fn streamed_raw_transactions<S: ChainDataSource, V: PinnedView>(
    txids: Vec<zcash_protocol::TxId>,
    validators: TrafficBalancer<S>,
    grpc_snapshot: Arc<GrpcSnapshot<V>>,
    reads: ReadPool,
) -> Response<Body> {
    let transactions = futures::stream::iter(txids).then(move |txid| {
        let (validators, grpc_snapshot) = (validators.clone(), Arc::clone(&grpc_snapshot));
        let reads = reads.clone();
        async move {
            let snapshot = &grpc_snapshot;
            let fetched =
                super::transactions::fetch_raw_transaction(&validators, snapshot, &reads, txid)
                    .await;
            fetched.map(|transaction| frame(&transaction))
        }
    });
    wire::streaming(transactions)
}

/// - `SupplyExceeded` = indexed chain pays past `MAX_MONEY` (block content, never a server bug):
///   unanswerable until that chain is replaced, so no retry code
fn serve_error_status(error: ServeError) -> Status {
    match &error {
        ServeError::SupplyExceeded => Status::failed_precondition(error.to_string()),
        ServeError::TooManyRows { .. } => Status::resource_exhausted(error.to_string()),
    }
}

/// `encoded` → its [`Receiver`], a rejection = `INVALID_ARGUMENT` naming the address
///
/// - named by its first `MAX_ADDRESS_CHARS` (an over-long string never fills the status trailer)
fn receiver(encoded: &str, network: NetworkType) -> Result<Receiver, Status> {
    decode_receiver(encoded, network).map_err(|rejected| {
        let named: String = encoded.chars().take(MAX_ADDRESS_CHARS).collect();
        Status::invalid_argument(format!("address {named}: {rejected}"))
    })
}

/// Per-receiver fields of its every `GetAddressUtxosReply` (the rest left default)
///
/// - legacy: address as the client spelled it, its `scriptPubKey` rebuilt, no `pq`
/// - PQ: canonical lookup address, no script, `pq` present (format 0 = proto3 default, so presence
///   is the client's test)
fn utxo_owner(
    encoded: &str,
    receiver: &Receiver,
    network: NetworkType,
) -> service::GetAddressUtxosReply {
    match receiver {
        Receiver::Address(address) => service::GetAddressUtxosReply {
            address: encoded.to_owned(),
            script: address.script().to_bytes(),
            ..Default::default()
        },
        Receiver::Pq(lock) => service::GetAddressUtxosReply {
            address: encode_pq_lookup_address(lock.scheme, &lock.commitment, network),
            pq: Some(service::PqOutputData {
                format: u32::from(lock.format.to_byte()),
                scheme: u32::from(lock.scheme.to_byte()),
                commitment: lock.commitment.as_bytes().to_vec(),
            }),
            ..Default::default()
        },
    }
}

/// Domain utxo → wire `GetAddressUtxosReply` of `owner` ([`utxo_owner`])
fn address_utxo_message(
    owner: &service::GetAddressUtxosReply,
    utxo: &AddressUtxo,
) -> service::GetAddressUtxosReply {
    service::GetAddressUtxosReply {
        txid: utxo.outpoint.hash().to_vec(),
        index: i32::try_from(utxo.outpoint.n())
            .expect("stored vout < 2^31 (outputs per tx bounded by MAX_BLOCK_BYTES)"),
        value_zat: i64::from(ZatBalance::from(utxo.value)),
        height: u64::from(utxo.height),
        ..owner.clone()
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use prost::Message as _;
    use tonic::Code;
    use tower::Service as _;
    use zcash_transparent::bundle::OutPoint;
    use zingod_chainview::TrustedValidatorSet;
    use zingod_proto::proto::service;
    use zingod_source::testing::{p2pkh, raw_transparent, MockChain};
    use zingod_sync::IndexKind;

    use crate::service::Method;
    use crate::testing::{
        answer, decode_frames, dispatch, fixed_snapshots, framed_request, indexed, routes_over,
        routes_serving, MAINNET,
    };

    // `t1Hsc…` = hash160 `00…00`, `t3Mg6…` = p2sh `22…22` (base58check, mainnet prefixes)
    const ALICE: &str = "t1Hsc1LR8yKnbbe3twRp88p6vFfC5t7DLbs";
    const BOB: &str = "t3Mg6o2UpMFVtrzqGs7f2VTS6DaiPnFT5rL";

    fn bob_p2sh() -> zcash_transparent::address::Script {
        use zcash_script::script::Code;
        zcash_transparent::address::Script(Code([&[0xa9, 0x14][..], &[0x22; 20], &[0x87]].concat()))
    }

    fn utxos_of(address: &str, max_entries: u32) -> Bytes {
        let addresses = vec![address.to_owned()];
        service::GetAddressUtxosArg { addresses, start_height: 0, max_entries }
            .encode_to_vec()
            .into()
    }

    /// Script + address rebuilt, height order; the stream joins its ready replies into one data
    /// frame (lightwalletd #593)
    #[tokio::test]
    async fn get_address_utxos_lists_an_addresss_unspent_outputs_in_height_order_in_both_shapes() {
        // 1: coinbase funds the miner 870; 2: alice 500 + change 370; 3: the change to alice
        let (alice, miner) = (p2pkh([0x00; 20]), p2pkh([0x33; 20]));
        let mut chain = MockChain::regtest().network(MAINNET);
        let funded = chain.mine(|b| b.coinbase(|c| c.pay(&miner, 870)));
        let (first, first_raw) =
            raw_transparent(&[chain.output(funded, 0, 0)], &[(&alice, 500), (&miner, 370)]);
        chain.mine(|b| b.raw_tx(first_raw));
        let (second, second_raw) =
            raw_transparent(&[OutPoint::new(first.into(), 1)], &[(&alice, 370)]);
        let tip = chain.mine(|b| b.raw_tx(second_raw));
        let views = vec![indexed(IndexKind::TransparentAddress, &chain, tip)];
        let snapshots = fixed_snapshots(&chain, tip, views, TrustedValidatorSet::default(), &[]);
        let mut router =
            dispatch(routes_serving(MAINNET, &[IndexKind::TransparentAddress], snapshots));
        let mut call = async |method, message| {
            let response = router.call(framed_request(method, message)).await.expect("infallible");
            let in_headers = response.headers().get("grpc-status").cloned();
            let (chunks, status) = answer(response).await;
            assert_eq!(status.code(), Code::Ok, "{method:?}: {status:?}");
            assert_eq!(in_headers, None, "{method:?}: status beside a body in headers = malformed");
            chunks
        };
        let utxo = |txid: zcash_protocol::TxId, value_zat, height| service::GetAddressUtxosReply {
            address: ALICE.to_owned(),
            txid: txid.as_ref().to_vec(),
            index: 0,
            script: alice.0 .0.clone(),
            value_zat,
            height,
            pq: None,
        };
        let alices = vec![utxo(first, 500, 2), utxo(second, 370, 3)];

        let listed = call(Method::GetAddressUtxos, utxos_of(ALICE, 0)).await;
        let capped = call(Method::GetAddressUtxos, utxos_of(ALICE, 1)).await;
        let streamed = call(Method::GetAddressUtxosStream, utxos_of(ALICE, 0)).await;

        let list = |chunks: Vec<Bytes>| {
            let lists = decode_frames::<service::GetAddressUtxosReplyList>(&chunks.concat());
            lists.into_iter().map(|list| list.address_utxos).collect::<Vec<_>>()
        };
        assert_eq!(
            list(listed),
            std::slice::from_ref(&alices),
            "GetAddressUtxos: one list message"
        );
        assert_eq!(list(capped), [alices[..1].to_vec()], "maxEntries 1: the oldest kept");
        assert_eq!(streamed.len(), 1, "two ready replies, one data frame: {streamed:?}");
        let streamed = decode_frames::<service::GetAddressUtxosReply>(&streamed.concat());
        assert_eq!(streamed, alices, "GetAddressUtxosStream: one reply per utxo");
    }

    /// Unparseable address = refused, never an empty answer (a gap-limit walk would read "no
    /// history")
    #[tokio::test]
    async fn get_taddress_balance_sums_each_distinct_address_once_in_both_shapes() {
        // 1: coinbase funds the miner 870; 2: alice 500, bob 70, change 300
        let (alice, miner) = (p2pkh([0x00; 20]), p2pkh([0x33; 20]));
        let mut chain = MockChain::regtest().network(MAINNET);
        let funded = chain.mine(|b| b.coinbase(|c| c.pay(&miner, 870)));
        let pays = [(&alice, 500), (&bob_p2sh(), 70), (&miner, 300)];
        let (_, paying) = raw_transparent(&[chain.output(funded, 0, 0)], &pays);
        let tip = chain.mine(|b| b.raw_tx(paying));
        let views = vec![indexed(IndexKind::TransparentAddress, &chain, tip)];
        let snapshots = fixed_snapshots(&chain, tip, views, TrustedValidatorSet::default(), &[]);
        let mut router =
            dispatch(routes_serving(MAINNET, &[IndexKind::TransparentAddress], snapshots));
        let mut balance = async |request| {
            let (chunks, status) = answer(router.call(request).await.expect("infallible")).await;
            let balances = decode_frames::<service::Balance>(&chunks.concat());
            (status, balances.into_iter().map(|balance| balance.value_zat).collect::<Vec<_>>())
        };
        let list = |addresses: &[&str]| {
            let addresses = addresses.iter().map(|at| (*at).to_owned()).collect();
            framed_request(
                Method::GetTaddressBalance,
                service::AddressList { addresses }.encode_to_vec().into(),
            )
        };
        let mut streamed = Vec::new();
        for address in [ALICE, BOB] {
            let message = service::Address { address: address.to_owned() };
            zingod_proto::frame::frame_into(&mut streamed, |out| message.encode_raw(out));
        }
        let client_stream = || {
            let mut request = http::Request::builder()
                .uri(format!("http://localhost{}", Method::GetTaddressBalanceStream.path()))
                .body(http_body_util::Full::new(Bytes::from(streamed.clone())))
                .expect("request");
            crate::service::Rpc::resolve(&mut request);
            request
        };

        let (status, listed) = balance(list(&[ALICE, BOB, ALICE])).await;
        assert_eq!(
            (status.code(), listed),
            (Code::Ok, vec![570]),
            "alice 500 + bob 70, alice once: {status:?}"
        );
        let (status, streamed) = balance(client_stream()).await;
        assert_eq!(
            (status.code(), streamed),
            (Code::Ok, vec![570]),
            "client-streamed alice, bob: {status:?}"
        );

        let (refused, none) = balance(list(&["not-an-address"])).await;
        assert_eq!((refused.code(), none), (Code::InvalidArgument, vec![]), "{refused:?}");
        let names_it = refused.message().starts_with("address not-an-address: ");
        assert!(names_it, "refusal names the address: {:?}", refused.message());
    }

    /// Index names the txids, the validator supplies the bytes + height
    #[tokio::test]
    async fn get_taddress_transactions_streams_each_of_an_addresss_txs_from_the_validator() {
        // 1: coinbase funds the miner 870; 2: alice 500 + change 370; 3: the change to alice
        let (alice, miner) = (p2pkh([0x00; 20]), p2pkh([0x33; 20]));
        let mut chain = MockChain::regtest().network(MAINNET);
        let funded = chain.mine(|b| b.coinbase(|c| c.pay(&miner, 870)));
        let (first, first_raw) =
            raw_transparent(&[chain.output(funded, 0, 0)], &[(&alice, 500), (&miner, 370)]);
        chain.mine(|b| b.raw_tx(first_raw.clone()));
        let (_, second_raw) = raw_transparent(&[OutPoint::new(first.into(), 1)], &[(&alice, 370)]);
        let tip = chain.mine(|b| b.raw_tx(second_raw.clone()));
        let node = chain.validator(tip);
        let indexes = [IndexKind::TransparentAddress];
        let (routes, balancing, _never_polled) = routes_over(&node, MAINNET, &indexes);
        let views = vec![indexed(IndexKind::TransparentAddress, &chain, tip)];
        let grpc_snapshots =
            fixed_snapshots(&chain, tip, views, TrustedValidatorSet::default(), &[]);
        let cancel = tokio_util::sync::CancellationToken::new();
        tokio::spawn(balancing.run(cancel.child_token()));
        let mut router = dispatch(crate::service::RouteDeps { grpc_snapshots, ..routes });
        let at = |height| Some(service::BlockId { height, hash: Vec::new() });
        let range = Some(service::BlockRange { start: at(0), end: at(3), pool_types: Vec::new() });
        let filter = service::TransparentAddressBlockFilter { address: ALICE.to_owned(), range };

        let alices = vec![
            service::RawTransaction { data: first_raw.into(), height: 2 },
            service::RawTransaction { data: second_raw.into(), height: 3 },
        ];
        for method in [Method::GetTaddressTransactions, Method::GetTaddressTxids] {
            let response = router.call(framed_request(method, filter.encode_to_vec().into())).await;

            let (chunks, status) = answer(response.expect("infallible")).await;
            assert_eq!(status.code(), Code::Ok, "{method:?}: {status:?}");
            let streamed = decode_frames::<service::RawTransaction>(&chunks.concat());
            assert_eq!(streamed, alices, "{method:?}: alice's 2, height order, validator bytes");
        }
        cancel.cancel();
    }

    /// PQ lookup address (ZIP 273 lock `cc…cc` under Bonsai), asked in uppercase
    ///
    /// - 1: coinbase funds the miner 1,000
    /// - 2: a v7 pays alice 300 (outpoint 0) and the lock 400 + 200 (outpoints 1, 2)
    /// - 3: a v7 spends outpoint 2 by a post-quantum input, pays the lock 150 (outpoint 0)
    /// - utxos: canonical address, no script, `pq` present, beside alice's legacy one
    /// - utxos + balance: the lock once, however spelled
    /// - history of 3..=3 = the spend of an output created before the range, once
    #[tokio::test]
    async fn a_pq_lookup_address_answers_its_locks_utxos_balance_and_history() {
        use zcash_transparent::bundle::pq;
        use zingod_primitives::types::PqLock;
        use zingod_source::testing::raw_v7_transparent;

        let lock = PqLock {
            format: pq::Format::V0,
            scheme: pq::Scheme::BONSAI,
            commitment: pq::Commitment::from_bytes([0xcc; 32]),
        };
        let canonical = super::encode_pq_lookup_address(lock.scheme, &lock.commitment, MAINNET);
        let shouted = canonical.to_uppercase();
        let (alice, miner) = (p2pkh([0x00; 20]), p2pkh([0x33; 20]));
        let mut chain = MockChain::regtest().network(MAINNET);
        let funded = chain.mine(|b| b.coinbase(|c| c.pay(&miner, 1_000)));
        let (funding, funding_raw) = raw_v7_transparent(
            &[chain.output(funded, 0, 0)],
            &[(&alice, 300)],
            &[],
            &[(lock, 400), (lock, 200)],
            100,
        );
        chain.mine(|b| b.raw_tx(funding_raw.clone()));
        let locked = OutPoint::new(funding.into(), 2);
        let (moving, moving_raw) = raw_v7_transparent(&[], &[], &[locked], &[(lock, 150)], 50);
        let tip = chain.mine(|b| b.raw_tx(moving_raw.clone()));
        let node = chain.validator(tip);
        let indexes = [IndexKind::TransparentAddress];
        let (routes, balancing, _never_polled) = routes_over(&node, MAINNET, &indexes);
        let views = vec![indexed(IndexKind::TransparentAddress, &chain, tip)];
        let grpc_snapshots =
            fixed_snapshots(&chain, tip, views, TrustedValidatorSet::default(), &[]);
        let cancel = tokio_util::sync::CancellationToken::new();
        tokio::spawn(balancing.run(cancel.child_token()));
        let mut router = dispatch(crate::service::RouteDeps { grpc_snapshots, ..routes });
        let mut call = async |method, message: Vec<u8>| {
            let response = router.call(framed_request(method, message.into())).await;
            let (chunks, status) = answer(response.expect("infallible")).await;
            assert_eq!(status.code(), Code::Ok, "{method:?}: {status:?}");
            chunks.concat()
        };

        let utxos_arg = service::GetAddressUtxosArg {
            addresses: vec![shouted.clone(), canonical.clone(), ALICE.to_owned()],
            start_height: 0,
            max_entries: 0,
        };
        let listed = call(Method::GetAddressUtxos, utxos_arg.encode_to_vec()).await;
        let locked =
            |txid: zcash_protocol::TxId, index, value_zat, height| service::GetAddressUtxosReply {
                address: canonical.clone(),
                txid: txid.as_ref().to_vec(),
                index,
                script: Vec::new(),
                value_zat,
                height,
                pq: Some(service::PqOutputData {
                    format: 0,
                    scheme: 1,
                    commitment: vec![0xcc; 32],
                }),
            };
        let alices = service::GetAddressUtxosReply {
            address: ALICE.to_owned(),
            txid: funding.as_ref().to_vec(),
            index: 0,
            script: alice.0 .0.clone(),
            value_zat: 300,
            height: 2,
            pq: None,
        };
        let unspent = vec![alices, locked(funding, 1, 400, 2), locked(moving, 0, 150, 3)];
        let listed = decode_frames::<service::GetAddressUtxosReplyList>(&listed);
        assert_eq!(
            listed,
            [service::GetAddressUtxosReplyList { address_utxos: unspent }],
            "GetAddressUtxos [LOCK, lock, alice]: the lock once, height order, outpoint 2 spent"
        );

        let both_spellings =
            service::AddressList { addresses: vec![shouted.clone(), canonical.clone()] };
        let balance = call(Method::GetTaddressBalance, both_spellings.encode_to_vec()).await;
        let balance = decode_frames::<service::Balance>(&balance);
        assert_eq!(balance, [service::Balance { value_zat: 550 }], "400 + 150, the lock once");

        let funds = service::RawTransaction { data: funding_raw.into(), height: 2 };
        let moves = service::RawTransaction { data: moving_raw.into(), height: 3 };
        let ranges = [("2..=3", 2, vec![funds, moves.clone()]), ("3..=3", 3, vec![moves])];
        for (range, start, touching) in ranges {
            let at = |height| Some(service::BlockId { height, hash: Vec::new() });
            let filter = service::TransparentAddressBlockFilter {
                address: shouted.clone(),
                range: Some(service::BlockRange {
                    start: at(start),
                    end: at(3),
                    pool_types: Vec::new(),
                }),
            };
            let streamed = call(Method::GetTaddressTransactions, filter.encode_to_vec()).await;
            let streamed = decode_frames::<service::RawTransaction>(&streamed);
            assert_eq!(streamed, touching, "GetTaddressTransactions {range}: each tx once");
        }
        cancel.cancel();
    }

    /// Address the index cannot key → `INVALID_ARGUMENT` naming it on every transparent method,
    /// never an empty answer (a wallet reads that as "never paid")
    ///
    /// - foreign network = a funded hash160's other encoding (never this network's rows)
    #[tokio::test]
    async fn an_address_the_index_cannot_key_is_refused_by_every_transparent_method() {
        use zcash_address::{ToAddress as _, ZcashAddress};
        use zcash_protocol::consensus::NetworkType;

        let alice = p2pkh([0x00; 20]);
        let chain = MockChain::regtest()
            .network(MAINNET)
            .genesis_with(|b| b.coinbase(|c| c.pay(&alice, 500)));
        let genesis = chain.genesis();
        let views = vec![indexed(IndexKind::TransparentAddress, &chain, genesis)];
        let snapshots =
            fixed_snapshots(&chain, genesis, views, TrustedValidatorSet::default(), &[]);
        let mut router =
            dispatch(routes_serving(MAINNET, &[IndexKind::TransparentAddress], snapshots));

        let mainnet = "t1Hsc1LR8yKnbbe3twRp88p6vFfC5t7DLbs";
        let unparseable = "t1-not-an-address";
        let unparsed = unparseable.parse::<ZcashAddress>().expect_err("not base58check");
        let sapling = ZcashAddress::from_sapling(NetworkType::Main, [0x00; 43]).encode();
        let testnet = ZcashAddress::from_transparent_p2pkh(NetworkType::Test, [0x00; 20]).encode();
        #[rustfmt::skip]
        let refused = [
            ("unparseable",     unparseable.to_owned(), unparsed.to_string()),
            ("shielded only",   sapling,                "not a transparent address".to_owned()),
            ("foreign network", testnet,                "a test address, and this index is main".to_owned()),
        ];

        let own = service::AddressList { addresses: vec![mainnet.to_owned()] }.encode_to_vec();
        let response = router.call(framed_request(Method::GetTaddressBalance, own.into())).await;
        let (chunks, status) = answer(response.expect("infallible")).await;
        let balances = decode_frames::<service::Balance>(&chunks.concat());
        assert_eq!(balances, [service::Balance { value_zat: 500 }], "own encoding: {status:?}");

        for (case, address, reason) in refused {
            let address_list = service::AddressList { addresses: vec![address.clone()] };
            let one_address = service::Address { address: address.clone() };
            let utxos_arg = service::GetAddressUtxosArg {
                addresses: vec![address.clone()],
                ..Default::default()
            };
            let range = Some(service::BlockRange {
                start: Some(service::BlockId { height: 0, hash: Vec::new() }),
                end: Some(service::BlockId { height: 0, hash: Vec::new() }),
                pool_types: Vec::new(),
            });
            let filter = service::TransparentAddressBlockFilter { address: address.clone(), range };
            let every_method = [
                (Method::GetTaddressBalance, address_list.encode_to_vec()),
                (Method::GetTaddressBalanceStream, one_address.encode_to_vec()),
                (Method::GetAddressUtxos, utxos_arg.encode_to_vec()),
                (Method::GetAddressUtxosStream, utxos_arg.encode_to_vec()),
                (Method::GetTaddressTransactions, filter.encode_to_vec()),
                (Method::GetTaddressTxids, filter.encode_to_vec()),
            ];

            for (method, request) in every_method {
                let response = router.call(framed_request(method, request.into())).await;

                let (_, status) = answer(response.expect("infallible")).await;
                let named = format!("address {address}: {reason}");
                let expected = (Code::InvalidArgument, named.as_str());
                assert_eq!((status.code(), status.message()), expected, "{case}: {method:?}");
            }
        }
    }
}
