//! v2 over QUIC (draft ZIP "Transports", "Call framing"): an iroh endpoint beside the h2 listener
//!
//! - raw-public-key TLS 1.3 (endpoint id = `TransportEndpoint.public_key`), relays + discovery off
//! - one bidirectional stream = one call ([`framing::call`]), under the h2 listener's connection
//!   caps + lifetime

use std::future::IntoFuture as _;
use std::io::Write as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use iroh::endpoint::{
    presets, Incoming, IncomingAddr, QuicTransportConfig, RecvStream, SendStream, VarInt,
};
use iroh::{Endpoint, SecretKey};
use tokio_metrics::TaskMonitor;
use tokio_util::task::TaskTracker;
use tracing::{debug, Instrument as _, Span};
use zingod_persistence::PinnedView;
use zingod_source::ChainDataSource;

use super::framing;
use super::{
    GrpcServeError, Shared, KEEPALIVE_INTERVAL, KEEPALIVE_TIMEOUT, STREAMS_PER_CONNECTION,
    TLS_HANDSHAKE_TIMEOUT,
};
use crate::connections::Reserved;
use crate::guard::{Guard, Protocol};
use crate::lifetime::{Activity, RetireReason, Retirement};
use crate::metrics;
use crate::service::Dispatch;

/// Application close codes (`0` = clean)
const CLOSED: VarInt = VarInt::from_u32(0);
const STALLED: VarInt = VarInt::from_u32(1);

/// ALPN on every network (draft ZIP "Transports": nothing Zcash-specific in the Initial packet;
/// network = `GetServerInfoResponse.genesis_hash`)
const ALPN: &[u8] = b"h3";

/// `[serve.quic]`: where v2 is served over QUIC, as whom
///
/// - `public_address` = `host:port` in `GetServerInfoResponse.transports` (`None` = unlisted)
/// - `dht_address` = the one address published to the Mainline DHT under the endpoint id
///   (`None` = nothing published, no DHT socket)
pub struct QuicListener {
    pub listen: SocketAddr,
    pub key: QuicKey,
    pub public_address: Option<String>,
    #[cfg(feature = "iroh")]
    pub dht_address: Option<SocketAddr>,
}

/// Endpoint's ed25519 key: its public half = the endpoint id clients authenticate
pub struct QuicKey(SecretKey);

#[derive(Debug, thiserror::Error)]
pub enum QuicKeyError {
    #[error("reading the QUIC key {path}: {source}")]
    Read { path: PathBuf, source: std::io::Error },
    #[error("QUIC key {path}: {len} bytes, not 32")]
    Length { path: PathBuf, len: usize },
    #[error("writing the QUIC key {path}: {source}")]
    Write { path: PathBuf, source: std::io::Error },
}

impl QuicKey {
    /// `path`'s 32 raw bytes, generated on first boot (0600, synced, renamed into place)
    pub fn load_or_create(path: &Path) -> Result<Self, QuicKeyError> {
        let read = |source| QuicKeyError::Read { path: path.to_owned(), source };
        match std::fs::read(path) {
            Ok(bytes) => {
                let len = bytes.len();
                let bytes = <[u8; 32]>::try_from(bytes)
                    .map_err(|_| QuicKeyError::Length { path: path.to_owned(), len })?;
                Ok(Self(SecretKey::from_bytes(&bytes)))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let key = SecretKey::generate();
                write_key(path, &key.to_bytes())
                    .map_err(|source| QuicKeyError::Write { path: path.to_owned(), source })?;
                Ok(Self(key))
            }
            Err(error) => Err(read(error)),
        }
    }

    /// Endpoint id (= `TransportEndpoint.public_key`), hex (logged at boot, pinned client-side)
    pub fn public_hex(&self) -> String {
        const_hex::encode(self.0.public().as_bytes())
    }
}

fn write_key(path: &Path, key: &[u8; 32]) -> std::io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt as _;

    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let partial = path.with_extension("tmp");
    let mut file =
        std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&partial)?;
    file.write_all(key)?;
    file.sync_all()?;
    std::fs::rename(&partial, path)
}

/// Endpoint on `listener.listen` alone (no default sockets, relays, address lookup or portmapper)
///
/// - relays explicit, not `presets::Empty`'s default (a public `host:port` needs none, and one
///   = a third party on the path)
///
/// - QUIC keepalive + idle = the h2 listener's ping cadence + pong deadline
pub(super) async fn bind(listener: &QuicListener) -> Result<Endpoint, GrpcServeError> {
    let idle = (KEEPALIVE_INTERVAL + KEEPALIVE_TIMEOUT).try_into().expect("50 s fits a VarInt");
    let transport = QuicTransportConfig::builder()
        .max_concurrent_bidi_streams(VarInt::from_u32(STREAMS_PER_CONNECTION))
        .max_concurrent_uni_streams(VarInt::from_u32(0))
        .keep_alive_interval(KEEPALIVE_INTERVAL)
        .max_idle_timeout(Some(idle))
        .build();
    let builder = Endpoint::builder(presets::Empty)
        .crypto_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .secret_key(listener.key.0.clone())
        .alpns(vec![ALPN.to_vec()])
        .relay_mode(iroh::RelayMode::Disabled)
        .transport_config(transport)
        .clear_ip_transports();
    #[cfg(feature = "iroh")]
    let builder = match listener.dht_address {
        Some(address) => advertised(builder, address),
        None => builder,
    };
    builder
        .bind_addr(listener.listen)
        .map_err(|error| GrpcServeError::QuicBind(error.to_string()))?
        .bind()
        .await
        .map_err(|error| GrpcServeError::QuicBind(error.to_string()))
}

/// `builder` + `address` published to the Mainline DHT, signed by the endpoint's key
///
/// - `address` alone leaves the host (the filter drops every interface address iroh finds)
#[cfg(feature = "iroh")]
fn advertised(builder: iroh::endpoint::Builder, address: SocketAddr) -> iroh::endpoint::Builder {
    use iroh::address_lookup::AddrFilter;
    use iroh::TransportAddr;

    let only = AddrFilter::new(move |_| std::borrow::Cow::Owned(vec![TransportAddr::Ip(address)]));
    let dht = iroh_mainline_address_lookup::DhtAddressLookup::builder();
    builder.external_addr(address).address_lookup(dht.addr_filter(only))
}

/// Until `cancel`, each validated connection on `connections`
///
/// - unvalidated source = Retry first (the per-address caps count addresses that answered)
pub(super) async fn accept<S: ChainDataSource, V: PinnedView>(
    shared: Arc<Shared<S, V>>,
    endpoint: Endpoint,
    connections: TaskTracker,
) {
    loop {
        let incoming = tokio::select! {
            _ = shared.cancel.cancelled() => return,
            incoming = endpoint.accept() => incoming,
        };
        let Some(incoming) = incoming else { return };
        if !incoming.remote_addr_validated() {
            let _ = incoming.retry();
            continue;
        }
        let IncomingAddr::Ip(peer) = incoming.remote_addr() else {
            incoming.refuse();
            continue;
        };
        let Some(reserved) = shared.caps.reserve() else {
            incoming.refuse();
            continue;
        };
        let retirement = shared.retire.subscribe();
        let connection = Arc::clone(&shared).quic(incoming, peer, reserved, retirement);
        let timed = TaskMonitor::instrument(shared.admission.tasks(), connection);
        connections.spawn(timed.instrument(Span::current()));
    }
}

impl<S: ChainDataSource, V: PinnedView> Shared<S, V> {
    /// Per-address cap, handshake, then calls until close, `cancel`, retirement or a stall
    ///
    /// - retired (age, idle, hold): no new streams, in-flight ones get `max_connection_age_grace`
    async fn quic(
        self: Arc<Self>,
        incoming: Incoming,
        peer: SocketAddr,
        reserved: Reserved,
        retirement: Retirement,
    ) {
        let client = peer.ip().to_canonical();
        let Some(_connection) = self.caps.admit(reserved, client) else {
            return incoming.refuse();
        };
        self.admission.connected();
        let connection =
            match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, incoming.into_future()).await {
                Ok(Ok(connection)) => connection,
                Ok(Err(error)) => return debug!(%error, %peer, "QUIC handshake failed"),
                Err(_) => return debug!(%peer, "QUIC handshake timed out"),
            };
        let stalls = self.parked.watch(client);
        let activity = Arc::new(Activity::default());
        let guard = Guard::new(
            self.dispatch.clone(),
            Arc::clone(&self.admission),
            Arc::clone(&stalls),
            Arc::clone(&activity),
            Arc::clone(&self.origin_gate),
        );
        let calls = TaskTracker::new();
        let accepting = async {
            while let Ok((send, recv)) = connection.accept_bi().await {
                let call = TaskMonitor::instrument(
                    self.admission.tasks(),
                    stream(guard.clone(), send, recv),
                );
                calls.spawn(call.instrument(Span::current()));
            }
        };
        let limits = &self.limits;
        let aged = async {
            match limits.max_connection_age {
                Some(age) => tokio::time::sleep(crate::lifetime::jittered(age)).await,
                None => std::future::pending().await,
            }
        };
        let idled = async {
            match limits.max_connection_idle {
                Some(idle) => activity.idle(idle).await,
                None => std::future::pending().await,
            }
        };
        let grace = tokio::select! {
            () = accepting => None,
            _ = stalls.stalled(limits.unread_timeout) => {
                metrics::connection_stalled();
                return connection.close(STALLED, b"");
            }
            () = stalls.evicted() => return connection.close(STALLED, b""),
            _ = self.cancel.cancelled() => None,
            () = aged => Some(RetireReason::Age),
            () = idled => Some(RetireReason::Idle),
            () = retirement.fired() => Some(RetireReason::Hold),
        };
        connection.set_max_concurrent_bi_streams(VarInt::from_u32(0));
        calls.close();
        let drained = async {
            match grace {
                Some(reason) => {
                    metrics::connection_retired(reason);
                    let _ =
                        tokio::time::timeout(limits.max_connection_age_grace, calls.wait()).await;
                }
                // closed by the peer, or `cancel` (`run`'s drain timeout bounds it)
                None => calls.wait().await,
            }
        };
        tokio::select! {
            () = drained => {}
            _ = stalls.stalled(limits.unread_timeout) => metrics::connection_stalled(),
            () = stalls.evicted() => {}
        }
        connection.close(CLOSED, b"");
    }
}

/// One stream's call, then its acknowledgement (connection close drops unacked stream data)
async fn stream<S: ChainDataSource, V: PinnedView>(
    guard: Guard<Dispatch<S, V>>,
    mut send: SendStream,
    recv: RecvStream,
) {
    if framing::call(guard, Protocol::Quic, &mut send, recv).await {
        let _ = send.stopped().await;
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    use iroh::endpoint::presets;
    use iroh::{Endpoint, EndpointAddr};
    use prost::Message as _;
    use tokio_util::sync::CancellationToken;
    use zingod_proto::proto::lightclient_v2 as v2;
    use zingod_source::testing::{h, MockChain};
    use zingod_sync::IndexKind;

    use super::{QuicKey, QuicListener};
    use crate::testing::{indexed_v2, routes_serving, seamed_snapshots, MAINNET};
    use crate::{GrpcLimits, GrpcService, HostCapacity};

    const LOOPBACK: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);

    /// Mainnet endpoint, routed over blocks 0 ..= 8: per stream, the draft ZIP's call framing
    /// byte for byte (message frames, then the status frame: `0x80`, length 1, code), one connection
    /// carrying every call
    ///
    /// - `GetServerInfo` lists the gRPC URL + this endpoint (its id = the stored key's public half)
    /// - a range past the tip = its blocks, then `OUT_OF_RANGE`; a path naming no v2 method here (an
    ///   unknown name, v1's service, another major's package, none) = `UNIMPLEMENTED`; a known one
    ///   whose request message the client's finish cuts short = `INVALID_ARGUMENT`
    /// - ALPN negotiated = `h3`
    /// - every call's path frame preceded + its request followed by a keepalive frame: no call
    ///   disturbed (silence, server keepalives, cancels, violations: `framing.rs`'s scenario,
    ///   virtual time)
    #[tokio::test]
    async fn each_stream_is_one_v2_call_in_call_framing() {
        let mut chain = MockChain::regtest().network(MAINNET);
        let top = chain.mine_empty(8);
        let root = chain.at(h(4));
        let snapshots = seamed_snapshots(&chain, root, top, indexed_v2(&chain, root));
        let indexes = [IndexKind::UtxoSet, IndexKind::TreeState, IndexKind::CompactBlockV2];
        let dir = tempfile::tempdir().expect("temp dir");
        let key_path = dir.path().join("quic/secret_key");
        let key = QuicKey::load_or_create(&key_path).expect("generated");
        let public = key.public_hex();
        let reloaded = QuicKey::load_or_create(&key_path).expect("reloaded").public_hex();
        assert_eq!(reloaded, public, "second boot = same endpoint id");

        let quic = QuicListener {
            listen: LOOPBACK,
            key,
            public_address: Some("zec.example:443".to_owned()),
            #[cfg(feature = "iroh")]
            dht_address: None,
        };
        let capacity = HostCapacity {
            connections: NonZeroUsize::new(64).expect("64 is non-zero"),
            parked_bytes: u64::MAX,
        };
        let server = GrpcService::new(LOOPBACK, GrpcLimits::default(), capacity)
            .expect("read threads start")
            .with_public_url("https://zec.example".to_owned())
            .with_quic(quic)
            .with_routes(routes_serving(MAINNET, &indexes, snapshots));
        let bound = server.bind().await.expect("binds");
        let endpoint = bound.quic.clone().expect("QUIC bound");
        let server_addr =
            EndpointAddr::new(endpoint.id()).with_ip_addr(endpoint.bound_sockets()[0]);
        assert_eq!(const_hex::encode(endpoint.id().as_bytes()), public, "endpoint id = key");
        let relays: Vec<_> = endpoint.addr().relay_urls().cloned().collect();
        assert_eq!(relays, [], "no relay: reachable at its bound socket alone");
        let cancel = CancellationToken::new();
        let serving = tokio::spawn(bound.run(cancel.clone()));

        let client = Endpoint::builder(presets::Empty)
            .crypto_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .clear_ip_transports()
            .bind_addr(LOOPBACK)
            .expect("loopback")
            .bind()
            .await
            .expect("client binds");
        let connection = client.connect(server_addr, b"h3").await.expect("connects");
        assert_eq!(connection.alpn(), b"h3", "negotiated ALPN");

        // one message frame: flag 0x00, length, body
        let framed = |body: &[u8]| {
            let length = u32::try_from(body.len()).expect("small").to_be_bytes();
            [&[0x00][..], &length, body].concat()
        };
        let named = |path: &str| framed(path.as_bytes());
        // one stream: path frame + request frame → (response messages, status byte)
        // - `send` kept open until the reply is read: the request ends at its message boundary
        let call = async |path: &str, message: Vec<u8>| {
            let (mut send, mut recv) = connection.open_bi().await.expect("opens a stream");
            // keepalive frames (flag 0x40, length 0): skipped before the path, read by an open
            // call after the request
            let keepalive = &[0x40, 0, 0, 0, 0][..];
            let request = [keepalive, &named(path), &framed(&message), keepalive].concat();
            send.write_all(&request).await.expect("sent");
            let mut reply = &recv.read_to_end(1 << 20).await.expect("read to its finish")[..];
            let mut messages = Vec::new();
            while let [0x00, a, b, c, d, rest @ ..] = reply {
                let (message, after) = rest.split_at(u32::from_be_bytes([*a, *b, *c, *d]) as usize);
                messages.push(message.to_vec());
                reply = after;
            }
            let _ = send.finish();
            match reply {
                [0x80, 0, 0, 0, 1, code] => (messages, *code),
                trailing => {
                    panic!("{path:?}: no status frame, {trailing:?} after messages")
                }
            }
        };
        let range = |start_height, end_height| {
            v2::GetCompactBlockRangeRequest { start_height, end_height }.encode_to_vec()
        };
        let heights = |messages: Vec<Vec<u8>>| -> Vec<u64> {
            let decode =
                |m: Vec<u8>| v2::GetCompactBlockRangeResponse::decode(&m[..]).expect("decodes");
            messages.into_iter().map(|m| decode(m).block.expect("a block").height).collect()
        };

        let (server_info, block_range) = (
            "/zcash.lightclient.v2.IndexService/GetServerInfo",
            "/zcash.lightclient.v2.IndexService/GetCompactBlockRange",
        );
        let (info, code) = call(server_info, v2::GetServerInfoRequest {}.encode_to_vec()).await;
        assert_eq!(code, 0, "GetServerInfo = OK");
        let info =
            v2::GetServerInfoResponse::decode(&info[0][..]).expect("one GetServerInfoResponse");
        let advertised = vec![
            v2::TransportEndpoint {
                transport: v2::Transport::Grpc.into(),
                address: "https://zec.example".to_owned(),
                public_key: Vec::new(),
            },
            v2::TransportEndpoint {
                transport: v2::Transport::Quic.into(),
                address: "zec.example:443".to_owned(),
                public_key: const_hex::decode(&public).expect("hex"),
            },
        ];
        assert_eq!(info.transports, advertised, "GetServerInfo.transports");
        assert_eq!(info.tip.map(|tip| tip.height), Some(8), "served tip");

        let (blocks, code) = call(block_range, range(0, 8)).await;
        assert_eq!((heights(blocks), code), ((0..=8).collect(), 0), "GetCompactBlockRange 0..=8");
        let (blocks, code) = call(block_range, range(6, 12)).await;
        assert_eq!(
            (heights(blocks), code),
            (vec![6, 7, 8], 11),
            "6..=12: to the tip, OUT_OF_RANGE"
        );
        // case, path
        #[rustfmt::skip]
        let unserved = [
            ("an unknown v2 method",    "/zcash.lightclient.v2.IndexService/GetNoSuchThing"),
            ("a v1 method",             "/cash.z.wallet.sdk.rpc.CompactTxStreamer/GetLightdInfo"),
            ("another major's package", "/zcash.lightclient.v3.IndexService/GetBlock"),
            ("no path",                 ""),
        ];
        for (case, path) in unserved {
            let (messages, code) = call(path, Vec::new()).await;
            assert_eq!((messages.len(), code), (0, 12), "{case}: UNIMPLEMENTED");
        }
        let (mut send, mut recv) = connection.open_bi().await.expect("opens a stream");
        let cut = [&named(block_range)[..], &[0x00, 0, 0, 0, 10, 0x0a, 0x00]].concat();
        send.write_all(&cut).await.expect("sent");
        send.finish().expect("finished inside the request message");
        let cut_short = recv.read_to_end(16).await.expect("read to its finish");
        let invalid = [0x80, 0, 0, 0, 1, 3];
        assert_eq!(cut_short, invalid, "a range, 2 of 10 message bytes: INVALID_ARGUMENT");

        connection.close(0u32.into(), b"");
        client.close().await;
        cancel.cancel();
        serving.await.expect("the serve task ran");
    }
}
