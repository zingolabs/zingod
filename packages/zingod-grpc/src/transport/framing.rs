//! Call framing over any byte stream (draft ZIP "Call framing"): what a QUIC, Tor or Nym stream carries
//!
//! - one stream = one call, frames only: path frame, request frame → response frames, status frame
//! - every frame = flag, big-endian `u32` length, body (a message frame = a Length-Prefixed-Message)
//! - the client's side read for the call's whole life: keepalive + cancel frames, its close
//! - the server's side: a keepalive frame after [`KEEPALIVE_INTERVAL`] without a frame written
//! - each call = an ordinary `http::Request` through [`Guard`] → the routes (same caps, admission,
//!   stall accounting, metrics as h2)

use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use http::{Request, Response};
use http_body::Frame;
use http_body_util::{BodyExt as _, Full, StreamBody};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::sync::mpsc;
use tokio::time::Instant;
use tonic::Code;
use tracing::debug;
use zingod_proto::frame::FRAME_HEADER;

use crate::guard::{self, Guard, Guarded, Protocol};
use crate::service::Method;

/// Status frame flag, server's (body = one byte, the gRPC code)
const STATUS_FLAG: u8 = 0x80;

/// Message frame flag (a client's: first = the method path, second = its request, a third = a
/// violation)
const MESSAGE_FLAG: u8 = 0x00;

/// Cancel frame flag, client's (ends the call whatever its length: nothing further read or written)
const CANCEL_FLAG: u8 = 0x20;

/// Keepalive frame flag, either side's (empty body)
const KEEPALIVE_FLAG: u8 = 0x40;

const KEEPALIVE_FRAME: [u8; FRAME_HEADER] = [KEEPALIVE_FLAG, 0, 0, 0, 0];

/// Body skipped for one client frame of a flag unknown here (a later minor version's); past
/// it = `RESOURCE_EXHAUSTED` (a server limit: one frame must not tie its reader up)
const SKIPPED_FRAME_LIMIT: u32 = 64 * 1024;

/// Time without a frame written on an open call → the writer's keepalive frame (either side's)
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// Client silence that ends an open call (3 x [`KEEPALIVE_INTERVAL`]; any whole client frame = heard)
const CLIENT_SILENCE_LIMIT: Duration = Duration::from_secs(90);

/// Path frame's longest body (a server limit; the longest v2 path = 56 bytes); longer = no method
/// here: `UNIMPLEMENTED`, its body unread
const PATH_LIMIT: u32 = 256;

/// Stream open → the whole path frame, then → the request's frame header, frames skipped on the
/// way included (a silent or trickling stream holds one of its connection's stream credits)
const CALL_OPEN_TIMEOUT: Duration = Duration::from_secs(10);

/// Request body read size
const READ_CHUNK: usize = 16 * 1024;

/// One call: first message frame = the method's gRPC path, second = the request body (`Guard`
/// caps + times it), then the response frames, the status frame and `send`'s shutdown
///
/// - request ends at its message boundary, never at `recv`'s end (Tor + Nym streams have no half-close)
/// - path → method = the gRPC router's lookup ([`Method::of`]), v2 methods only; any other path
///   (unknown, v1's, another major's, empty, not UTF-8, past [`PATH_LIMIT`]) = `UNIMPLEMENTED` at
///   once (draft ZIP "Versioning"), no request frame awaited
/// - before the request frame, [`message`]'s rules: keepalive + unknown frames skipped, the rest
///   as [`Ended::code`] (cancel frame, close or reset = nothing written)
/// - [`CALL_OPEN_TIMEOUT`] without the path frame, or then the request's header = nothing written
/// - while open, [`client_side`] reads `recv`: its outcome drops the handler + response body (slot,
///   stall ticket, metrics released as for any client gone mid-stream: `Guarded`'s drop), then
///   cancel frame, close or reset = nothing written, a frame this version defines misused =
///   `INVALID_ARGUMENT`, [`CLIENT_SILENCE_LIMIT`] of silence or an unknown frame past
///   [`SKIPPED_FRAME_LIMIT`] = `RESOURCE_EXHAUSTED` (the listed code for a server limit);
///   neither status when a frame was cut mid-write (the client was not reading)
/// - while open, [`Frames`] writes a keepalive frame per [`KEEPALIVE_INTERVAL`] without a frame
/// - `false` = the peer cancelled, went silent or away before the status frame was written
pub(super) async fn call<Routes, R, W>(
    mut guard: Guard<Routes>,
    protocol: Protocol,
    send: &mut W,
    mut recv: R,
) -> bool
where
    Routes: tower::Service<
            Request<Full<Bytes>>,
            Response = Response<tonic::body::Body>,
            Error = Infallible,
        > + Clone
        + Send
        + 'static,
    Routes::Future: Send + 'static,
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send,
{
    // `None` = a path frame past `PATH_LIMIT`
    let named = async {
        let length = message(&mut recv).await?;
        if length > PATH_LIMIT {
            return Ok(None);
        }
        let mut path = vec![0; usize::try_from(length).expect("u32 fits usize")];
        recv.read_exact(&mut path).await.map_err(|_| Ended::Cancelled)?;
        Ok(Some(path))
    };
    let path = match tokio::time::timeout(CALL_OPEN_TIMEOUT, named).await {
        Err(_) => return false,
        Ok(Err(ended)) => return unopened(send, ended).await,
        Ok(Ok(path)) => path.unwrap_or_default(),
    };
    let named = std::str::from_utf8(&path).ok().and_then(|path| Some((Method::of(path)?, path)));
    let code = match named.filter(|(method, _)| method.is_v2()) {
        None => Code::Unimplemented,
        Some((method, path)) => {
            let length = match tokio::time::timeout(CALL_OPEN_TIMEOUT, message(&mut recv)).await {
                Err(_) => return false,
                Ok(Err(ended)) => return unopened(send, ended).await,
                Ok(Ok(length)) => length,
            };
            let mut header = [MESSAGE_FLAG; FRAME_HEADER];
            header[1..].copy_from_slice(&length.to_be_bytes());
            let (message, body) = mpsc::channel(1);
            let head = Ok(Frame::data(Bytes::copy_from_slice(&header)));
            let body = futures::stream::unfold(body, |mut body| async move {
                Some((body.recv().await?, body))
            });
            let body = futures::StreamExt::chain(futures::stream::iter([head]), body);
            let mut request = Request::new(StreamBody::new(futures::StreamExt::boxed(body)));
            *request.uri_mut() = path.parse().expect("a method's path is a valid URI");
            request.extensions_mut().insert(method);
            request.extensions_mut().insert(protocol);
            let mid_frame = AtomicBool::new(false);
            let served = async {
                let mut frames =
                    Frames { send: &mut *send, wrote: Instant::now(), mid_frame: &mid_frame };
                let Ok(response) =
                    frames.awaiting(tower::Service::call(&mut guard, request)).await?;
                respond(&mut frames, response).await
            };
            // `served` dropped at the select's end: the handler + its body stop before any write
            let ended = tokio::select! {
                biased;
                code = served => match code {
                    Some(code) => Ok(code),
                    None => return false,
                },
                ended = client_side(recv, u64::from(length), message) => Err(ended),
            };
            match ended {
                Ok(code) => code,
                Err(ended) => {
                    let (method, reason) = (method.name(), ended.label());
                    debug!(method, reason, "Call ended by its client side");
                    // a frame cut mid-write (a client not reading): no frame can follow
                    match ended.code() {
                        Some(code) if !mid_frame.load(Ordering::Relaxed) => code,
                        _ => return false,
                    }
                }
            }
        }
    };
    status(send, code).await
}

/// A stream its client's side ended before its request frame: the status [`Ended::code`] owes
async fn unopened<W: AsyncWrite + Unpin>(send: &mut W, ended: Ended) -> bool {
    debug!(reason = ended.label(), "Call ended by its client side before its request");
    match ended.code() {
        Some(code) => status(send, code).await,
        None => false,
    }
}

/// The status frame, then `send`'s shutdown (`false` = the peer stopped reading)
async fn status<W: AsyncWrite + Unpin>(send: &mut W, code: Code) -> bool {
    let frame = [STATUS_FLAG, 0, 0, 0, 1, code as u8];
    send.write_all(&frame).await.is_ok() && send.shutdown().await.is_ok()
}

/// An open call's response side: whole frames, a keepalive frame whenever [`KEEPALIVE_INTERVAL`]
/// passes without one written (`mid_frame` = a write under way: dropped then = a cut frame)
struct Frames<'a, W> {
    send: &'a mut W,
    wrote: Instant,
    mid_frame: &'a AtomicBool,
}

impl<W: AsyncWrite + Unpin> Frames<'_, W> {
    /// `frames` = whole frames only; `None` = the peer stopped reading
    async fn write(&mut self, frames: &[u8]) -> Option<()> {
        self.mid_frame.store(true, Ordering::Relaxed);
        self.send.write_all(frames).await.ok()?;
        self.mid_frame.store(false, Ordering::Relaxed);
        self.wrote = Instant::now();
        Some(())
    }

    /// `work`'s output, keepalive frames written while it is pending (`work` due with a keepalive
    /// goes first; `work` must not write: no keepalive inside another frame)
    async fn awaiting<F: std::future::Future>(&mut self, work: F) -> Option<F::Output> {
        tokio::pin!(work);
        loop {
            tokio::select! {
                biased;
                output = &mut work => return Some(output),
                () = tokio::time::sleep_until(self.wrote + KEEPALIVE_INTERVAL) => {
                    self.write(&KEEPALIVE_FRAME).await?;
                }
            }
        }
    }
}

/// How the client's side ended a call still open
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ended {
    Cancelled,
    Violated,
    Silent,
    Oversized,
}

impl Ended {
    fn label(self) -> &'static str {
        match self {
            Self::Cancelled => "cancelled",
            Self::Violated => "protocol_violation",
            Self::Silent => "client_silent",
            Self::Oversized => "client_frame_too_large",
        }
    }

    /// Status the server ends the call with (`None` = nothing written)
    fn code(self) -> Option<Code> {
        match self {
            Self::Cancelled => None,
            Self::Violated => Some(Code::InvalidArgument),
            Self::Silent | Self::Oversized => Some(Code::ResourceExhausted),
        }
    }
}

/// One client frame, wherever in the call: a message frame's length (its body unread), or a frame
/// read whole + dropped
enum Heard {
    Message(u32),
    Skipped,
}

/// The client's next frame
///
/// - keepalive (empty) = `Skipped`
/// - a flag unknown here = its body read + dropped, <= [`SKIPPED_FRAME_LIMIT`] (draft ZIP: a
///   receiver skips it); longer = `Oversized`
/// - a keepalive with a body, the status flag (the server's own frame) = `Violated`
/// - cancel flag (its length ignored, any body unread), `recv` closed or reset = `Cancelled`
async fn frame<R: AsyncRead + Unpin>(recv: &mut R) -> Result<Heard, Ended> {
    let mut header = [0u8; FRAME_HEADER];
    recv.read_exact(&mut header).await.map_err(|_| Ended::Cancelled)?;
    let length = u32::from_be_bytes([header[1], header[2], header[3], header[4]]);
    match header[0] {
        MESSAGE_FLAG => Ok(Heard::Message(length)),
        CANCEL_FLAG => Err(Ended::Cancelled),
        KEEPALIVE_FLAG if length == 0 => Ok(Heard::Skipped),
        KEEPALIVE_FLAG | STATUS_FLAG => Err(Ended::Violated),
        _ if length > SKIPPED_FRAME_LIMIT => Err(Ended::Oversized),
        _ => {
            let mut body = recv.take(u64::from(length));
            let skipped = tokio::io::copy(&mut body, &mut tokio::io::sink()).await;
            match skipped {
                Ok(skipped) if skipped == u64::from(length) => Ok(Heard::Skipped),
                _ => Err(Ended::Cancelled),
            }
        }
    }
}

/// The client's next message frame → its length, the frames before it skipped ([`frame`]'s rules)
async fn message<R: AsyncRead + Unpin>(recv: &mut R) -> Result<u32, Ended> {
    loop {
        if let Heard::Message(length) = frame(recv).await? {
            return Ok(length);
        }
    }
}

/// The client's side of one call: the request message's `length` bytes into `message` (one chunk
/// in flight), then frames for as long as the call is open
///
/// - a whole frame = heard; none for [`CLIENT_SILENCE_LIMIT`] = `Silent`
/// - [`frame`]'s rules, + a message frame after the request = `Violated`
/// - closed inside the request message: `message` ends short, the handler answers it
///   (`INVALID_ARGUMENT`); never resolves
/// - one frame header buffered past the request: no slot, no growth
async fn client_side<R: AsyncRead + Unpin>(
    mut recv: R,
    mut length: u64,
    message: mpsc::Sender<std::io::Result<Frame<Bytes>>>,
) -> Ended {
    while length > 0 {
        let room = usize::try_from(length).map_or(READ_CHUNK, |left| left.min(READ_CHUNK));
        let mut chunk = BytesMut::with_capacity(room);
        match (&mut recv).take(length).read_buf(&mut chunk).await {
            Err(_) => return Ended::Cancelled,
            Ok(0) => {
                drop(message);
                return std::future::pending().await;
            }
            Ok(read) => {
                length -= u64::try_from(read).expect("usize fits u64");
                // receiver gone = the handler answered without the rest: its status ends the call
                if message.send(Ok(Frame::data(chunk.freeze()))).await.is_err() {
                    return std::future::pending().await;
                }
            }
        }
    }
    drop(message);
    let mut heard = Instant::now();
    loop {
        // one whole frame (header + any skipped body) by the deadline its predecessor set
        match tokio::time::timeout_at(heard + CLIENT_SILENCE_LIMIT, frame(&mut recv)).await {
            Err(_) => return Ended::Silent,
            Ok(Err(ended)) => return ended,
            Ok(Ok(Heard::Message(_))) => return Ended::Violated,
            Ok(Ok(Heard::Skipped)) => heard = Instant::now(),
        }
    }
}

/// Each response frame written as it comes; `None` = the peer stopped reading
///
/// - status = trailers-only headers, else the trailers (none = `UNKNOWN`: gRPC's reading)
/// - one body chunk = whole message frames (`wire`'s records): a keepalive only between chunks
/// - body dropped on return (slot back, stream measured) before the status frame is written
async fn respond<W: AsyncWrite + Unpin + Send>(
    frames: &mut Frames<'_, W>,
    response: Response<Guarded<tonic::body::Body>>,
) -> Option<Code> {
    let (parts, mut body) = response.into_parts();
    if let Some((code, _)) = guard::status_of(&parts.headers) {
        return Some(code);
    }
    while let Some(frame) = frames.awaiting(body.frame()).await? {
        match frame.map(Frame::into_data) {
            Ok(Ok(data)) => frames.write(&data).await?,
            Ok(Err(trailers)) => {
                let status = trailers.trailers_ref().and_then(guard::status_of);
                return Some(status.map_or(Code::Unknown, |(code, _)| code));
            }
            Err(status) => return Some(status.code()),
        }
    }
    Some(Code::Unknown)
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use std::time::Duration;

    use bytes::Bytes;
    use http::{Request, Response};
    use http_body_util::Full;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, DuplexStream, ReadHalf};
    use tokio::time::Instant;

    use super::{call, CLIENT_SILENCE_LIMIT, KEEPALIVE_FRAME};
    use crate::adaptive::WORK_CEILING;
    use crate::admission::AdmissionState;
    use crate::guard::{Guard, Protocol};
    use crate::lifetime::Activity;
    use crate::service::Method;
    use crate::{wire, OriginGate, WorkShare};

    /// Stands in for the routes (no index, no read thread: virtual time stays exact)
    ///
    /// - `StreamTip` = one message per 30 s, for good
    /// - `GetBlock` = one message after 70 s, then `OK`
    /// - any other method = four 64-byte messages, then `OK`
    #[derive(Clone)]
    struct Routes;

    impl tower::Service<Request<Full<Bytes>>> for Routes {
        type Response = Response<tonic::body::Body>;
        type Error = Infallible;
        type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request<Full<Bytes>>) -> Self::Future {
            let message =
                |len: u8| Bytes::from([&[0, 0, 0, 0, len][..], &vec![7; len.into()]].concat());
            let path = request.uri().path();
            let response = if path == Method::V2StreamTip.path() {
                wire::streaming(futures::stream::unfold((), move |()| async move {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    Some((Ok(message(1)), ()))
                }))
            } else if path == Method::V2GetBlock.path() {
                wire::streaming(futures::stream::once(async move {
                    tokio::time::sleep(Duration::from_secs(70)).await;
                    Ok(message(1))
                }))
            } else {
                wire::streaming(futures::stream::iter((0..4).map(move |_| Ok(message(64)))))
            };
            std::future::ready(Ok(response))
        }
    }

    /// What the server wrote next: one frame (flag, length, body), or its end (a frame cut short
    /// included)
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Wrote {
        Message(Vec<u8>),
        Keepalive,
        Status(u8),
        End,
    }

    async fn next(read: &mut ReadHalf<DuplexStream>) -> Wrote {
        let Ok(flag) = read.read_u8().await else { return Wrote::End };
        let Ok(length) = read.read_u32().await else { return Wrote::End };
        let mut body = vec![0; usize::try_from(length).expect("u32 fits usize")];
        if read.read_exact(&mut body).await.is_err() {
            return Wrote::End;
        }
        match (flag, &body[..]) {
            (0x00, _) => Wrote::Message(body),
            (0x40, []) => Wrote::Keepalive,
            (0x80, [code]) => Wrote::Status(*code),
            frame => panic!("a frame the server never writes: {frame:?}"),
        }
    }

    /// Each call = one in-memory stream through a real `Guard`, named by its path, virtual time:
    /// - `StreamTip` + a client frame every 30 s (keepalives, frames of an unknown flag skipped
    ///   with their payload): still answering after 210 s
    /// - `StreamTip`, silent client: its messages, then `RESOURCE_EXHAUSTED` at exactly 90 s (the
    ///   status frame = flag, length 1, code), its direction finished, no stream left open on the
    ///   connection, `call` true
    /// - `GetBlock` answering after 70 s: a server keepalive frame at 30 s + 60 s, then its message
    ///   and `OK` (a `StreamTip` message due each 30 s = no keepalive beside it)
    /// - client closes its side or sends a cancel frame (empty or not): nothing more written,
    ///   closed at once, `call` false
    /// - a defined frame misused after the request (third message frame, keepalive with a
    ///   body, status flag) = `INVALID_ARGUMENT`; an unknown one past 64 KiB =
    ///   `RESOURCE_EXHAUSTED`
    /// - a range the client does not read (the server parked on its write): with keepalives its
    ///   work slot is held past 200 s and the whole range arrives once read; silent, the slot is
    ///   back at 90 s though nothing was read, and the stream closes on its cut frame (no status
    ///   can follow half a message)
    /// - before the request: keepalive + unknown frames skipped ahead of the path frame and
    ///   between it and the request; a cancel frame or a close in either place = nothing written;
    ///   a path not UTF-8 or past 256 bytes = `UNIMPLEMENTED`; misused frames as after the
    ///   request; no path frame, or no request frame, within 10 s (skipped frames or not) =
    ///   nothing written
    #[tokio::test(start_paused = true)]
    async fn an_open_call_lives_on_client_keepalives_and_ends_with_its_clients_side() {
        let admission = Arc::new(AdmissionState::new(WORK_CEILING, WorkShare::default()));
        // one call over a `pipe`-byte stream: (client read, client write once its request is
        // sent, its connection's activity, `call`'s result)
        let open = |pipe: usize, opening: &[u8]| {
            let opening = opening.to_vec();
            let (client, server) = tokio::io::duplex(pipe);
            let activity = Arc::new(Activity::default());
            let guard = Guard::new(
                Routes,
                Arc::clone(&admission),
                Arc::default(),
                Arc::clone(&activity),
                OriginGate::new(),
            );
            let served = tokio::spawn(async move {
                let (recv, mut send) = tokio::io::split(server);
                call(guard, Protocol::Grpc, &mut send, recv).await
            });
            let (read, mut write) = tokio::io::split(client);
            let sent = async move {
                write.write_all(&opening).await.expect("request sent");
                write
            };
            (read, sent, activity, served)
        };
        // one message frame
        let framed = |body: &[u8]| {
            let length = u32::try_from(body.len()).expect("small").to_be_bytes();
            [&[0x00][..], &length, body].concat()
        };
        // a path's message frame, then an empty request message
        let opening = |path: &str| [framed(path.as_bytes()), framed(&[])].concat();
        let stream_tip = &opening("/zcash.lightclient.v2.IndexService/StreamTip")[..];
        let range = &opening("/zcash.lightclient.v2.IndexService/GetCompactBlockRange")[..];
        let closed = |activity: Arc<Activity>| async move {
            tokio::time::timeout(Duration::from_secs(1), activity.idle(Duration::ZERO)).await
        };

        let (mut read, sent, _, kept_alive) = open(1 << 16, stream_tip);
        let (mut write, opened) = (sent.await, Instant::now());
        // odd rounds: a keepalive; even: a frame of a flag unknown here + 3 bytes (skipped, heard)
        for round in 1..=7 {
            let wrote = next(&mut read).await;
            assert_eq!(wrote, Wrote::Message(vec![7]), "client frames, round {round}");
            let frame: &[u8] =
                if round % 2 == 1 { &KEEPALIVE_FRAME } else { &[0x10, 0, 0, 0, 3, 1, 2, 3] };
            write.write_all(frame).await.expect("client frame sent");
        }
        assert_eq!(opened.elapsed(), Duration::from_secs(210), "seven quiet 30 s stretches");
        assert!(!kept_alive.is_finished(), "kept alive: still open");

        let (mut read, sent, activity, silent) = open(1 << 16, stream_tip);
        let (_write, opened) = (sent.await, Instant::now());
        let mut wrote = Vec::new();
        while !matches!(wrote.last(), Some(Wrote::Status(_) | Wrote::End)) {
            wrote.push(next(&mut read).await);
        }
        // the 90 s message + the limit fall due together: the response side goes first
        let expected = [vec![Wrote::Message(vec![7]); 3], vec![Wrote::Status(8)]].concat();
        assert_eq!(wrote, expected, "silent: 30 s, 60 s, 90 s, then RESOURCE_EXHAUSTED");
        assert_eq!(opened.elapsed(), CLIENT_SILENCE_LIMIT, "silent: ended at the limit");
        assert_eq!(next(&mut read).await, Wrote::End, "silent: its direction finished");
        assert_eq!(closed(activity).await, Ok(()), "silent: no stream left open");
        assert!(silent.await.expect("call ran"), "silent: status frame written");

        let get_block = &opening("/zcash.lightclient.v2.IndexService/GetBlock")[..];
        let (mut read, sent, _, slow) = open(1 << 16, get_block);
        let (_write, opened) = (sent.await, Instant::now());
        let mut wrote = Vec::new();
        while !matches!(wrote.last(), Some((_, Wrote::Status(_) | Wrote::End))) {
            let frame = next(&mut read).await;
            wrote.push((opened.elapsed().as_secs(), frame));
        }
        let expected = [
            (30, Wrote::Keepalive),
            (60, Wrote::Keepalive),
            (70, Wrote::Message(vec![7])),
            (70, Wrote::Status(0)),
        ];
        assert_eq!(wrote, expected, "slow answer: (seconds, frame), a keepalive per idle 30 s");
        assert!(slow.await.expect("call ran"), "slow answer: ended by its status");

        // case, the client's cancel after its request (`None` = its side closed)
        #[rustfmt::skip]
        let cancels: [(&str, Option<&[u8]>); 3] = [
            ("its side closed",              None),
            ("a cancel frame",               Some(&[0x20, 0, 0, 0, 0])),
            ("a cancel frame with a length", Some(&[0x20, 0, 0, 0, 9])),
        ];
        for (case, cancel) in cancels {
            let (mut read, sent, activity, cancelled) = open(1 << 16, stream_tip);
            let mut write = sent.await;
            assert_eq!(next(&mut read).await, Wrote::Message(vec![7]), "{case}: open first");
            let cancelling = Instant::now();
            match cancel {
                None => write.shutdown().await.expect("client closes its side"),
                Some(frame) => write.write_all(frame).await.expect("cancel frame sent"),
            }
            assert_eq!(next(&mut read).await, Wrote::End, "{case}: no status frame");
            assert_eq!(cancelling.elapsed(), Duration::ZERO, "{case}: at once");
            assert_eq!(closed(activity).await, Ok(()), "{case}: no stream left open");
            assert!(!cancelled.await.expect("call ran"), "{case}: no status frame written");
        }

        // case, what the client writes after its request, status
        #[rustfmt::skip]
        let refused: [(&str, &[u8], u8); 4] = [
            ("a third message frame",          &[0x00, 0, 0, 0, 0],    3),
            ("a keepalive with a body",        &[0x40, 0, 0, 0, 1],    3),
            ("the status flag",                &[0x80, 0, 0, 0, 1],    3),
            ("an unknown frame past 64 KiB",   &[0x10, 0, 1, 0, 1],    8),
        ];
        for (case, after, status) in refused {
            let (mut read, sent, activity, _) = open(1 << 16, stream_tip);
            let mut write = sent.await;
            write.write_all(after).await.expect("sent");
            assert_eq!(next(&mut read).await, Wrote::Status(status), "{case}");
            assert_eq!(closed(activity).await, Ok(()), "{case}: no stream left open");
        }

        let (mut read, sent, _, unread) = open(16, range);
        let mut write = sent.await;
        for _ in 0..7 {
            tokio::time::sleep(Duration::from_secs(30)).await;
            write.write_all(&KEEPALIVE_FRAME).await.expect("keepalive sent");
        }
        assert_eq!(admission.held(), 1, "unread range, keepalives: its slot held past 200 s");
        let mut wrote = Vec::new();
        while !matches!(wrote.last(), Some(Wrote::Status(_) | Wrote::End)) {
            wrote.push(next(&mut read).await);
        }
        let whole = [vec![Wrote::Message(vec![7; 64]); 4], vec![Wrote::Status(0)]].concat();
        assert_eq!(wrote, whole, "unread range, keepalives: four messages, OK");
        assert!(unread.await.expect("call ran"), "unread range, keepalives: ended by its status");
        assert_eq!(admission.held(), 0, "range answered: its slot back");

        let (mut read, sent, _, _) = open(16, range);
        let (_write, opened) = (sent.await, Instant::now());
        tokio::time::sleep(CLIENT_SILENCE_LIMIT - Duration::from_secs(1)).await;
        assert_eq!(admission.held(), 1, "unread range, silent: held until the limit");
        tokio::time::sleep(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        let freed = (admission.held(), opened.elapsed());
        assert_eq!(
            freed,
            (0, CLIENT_SILENCE_LIMIT),
            "unread range, silent: slot back, nothing read"
        );
        let mut wrote = Vec::new();
        while !matches!(wrote.last(), Some(Wrote::Status(_) | Wrote::End)) {
            wrote.push(next(&mut read).await);
        }
        assert_eq!(wrote, [Wrote::End], "unread range, silent: closed inside its first message");

        // P = the range's path frame, R = its empty request, K = a keepalive, U = an unknown
        // frame + 3 bytes, C = a cancel frame
        let (p, r) = range.split_at(range.len() - 5);
        let (k, u, c) =
            (&KEEPALIVE_FRAME[..], &[0x10, 0, 0, 0, 3, 1, 2, 3][..], &[0x20, 0, 0, 0, 0]);
        let answered = Wrote::Message(vec![7; 64]);
        // case, what the client writes, whether it then closes its side, the server's first
        // frame, seconds until it
        #[rustfmt::skip]
        let openings: [(&str, Vec<u8>, bool, Wrote, u64); 14] = [
            ("K P R",                           [k, p, r].concat(),                    false, answered.clone(),  0),
            ("U P R",                           [u, p, r].concat(),                    false, answered.clone(),  0),
            ("P K U R",                         [p, k, u, r].concat(),                 false, answered,          0),
            ("C P R",                           [c, p, r].concat(),                    false, Wrote::End,        0),
            ("P C R",                           [p, c, r].concat(),                    false, Wrote::End,        0),
            ("a path that is not UTF-8",        framed(&[0xff, 0xfe]),                 false, Wrote::Status(12), 0),
            ("a path of 257 bytes, none sent",  vec![0x00, 0, 0, 1, 1],                false, Wrote::Status(12), 0),
            ("a keepalive with a body, then P", [&[0x40, 0, 0, 0, 1, 9], p].concat(),  false, Wrote::Status(3),  0),
            ("P, the status flag",              [p, &[0x80, 0, 0, 0, 1, 0]].concat(),  false, Wrote::Status(3),  0),
            ("P, an unknown frame past 64 KiB", [p, &[0x10, 0, 1, 0, 1]].concat(),     false, Wrote::Status(8),  0),
            ("closed inside P",                 p[..20].to_vec(),                      true,  Wrote::End,        0),
            ("P, closed inside R's header",     [p, &r[..1]].concat(),                 true,  Wrote::End,        0),
            ("K U, no P",                       [k, u].concat(),                       false, Wrote::End,        10),
            ("P K U, no R",                     [p, k, u].concat(),                    false, Wrote::End,        10),
        ];
        for (case, written, closes, wrote, seconds) in openings {
            let (mut read, sent, _, _) = open(1 << 16, &written);
            let (mut write, opened) = (sent.await, Instant::now());
            if closes {
                write.shutdown().await.expect("client closes its side");
            }
            let first = (next(&mut read).await, opened.elapsed().as_secs());
            assert_eq!(first, (wrote, seconds), "{case}: (first frame, seconds)");
        }
    }
}
