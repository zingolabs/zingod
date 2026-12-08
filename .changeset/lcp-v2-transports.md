---
default: minor
---

# zingod, zingod-grpc: light client protocol v2 over QUIC (features `quic`, `iroh`)

- feature `quic` (brings `lcp-v2`): `[serve.quic] listen_address` serves every v2 method over
  QUIC (raw-public-key TLS 1.3, ALPN `h3` on every network), one call per bidirectional stream,
  under the gRPC listener's caps, admission and connection lifetime; a client tells the network
  by `GetServerInfoResponse.genesis_hash`, not at the handshake
- the endpoint's ed25519 key is generated under `<state_dir>/quic` at first boot; its id is
  logged, and listed in `GetServerInfoResponse.transports` with `[serve.quic] public_address`
  when that is set
- feature `iroh` (brings `quic`): the same endpoint, and `[serve.quic] dht_address` (an
  `ip:port`, nothing else) is published to the BitTorrent Mainline DHT under the endpoint id, so
  a client can reach the server knowing only that id
- call framing: a stream carries only frames, each flag, length, body. The first message frame
  is the method's gRPC path (at most 256 bytes), the second the request; a path this server does
  not serve answers `UNIMPLEMENTED`. The status frame is `0x80`, length 1, the gRPC code. A
  client's cancel frame (`0x20`) ends its call with nothing further written. Keepalive (`0x40`)
  and unknown frames are skipped anywhere; the server writes a keepalive after 30 s without
  writing and ends a call with no client frame for 90 s (`RESOURCE_EXHAUSTED`)
