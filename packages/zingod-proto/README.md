# zingod-proto

Rust bindings (prost + tonic) for the
[lightwallet-protocol](https://github.com/zcash/lightwallet-protocol) gRPC
surface that `zingod-grpc` serves, and for zebrad's indexer service that the
chain view subscribes to. Vendored for the local `service.proto` edits below and
the `bytes::Bytes` fields.

## Modules

- `proto::compact_formats` — `CompactBlock`, `CompactTx`, `ChainMetadata`,
  `CompactSaplingSpend`, `CompactSaplingOutput`, `CompactOrchardAction`, …
- `proto::service` — `CompactTxStreamer` messages plus
  `compact_tx_streamer_client` (no server stub). Compact-format
  types are mapped onto `proto::compact_formats` rather than duplicated.
  `RawTransaction.data` is `bytes::Bytes`, so fanning one transaction out to
  many streams is a refcount bump.
- `proto::zebra_indexer` — zebrad's indexer service (`zebra.indexer.rpc`:
  `ChainTipChange`, `NonFinalizedStateChange`, `MempoolChange`, `GetBlock`,
  `GetBlockRange`): zebra's `zebra-rpc/proto/indexer.proto` plus `GetBlockRange`
  (Zingod's zebra fork). Zingod is a client (`zingod-source`: push streams and block
  fetch, `[[trusted_validators]] indexer_address`); the server half serves tests'
  fake zebrad.
- `LIGHTWALLET_PROTOCOL_VERSION` — the newest release the vendored protos hold (newest
  `## [vX.Y.Z]` heading of `lightwallet-protocol/CHANGELOG.md`), served as
  `LightdInfo.lightwalletProtocolVersion`. An `[Unreleased]` section adds no version: upstream
  has not numbered it, so its additions are stated only by their own `LightdInfo` flags.
- `FILE_DESCRIPTOR_SET` — the encoded descriptors of `service.proto` and
  `compact_formats.proto`, comments included: what `zingod-grpc`'s server reflection answers from.
- `frame` — gRPC length-prefixed framing (`[0x00][len u32 BE][message]`):
  `FRAME_HEADER`, `frame_into` (frame a message written in place), `framed_len`
  and `split_frame` (walk framed bytes). One implementation for every crate that
  writes or reads gRPC frames by hand.

## Layout

```text
lightwallet-protocol/             upstream repository (git subtree), with local edits
lightwallet-protocol/walletrpc/   its protos (contents: CHANGELOG.md)
proto/compact_formats.proto       → symlink into lightwallet-protocol/
proto/service.proto               → symlink into lightwallet-protocol/
proto/zebra_indexer.proto         zebra's indexer.proto + GetBlockRange
```

`lightwallet-protocol/` is a squashed `git subtree` of upstream at `v0.7.0`. To move it, from
the repository root:

```sh
git subtree pull --prefix=packages/zingod-proto/lightwallet-protocol \
    https://github.com/zcash/lightwallet-protocol.git <tag> --squash
```

The local edits below are commits on top, so a pull merges upstream under them.

Local edits to upstream `service.proto`: `Ping` / `Duration` / `PingResponse`
and `GetBlockNullifiers` removed (`StandardFee` moved below `GetAddressUtxosReplyList` with
them); `GetBlockRangeNullifiers` (deprecated upstream) commented
TODO: REMOVE (served only while wallets call it); `GetTaddressTxids` marked
`option deprecated = true` and kept — see
[the book](../../book/src/wallets/methods.md#deprecated-and-unsupported).

Local edit to upstream `README.md`: the server list names Zingod in place of Zaino.

## Generation

`build.rs` generates the bindings into `OUT_DIR` on every build, so building
needs `protoc` (on `PATH`, or named by `PROTOC`). Nothing generated is
committed. `CompactTxStreamer` is generated client-only: `zingod-grpc` serves it
by dispatching on the request path, not through a tonic server.

To move to a new upstream release, replace `lightwallet-protocol/` with that
tag's contents (`CHANGELOG.md`, `LICENSE`, `README.md`, `walletrpc/`), re-apply the local
edits above, update the vendored commit named above, and record the change in a
`.changeset/` file ([RELEASING.md](../../RELEASING.md)).
