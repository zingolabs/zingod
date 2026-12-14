# Protocol files

The wallet API is defined by the
[LightWallet Protocol](https://github.com/zcash/lightwallet-protocol) `.proto` files and their
CHANGELOG. There is no ZIP for it. Zingod reports the newest protocol release it implements in
`GetLightdInfo.lightwalletProtocolVersion`. The files below can be ahead of that release: an
addition upstream has not released yet has no version, and `GetLightdInfo` states it with its
own field instead (see [server info](connecting.md#server-info)).

The files below are the ones Zingod builds from. They differ from upstream in `service.proto`:

- `Ping` and `GetBlockNullifiers` are removed, and return `UNIMPLEMENTED`.
- `GetTaddressTxids` is marked deprecated, as `GetBlockRangeNullifiers` already is upstream.
- `StandardFee` is declared further down the file.

## `service.proto`

```protobuf
{{#include ../../../packages/zingod-proto/proto/service.proto}}
```

## `compact_formats.proto`

```protobuf
{{#include ../../../packages/zingod-proto/proto/compact_formats.proto}}
```
