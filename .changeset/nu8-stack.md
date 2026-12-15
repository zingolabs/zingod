---
default: minor
---

# zingod: NU8 release stack; v7 transactions (ZIP 248) indexed

- NU8 (ZIP 280, branch id `42e13092`) activates at 3,685,000 on mainnet and 4,726,000 on
  testnet (compiled in; a regtest validator's schedule lists it like any upgrade):
  `GetLightdInfo` names it and serves its branch id, and a v5+ transaction signed for it is
  admitted from its activation
- v7 transactions decode into every index: transparent inputs and outputs, Sapling, Orchard
  and Ironwood from their effect bundles, each pool's value balance from its value pool delta,
  the block height from the coinbase bundle
- a v7 fee counts the ZIP 233 amount (value removed from circulation), so compact blocks and
  the mempool report the fee the transaction states
- ZIP 273 post-quantum transparent inputs and outputs are indexed: the UTXO set and fees count
  them, and the transparent-address index keeps what each post-quantum lock received in a new
  `pq_receives` map
- the vendored lightwallet-protocol moves to upstream `main` at `04ebce1`
  (zcash/lightwallet-protocol#39, after `v0.6.0`, not yet tagged), and Zingod serves all of it:
  - compact blocks and `GetMempoolTx` carry `CompactTx.pqVin` and `pqVout`, each output under
    its outpoint index. `GetBlock` always includes them; `GetBlockRange` and `GetMempoolTx`
    include them when `poolTypes` names the new `PQ_TRANSPARENT`, which `TRANSPARENT` does not
    imply
  - the address methods accept a post-quantum lookup address (a `tu` Unified Address whose only
    receiver is one post-quantum receiver) beside legacy addresses, mixed in one request. A
    post-quantum `GetAddressUtxosReply` names the canonical address, has no `script` and sets
    `pq`
  - `GetLightdInfo` sets `pqCompactSupport` when the compact-block index is enabled, and
    `pqTransparentSupport` when the transparent-address index is. `lightwalletProtocolVersion`
    stays `v0.6.0`, the newest tagged release: check the two flags, not the version, for
    post-quantum support
- `GetAddressUtxos` and its stream with `maxEntries` read only as far as the last entry they
  return, so an address past the per-request row limit can be read in pages; before, the limit
  refused it whatever `maxEntries` said. An address listed twice in one request, however it is
  spelled, is answered once
- **resync the transparent-address and compact-block indexes** (delete their directories): each
  format is now 2, and a format 1 directory is refused at start. A compact-block record built
  before this change lacks `pqVin` and `pqVout`. No other index changes on disk
- refused by name, not indexed: a block or mempool v7 transaction that breaks a
  transaction-local ZIP 248 consensus rule decidable without curve arithmetic (bundle
  registry, required effecting and authorizing data, coinbase restrictions, delta signs and
  ranges, deltas summing to zero, duplicate or null prevouts, undefined post-quantum
  schemes), a block with a second coinbase, a v4 transaction with a nonzero Sapling
  balance and no Sapling spends or outputs, and a transaction whose expiry height is above
  ZIP 203's 499,999,999. Such a block does not decode, so nothing past it
  is indexed; such a transaction in a trusted validator's mempool is logged and never
  served; `SendTransaction` refuses one as malformed and relays nothing
- the mempool holds each transaction decoded: a trusted validator's listed transaction whose
  bytes do not decode, or are another transaction's, is not held, so `GetMempoolTx` no longer
  answers `INTERNAL` for one
- zingod-persistence: a manifest slot is 32 KiB per map table, 64 KiB at least, so an index of
  three maps fits at the default fanout; one- and two-map indexes keep their files
- dependencies: librustzcash NU8 releases (`zcash_primitives` 0.32, `zcash_protocol` 0.12,
  `zcash_transparent` 0.13) from the lazy-decompression fork, `orchard` 0.17,
  `sapling-crypto` 0.10 and `incrementalmerkletree` 0.9.2 from crates.io,
  zebra-network 21 / zebra-chain 20 from the zebra fork (8.0.0)
- zingod-peers: a peer answering a transaction request with a different transaction no longer
  ends the request at once; it stays unanswered until the request timeout (zebra-network 18)
