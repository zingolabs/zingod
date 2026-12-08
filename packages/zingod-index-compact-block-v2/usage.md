# zingod-index-compact-block-v2

The light client protocol v2 compact-block index (draft ZIP, `zcash.lightclient.v2`). One record
per height: the block's gRPC-framed v2 `CompactBlock`, ready to send for `GetCompactBlockRange`.

Built only with the `lcp-v2` feature (off by default: the crate is empty without it).
zingod enables the index with `index.compact_block_v2.enabled = true` (off by default).

## On disk

Same shape as [`zingod-index-compact-block`](../zingod-index-compact-block/usage.md): one
`Variable` sequence, `"blocks"`, record `h` = the framed message for height `h`, its own store
(`IndexKind::CompactBlockV2`, `FORMAT` 1).

## What one record holds

`encode_compact_block_v2(&Block, &BlockFees, &BlockTreeNodes)`:

- `vtx`: shielded transactions only (any Sapling spend or output, Orchard or Ironwood action),
  `index` = position in the block, `fee` from utxo-set's `BlockFees` (coinbase or past `u32` = 0)
- `chain_metadata`: tree sizes after the block, from tree-state (`BlockTreeNodes.sizes`)
- `tree_nodes`: every node at levels 8..=31 the block completes, per pool, level then index
  (absent when none)
- `frontiers`: at heights that are multiples of 1024, the tree before the block, per pool: node
  (ℓ, ⌊s / 2^ℓ⌋ − 1) for each set bit ℓ of its size s, ascending ℓ (leaf included)
- `transparent_filter`: the block's BIP 158 Golomb-coded set (below), built inside the fold

Records are served verbatim: no pool projection, no decode.

## Transparent filter

Draft ZIP "Filters": BIP 158's encoding with P = 28 and M = 401884653.

- Items, in block order, duplicates removed:
  - `0x10 || scriptPubKey` for each transparent output, except an empty script or one that
    starts with `OP_RETURN` (`0x6a`);
  - `0x11 || txid (internal order) || I2LEOSP_32(index)` for each input of every non-coinbase
    transaction. These are outpoints, not the spent scripts, so building needs no UTXO lookup.
- SipHash-2-4 key: the block hash's first 16 bytes in internal order, read as two
  little-endian u64s (`k0`, `k1`), as BIP 158 derives them.
- Encoding: CompactSize N, then the Golomb-Rice deltas of the sorted
  `(siphash(item) · N · M) >> 64`. No items encode as the single byte `0x00`.

The API (encoding only: matching is the client's):

| Item | What it is |
|---|---|
| `Gcs` | A filter's parameters (`k0`, `k1`, `p`, `m`). `Gcs::transparent(&hash)` builds the v2 ones. `encode` / `encode_set` build a filter. |
| `transparent_items(&Block)`, `output_item(script)`, `input_item(txid, index)` | The items above. |
| `transparent_filter(&Block)` | The bytes `CompactBlock.transparent_filter` holds. |

Tests check it four ways:

- BIP 158's published testnet vectors (`tests/data/bip158_testnet-19.json`, each block reduced
  to its output scripts) are reproduced byte for byte at P = 19, M = 784931.
- At the v2 parameters, sets of 0 to 2 000 generated items encode to the bytes rust-bitcoin
  0.32's `GcsFilterWriter` produced for them (`tests/data/gcs_p28_m401884653.json`). No test
  links rust-bitcoin.
- A realistic block yields exactly its expected items.
- A golden vector, `tests/data/transparent_filter_golden.json` (block hash, the SipHash keys,
  the items, the filter in hex, plus one absent item), generated with rust-bitcoin, is
  reproduced. A light client copies it to check its own matcher.

Cost, measured in release on an i9-13900H: about 0.6 µs for a 2-transaction block (4 items),
about 300 µs for a 500-input, 1000-output block (1500 items), so roughly 0.2 µs per item.

## Full blocks

`GetBlock` and `StreamTip` send full v2 `Block`s, which are never stored. `encode_block(record,
&Block, &[FullCiphertexts])` builds one per request from the block's consensus bytes (decoded by
`zingod-source::decode_full_block`) over its stored record, which supplies `chain_metadata`,
`tree_nodes`, `frontiers` and each shielded transaction's fee. A transparent-only transaction's
`fee` is 0 (not provided): its spent values are not at hand. A coinbase's `vin` holds its one
input, the null outpoint. `encode_transaction` builds one
`Transaction` (also `StreamTip`'s `mempool_add`).

## Building

- `CompactBlockV2IndexWriter::run(blocks, fees, nodes)`: fees off utxo-set's `FeeSink`, nodes off
  tree-state's `TreeNodeSink` (`TreeStateIndexWriter::run_with_nodes`), one item each per step,
  held heights included.
- Tree-state hands over what its own fold already hashed: fresh blocks' nodes off their deltas,
  held blocks' read back off its level tables (with the feature, tree-state retains every index
  at levels 8..=31, store `FORMAT` 2). No second hashing pass.
- At the tip the NFS folds utxo-set and tree-state first and passes both inputs to `fold`
  (`zingod-nfs::fold_block`); a producer already durable at the block is read back instead.

## Serving

`CompactBlockV2Reader<V>`: `block(h)` (framed record), `resident_block(h)` on an
NFS publication's layered view. `RangeCursor` walks a height range either direction in
1 MiB windows, records back to back, unchanged.
