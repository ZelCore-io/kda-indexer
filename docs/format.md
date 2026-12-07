# kda-indexer on-disk format, version 2

This document describes the files kda-indexer writes for frozen history: segment files,
their indexes and the record encoding inside them. Everything here is format version 2
(hot store `format_version` 2, segment `format_version` 2); the record codec version byte
stays 1. A build refuses a store in another version with
`store format v1, this build reads v2: rebuild it (docs/operations.md#format-upgrade)`.
The data directory of one network looks like this:

```
<data_dir>/
  hot/            MDBX environment: dictionaries, live tail, undo, checkpoints (mutable)
  segments/       immutable range and step files + manifest.json
  etl/            temporary spool files while a range is being built (deleted afterwards)
  search/         code search index (tantivy) + manifest.json; derived, rebuildable
  search.new/     a `search rebuild` in progress (swapped in for search/ at the end)
  LOCK            held by the writing process
  search.lock     held by a `search rebuild` (and briefly by the tail stage's manifest writes)
  merkle-unverified.jsonl   backfill blocks whose payload Merkle roots did not verify
```

A snapshot directory (`kda-indexer snapshot --out DIR`) holds `hot/`, `segments/`, `search/`
(when the source has one) and `SNAPSHOT.json` (format versions, network, frontiers, tail checkpoints, manifest blake3;
no paths).

Segments refer to names (accounts, modules, event names, public keys, module hashes) by
the dense integer ids stored in the `hot/` dictionaries. A `segments/` directory is only
readable together with the `hot/` store it was written with; copy both together.

Integers are little-endian unless stated otherwise. `varint` is unsigned LEB128.
`bytes` is a varint length followed by that many raw bytes.

## Changes from version 1

Version 2 is one reindex that bundles every stored-bytes change pending at the time. A v1 store
cannot be upgraded in place; rebuild it (`docs/operations.md`, "Format upgrade").

- **Transfer rule.** A transfer is chainweb-data's `mkTransferRows` row: the qualified event
  name ends in `TRANSFER`, the event has exactly three params, `from` and `to` are strings,
  and the amount is a number, a string with a leading rational, or an object whose
  `decimal` or `int` member is one of those. Version 1 took only events named exactly
  `TRANSFER` with a number or a one-key `{"decimal"|"int"}` amount. The rule drives the
  record's `transfers` list and the `xfer` postings (keyed by the event's module). The
  transfer sides in `acct` keep the version 1 rule: only an event named exactly `TRANSFER`
  (and passing the amount check above) gives its `from` and `to` an `acct` posting, so a
  `WIZ_TRANSFER (id, from, to)` event never makes the NFT id or the receiver string an
  account. Coinbase TRANSFER events count, as before.
- **`pact` posting family** (family byte 5, file `pact.pst`, `TailPostings` family 5): the
  defpact history. Entity = the first 8 bytes of the pactId, big-endian. A tx is posted when
  it has a pactId: an exec whose output `continuation.pactId` is set (it starts a pact) and
  every `cont` step (`payload.cont.pactId` of the cmd, else the output's). Readers verify
  the full pactId on the record. The hot `Defpacts` table is deprecated: the tail no longer
  writes it, nothing reads it, and rows left by older versions stay until an undo of their
  block removes them.
- **`sndr` posting family** (the sender index; family byte 6, file `sndr.pst`, `TailPostings` family 6):
  the txs an account sent. Entity = the AccountId of `meta.sender`
  (`kdx_decode::index::sender_of`). A tx is posted when it is a user tx whose cmd parses (not
  `cmd_unparsed`), `meta.sender` is a string and it is an indexable account (1..=256 bytes):
  exactly the rule that gives the sender its `acct` posting, so `sndr(A) ⊆ acct(A)`. Additive,
  no version bump: the tail writes family-6 rows with undo ops like every family;
  `kdx_hot::sndr::backfill` adds them to a tail written without them and sets
  `Meta sndr_hot = 1` (u64); a new hot store gets `sndr_hot = 1` at init (its tail is
  empty); `hot drop-family sndr` removes them (see operations.md). In
  segments `sndr.pst` is an optional file (see "Optional files"). The range writer stores it
  for every new step, range, merge and rebuild. The freezer takes a step's `sndr` postings
  from the hot rows once `Meta sndr_hot = 1`; before that it derives them from the records
  (`indexed_sender` plus the dictionary), never from a partial set of rows. A merge reads each
  step's `sndr.pst` and derives the postings from the records of a step without one, so the
  merged bytes are the same either way.
- **`ptok` posting family** (param tokens; family byte 7, file `ptok.pst`, `TailPostings`
  family 7): for every event, at every place in its params' aeson text (`param_text`, object
  keys included) where `k:`, `w:`, `r:`, `u:`, `m:`, `p:` or `c:` occurs, the token is the
  run of printable ASCII other than `"` and `\` starting there (at most 256 bytes)
  (`kdx_decode::ptok`). Entity: the prefix's index in `kwrumpc` in the top 3 bits, then the
  first 9 token bytes after the `:` as base-95 digits (byte − 0x20, 0 past the end), so
  entities sort like their tokens and every token starting with a literal is one contiguous
  entity range: the sorted entity lists of the posting files and of `TailPostings` are the
  token dictionary. A tx with more than 4096 prefix places (`MAX_PLACES_PER_TX`, all its
  events), more than 64 distinct entities (`MAX_ENTITIES_PER_TX`), or an output with no JSON
  value form (`output_unrepresentable`) is posted only under `OVERFLOW_ENTITY` (`7 << 61`, no
  token's), which every seek reads, so no cap hides a row and a tx writes at most 64 family-7
  rows. Optional like `sndr`, and opt-in: `Meta ptok_hot = 1` (set only by
  `kdx_hot::sndr::backfill_ptok`, the hot pass of `add-index --only ptok`; removed by
  `hot drop-family ptok`); the tail writes family-7 rows only while it is set. The freezer always
  derives a step's `ptok` postings from the records' rendered outputs, and a merge does so for
  a step without `ptok.pst`. Read only by the compat `/txs/events?param=` seek, and only when
  every range has `ptok.pst` and `ptok_hot = 1`; the seek intersects the `ptok` union with the
  walk's own event lists, so it never reads a tx the walk would not.
- **Key filters** (`kf.fil`): optional per-range Binary Fuse 8 filters over the rk/bh
  key prefixes (see "`kf.fil`"), written by the range writer next to `sndr.pst`.
- **Versions.** Hot `Meta format_version` 2; `manifest.json` and every `range.toml`
  `format_version` 2. Posting files keep their own version byte 1 and records keep 1.
- **MDBX** opens with 64 named-database slots (`max_dbs`; 32 before), room for later
  additive tables.
- **Merkle bit.** Ingest recomputes the payload Merkle roots from the leaves the node served
  (see "Payload Merkle verification") and sets the block record's `merkle_verified` when all
  three match. Version 1 never set it. The bit's position is unchanged; only its value is
  new.

## Identifiers

| Id | Definition |
|---|---|
| TxKey | u64 `height (32 bits) | chain (8) | position (16) | reserved (8)`; position 0 is the coinbase, 1..n the user txs in payload order. Big-endian when stored as bytes. |
| TxNum | Dense u64 sequence over frozen txs in TxKey order, coinbase included, starting at 0. |
| BlockOrd | `height × 20 + chain`. Inside a range the slot is `BlockOrd − start × 20`. |
| AccountId, ModuleId, EventNameId, PubKeyId, ModuleHash id | u32, dense from 0, in first-seen order; never reused or deleted. |
| CodeHash | blake2b-128 of an `exec` code body. |

Every name is interned when a block is indexed, before its records are encoded. An account
string is interned only when it is 1..=256 bytes (`coin` allows at most 256 characters);
longer strings are not accounts and get no id or posting. The `unindexed_accounts` counter
in the hot store's `Counters` counts them. In the hot store, `DictFwd` is keyed by the name,
or by `0xFF ‖ blake2b-256(name)` when the name is longer than 480 bytes, so no key reaches
the MDBX key-size limit. A write txn stores a new name only when neither the name
(`DictFwd`) nor its id (`DictRev`) is there yet. Otherwise the writer's in-memory dictionary
is stale: the txn fails and the writer reloads the dictionary. `kda-indexer verify dict`
checks the two tables against each other ([operations.md](operations.md#checking-the-name-dictionaries-verify-dict)).

Before the chain-graph change (height 852,054 on mainnet01) only 10 chains exist, so slots
of the missing chains are empty. Empty slots are allowed anywhere.

## Ranges, steps and the manifest

History is cut into height ranges `[start, end)` that cover all chains. A **range** spans
100,000 heights (written by the backfill, or by merging steps, zstd level 19). A **step**
spans 10,000 heights (written by the freezer from the hot tail, zstd level 9). Both use the
same files; `range.toml` says which kind it is.

`segments/manifest.json`:

```json
{
  "format_version": 2,
  "network": "mainnet01",
  "entries": [
    { "kind": "range", "start": 0, "end": 100000,
      "first_txnum": 0, "tx_count": 1234567, "block_count": 1000000 }
  ],
  "frontier": 100000,
  "next_txnum": 1234567
}
```

Entries are contiguous in heights and in TxNums. `frontier` is the last entry's `end`;
`next_txnum` is the TxNum the next step or range starts at. Only listed entries are read;
files of unlisted ranges are leftovers and are deleted or rebuilt.

## File names

`{network}-{file}-{start:09}-{end:09}.{ext}`, `end` exclusive, for example
`mainnet01-txs-007300000-007400000.seg`.

| file | ext | contents |
|---|---|---|
| `txs` | `.seg` (+ `.off`, `.conf`) | tx records in TxNum order |
| `blocks` | `.seg` (+ `.off`, `.conf`) | block records in BlockOrd order (present slots only) |
| `keys` | `.ef` | first TxNum of every slot |
| `rk` | `.idx` | request key → tx |
| `bh` | `.idx` | block hash → slot |
| `acct`, `xfer`, `pk`, `evt`, `code`, `pact` | `.pst` | posting lists |
| `sndr` | `.pst` | posting lists of the `sndr` family (optional) |
| `kf` | `.fil` | block-hash and request-key filters (optional) |
| `range` | `.toml` | range header with blake3 of every other file |

### Optional files

`sndr.pst` and `kf.fil` are optional: a range has one exactly when its `range.toml` lists it
under `[files]` (with size and blake3, like every file). The required set
(`range_file_names`) is unchanged. Everything that keeps, copies or swaps a range's files
takes the listed set (`files::listed_files` / `files::entry_files`): the startup cleanup
(`remove_unlisted`), `snapshot`, `rebuild-range`'s swap and `segments check`. When a
`range.toml` cannot be read, the cleanup keeps every optional name of the range rather than
delete one.

At range open:

- not listed: the range has no `sndr` lists / no filter (a range written before the sender index);
- listed but missing on disk: the same, with a WARN and `kdx_segment_optional_missing{file}`;
  the range still opens (a rollback and re-upgrade still starts; `add-index` restores it);
- a listed `sndr.pst` with a bad header fails the open (fail-closed);
- a listed `kf.fil` is read whole into memory and used only when its size and blake3 match
  `range.toml`, its header decodes, and each filter's `n_keys` fits the range (at most
  `bh_keys` / `rk_keys`, zero exactly when those are zero). Otherwise the range is read
  without a filter (WARN, `kdx_key_filter_untrusted`) and every lookup probes its index as
  before: a damaged filter can cost time, never turn a stored key into a miss.

`segments add-index` adds the optional files to an existing range: it builds the files the
reader does not have (not listed, listed but missing, or an untrusted `kf.fil`) plus a new
`range.toml` (the old fields, `[postings.sndr]` and the new `[files]` entries) in
`segments/rebuild.<start>/`, and swaps them in through the `rebuild-range` journal with
`range.toml` last. The result is byte-identical to what the range writer writes for the same
records and dictionary. The hot pass then adds family-6 `TailPostings` rows and their undo
ops and sets `Meta sndr_hot = 1` (`kdx_hot::sndr::backfill`).

`Segments::sender_ready()` is true when every range has its `sndr` lists;
`kdx_key_filter_bytes` is the filter memory of the newest view.

## Write ordering

1. Records are encoded and spooled to `etl/` (zstd level 1), sampled for the dictionaries.
2. All files are written into a temporary directory `segments/.tmp-{network}-{start}-{end}/`
   through a 16 MB buffered writer and `fsync`ed once each. `range.toml` is written last,
   after blake3 of every other file is known.
3. Every file is renamed into `segments/`, `range.toml` last; the directory is `fsync`ed.
4. `manifest.json` is replaced atomically (temp name, `fsync`, rename, directory `fsync`).

No file is modified after its rename. A crash before step 4 leaves files that the manifest
does not list; `segments check` reports them as orphans and the next build of that range
replaces them.

### Backfill commit order and resume

A backfill range commits in this order:

1. `RangeWriter::finish`: steps 1–3 above (files renamed into `segments/`, directory fsynced).
2. One MDBX write txn in the hot store: the dictionary names first interned by this range,
   the `Headers` stage checkpoint per chain (last height and hash of the range),
   `next_txnum`, `frozen_frontier`, and `Meta dict_lens@{end}` (dictionary size per kind
   after the range).
3. Step 4 above: `manifest.json` replaced.

The manifest is the source of truth. On start, backfill:

- finishes a committed `rebuild-range` swap (a `segments/rebuild.<start>/` with its journal
  `rebuild.json`: every file is hard-linked to `.swap-<name>` and renamed over the old one,
  then the journal and the dir are removed) and removes an uncommitted rebuild dir; readers
  take a committed rebuild's files from that dir until the journal is gone;
- deletes everything under `etl/` (raw spools and posting runs are never reused);
- deletes every file and temp directory in `segments/` that the manifest does not list;
- when the hot store's `frozen_frontier`/`next_txnum` or `Headers` checkpoints differ from
  the manifest, resets them to the manifest frontier (checkpoints re-derived from the last
  range's block hashes); if the hot store was ahead (a crash between steps 2 and 3) and
  holds no tail data, the names above `dict_lens@{frontier}` are dropped, so the range is
  rebuilt with the same ids and the same bytes;
- continues at `manifest.frontier`.

### Tail and freezer commit order

The live tail never writes segments. Its single writer commits one MDBX txn per
`tail.commit_ms` / `tail.commit_blocks`: names interned in block-apply order, the block rows
(`Headers`, `HeaderByHash`, `TailTxs`, `TailRk`, `TailPostings`, `Defpacts`, counters), one
`Undo` row per block and the chain's `Tail` checkpoint. A reorg unwinds to the fork point
and applies the new branch in the same txn.

The freezer moves the step `frontier..frontier+step_heights` once every chain's stored tip
is at least `finality_depth` above its end:

1. The step is written from the hot rows (`RangeWriter`, steps 1–3 above, `freezer.zstd_level`).
2. `manifest.json` is replaced (step 4 above).
3. One MDBX txn deletes the step's `Headers`, `HeaderByHash`, `TailTxs`, `TailRk` (rows
   owned by those txs), `TailPostings` and `Undo` rows, and sets `frozen_frontier`,
   `next_txnum`, the `Headers` checkpoints (hashes at `end − 1`) and `dict_lens@{end}`.

On start, files the manifest does not list are deleted, and if the manifest frontier is
above the hot `frozen_frontier` (a crash between 2 and 3) step 3 is redone. TxNums are
assigned at freeze time in (height, chain, pos) order, so a tx has exactly one TxNum and is
never both hot and frozen after step 3.

A merge rewrites ten consecutive steps that cover one aligned `range_heights` span as one
range (`backfill.zstd_level`, new dictionaries; records, TxNums and postings unchanged),
replaces the ten entries in `manifest.json`, then deletes the step files. A crash before
the manifest leaves an unlisted range (deleted on start); after it, unlisted steps (deleted
on start).

Raw spool: `etl/raw-{start}/raw-NNNNN.run`, sorted runs of `(height u32 BE, chain u8)` →
`[header, payload]` JSON, zstd level 1, k-way merged in (height, chain) order.

## Readers

The API reads through `kdx_api::store::View`: one MDBX read txn plus one `Segments`
snapshot, built in this order:

1. open the read txn;
2. `stat` `manifest.json` (dev, inode, mtime, size); when it changed since the last look,
   reload it and open only the ranges that are new (readers of unchanged entries are shared);
3. take the current `Segments` snapshot and read `frozen_frontier` (the hot frontier) in the
   txn.

Split rule: heights below the manifest frontier (`seg_frontier`) come from the segments;
heights at or above `max(hot_frontier, seg_frontier)` come from hot rows; hot rows below
`seg_frontier` are skipped.

Why every tx is seen once or briefly not at all, never twice:

- **Freeze.** The freezer commits the manifest before the MDBX txn that deletes the step's
  hot rows. A read txn that no longer sees the rows was opened after that delete, so after the
  manifest commit, and the stat in step 2 sees the new manifest. A txn that still sees the
  rows may pair with either manifest; with the new one the rows are below `seg_frontier` and
  skipped.
- **Backfill.** A range commits MDBX (its names, `frozen_frontier`, `dict_lens@end`) before
  the manifest and writes no hot rows, so heights between the two frontiers are briefly in
  neither. A txn opened before that MDBX commit whose stat sees the new manifest would hold
  segments with names it cannot resolve: when `seg_frontier > hot_frontier` and the txn has
  no `dict_lens@{seg_frontier}`, the view reopens its txn (at most twice; after a freeze the
  key is also absent until the hot delete, where the names came with the tail anyway).
- **Merge.** The merged range replaces its steps in the manifest before the step files are
  deleted. A snapshot that still lists the steps keeps their files mapped; deleted files stay
  readable through those mmaps until the last view holding them is dropped. A manifest
  reload that races the deletion retries.

A view lives for one request (its deadline): a long read txn pins pages while the tail
writes. Dictionary names come from a shared in-memory snapshot plus the view's txn for ids
past it; the snapshot reloads in the background, in short read txns, when MDBX holds
10,000 more names, after 60 s with any new name, or when MDBX holds fewer names than it (a
backfill resume dropped names of an uncommitted range).

Page cursors are a TxKey (stable when its step is frozen and merged), a sub-position and the
first 4 bytes of the hash of the block `(chain, height)` the key points into; a cursor whose
block hash changed or is gone answers `400 cursor invalidated by reorg`.

The read-only open (`HotStore::open_ro`, used by `serve`, `inspect`, `hot stats`) is MDBX
read-only mode: no geometry set, no write txn, no table created; it refuses a missing store,
a missing table or another `format_version`.

## `range.toml`

```toml
format_version = 2
network = "mainnet01"
kind = "range"            # or "step"
start = 7300000
end = 7400000
first_txnum = 0
tx_count = 0
block_count = 0
slot_width = 20
block_records = 64
level = 19
txs_dict_id = 0           # zstd dictionary ids (0 = no dictionary)
txs_dict_bytes = 65536
blocks_dict_id = 0
blocks_dict_bytes = 65536
rk_index = "ptrhash"      # or "sorted"
bh_index = "ptrhash"
rk_keys = 0
bh_keys = 0
cmd_reencoded = 0         # user txs whose served cmd does not hash to the request key

[postings.acct]           # one table per family
entities = 0
entries = 0

[files."mainnet01-txs-007300000-007400000.seg"]   # one table per file
bytes = 0
blake3 = "<hex>"
```

A range written since the sender index also has `[postings.sndr]` and the `files` entries of
`…-sndr-….pst` and `…-kf-….fil` (see "Optional files").

## `txs.seg` and `blocks.seg`

Both are [nippy-jar](https://github.com/paradigmxyz/reth/tree/main/crates/storage/nippy-jar)
containers (reth) with one column: the data file `.seg`, the offsets file `.off` (one
offset per row plus the end, preceded by one byte giving the offset width) and the
configuration file `.conf` (bincode; holds the user header below). nippy-jar compression is
not used: each row is one zstd frame compressed by kda-indexer.

**Row.** Up to 64 consecutive records (`block_records`). Decompressed:

```
u32      n                      records in this row (64 except in the last row)
u32 × (n + 1)  offsets          record i = bytes [off[i], off[i+1]) after the table
...      record bytes, back to back
```

Record `i` of the file is record `i mod 64` of row `i / 64`.

**Compression.** zstd at the range's level with a 64 KB dictionary trained on up to 20,000
records of that same file kind and range (never reused across ranges). If training is not
possible (very small ranges) the dictionary is empty and rows are compressed without one.

**User header** (`.conf`):

| field | meaning |
|---|---|
| `kind` | `txs` or `blocks` |
| `records` | record count |
| `block_records` | 64 |
| `level` | zstd level |
| `dict`, `dict_id` | the zstd dictionary and its id |
| `max_raw_row` | largest decompressed row in bytes |
| `present` | `blocks` only: one bit per slot (LSB first); record i is the i-th set slot |
| `slots` | `blocks` only: `(end − start) × 20` |

`txs.seg` holds every tx of the range in TxNum order: per block the coinbase (position 0),
then the user txs. `blocks.seg` holds one record per present slot in slot order.

## Record encoding

Every record starts with the format version byte `1`.

### Tx record

```text
u8      version = 1
u8      flags   b0 request_key  b1 cmd  b2 logs  b3 pact_tx_id
                b4 metadata     b5 continuation  b6 extra  b7 cb_req_key
u8      bits    b0 status_ok  b1 raw_tx  b2 raw_output  b3 cmd_unparsed
                b4 cmd_reencoded  (b5..b7 zero)
u8      present output-envelope keys present in the CommandResult, bit i
                = gas result reqKey logs events metaData continuation txId (0xff = all)
[8]     key     TxKey, big-endian
[32]    request_key                        if flags.b0 (user txs)
cb_req_key                                 if flags.b7 (coinbase)
        u8 form: 0 Plain [32] | 1 B64Text [32] | 2 B64Quoted [32] | 3 Other bytes(utf-8)
bytes   cmd     original signed cmd string  if flags.b1
varint  n_sigs, then per sig: u8 tag 0 = Ed25519 [64] | 1 = Other bytes(utf-8)
bytes   result  value of result.data (success) or result.error (failure)
varint  gas
[32]    logs                               if flags.b2 (absent = JSON null)
varint  pact_tx_id                         if flags.b3 (absent = JSON null)
bytes   metadata value                     if flags.b4 (absent = JSON null)
bytes   continuation value                 if flags.b5 (absent = JSON null)
varint  n_events, then per event: varint ModuleId, varint EventNameId,
        varint ModuleHash id, bytes params value
varint  n_transfers, then varint event position each (transfer events, see "Posting files")
bytes   extra value (a map)                if flags.b6
bytes   raw_tx      original tx object bytes   if bits.b1
bytes   raw_output  original output bytes      if bits.b2
```

- `cb_req_key` forms: `Plain` = base64url of the hash, `B64Text` = base64url of the utf-8 of
  that text, `B64Quoted` = the same with surrounding quotes, `Other` = any other string.
- `raw_tx` / `raw_output` hold the exact bytes the node served, present only when rendering
  the typed fields does not reproduce them byte for byte; a reader returns them verbatim.
- `cmd_unparsed`: the `cmd` is stored verbatim but is not representable JSON.
- `cmd_reencoded`: the node served a `cmd` that does not hash to the request key (seen on
  many old txs); the served bytes are stored as is.
- `extra` keeps fields that do not fit their typed slot (unexpected envelope keys or values,
  non-standard `sigs` entries); its entries win over the typed fields when rendering.

### Block record

```text
u8      version = 1
u8      flags   b0 merkle_verified  b1 raw_miner  b2 adj_refs  (b3..b7 zero)
[32]    hash, [32] parent
u8      chain
varint  height
[32]    weight, [32] target            (little-endian bytes as on the wire)
[8]     nonce, big-endian u64
varint  creation_time, epoch_start, feature_flags
[32]    payload_hash, [32] transactions_hash, [32] outputs_hash
varint  n_adjacents, then per entry: u8 chain, then
        [32] hash                       if not flags.b2 (wire order kept)
        u8 form, [32] hash if form 0    if flags.b2
bytes   chainweb_version (utf-8)
varint  miner_account (AccountId; 0xffffffff = no account string)
bytes   miner_data value (the whole minerData object)
bytes   raw_miner  original minerData bytes  if flags.b1
```

**Adjacent refs.** Segment block records always set `adj_refs`. Form 1 (a 1-byte ref) means
the adjacent parent hash equals the stored hash of block (adjacent chain, height − 1) in
the **same range**; form 0 is a raw hash. The first height of a range is always written in
raw form, so a range decodes without its neighbours. The hot store writes the plain form
(b2 clear).

`merkle_verified` is set when the payload Merkle roots recomputed from the leaves at ingest
matched (see "Payload Merkle verification"). False means not proven: the payload is
consistent with its header, but its contents were not tied to `payloadHash`.

### Payload Merkle verification

Chainweb commits to a block's payload with three Merkle roots. The header carries
`payloadHash`; the payload carries `transactionsHash` and `outputsHash`. Ingest recomputes
all three from the exact base64-decoded bytes the node served and compares them. The block
header hash itself is not recomputed; headers come from the local node and parent linkage
is checked separately.

- **Hash.** SHA-512/256, as defined in FIPS 180-4 (its own initial values; not SHA-512 cut
  to 32 bytes).
- **Leaves.** Each input is prefixed with a two-byte big-endian type tag. The leaf hash is
  `H(0x00 ‖ tag ‖ bytes)`. Tags: transaction `0x0013`, transaction output `0x0014`,
  minerData `0x0017`, coinbase output `0x0018`.
- **Inner nodes.** `H(0x01 ‖ left ‖ right)`.
- **Child roots.** When a tree's entry is itself a root (the payload tree), it enters as
  the 32-byte hash, with no leaf hashing and no tag.
- **Shape.** Entries are taken left to right onto a stack, each at height 0. While the top
  two stack entries have the same height, they are replaced by their inner node, one level
  higher (the lower stack entry is the left child). When the entries run out, the remaining
  stack entries are combined the same way from the top down, whatever their heights. One
  entry is its own root; zero entries give `H("")` (never used here, every tree has a
  header entry).
- **Trees.**
  - `transactionsHash` = tree(minerData, tx₁, …, txₙ), the tx objects in payload order.
  - `outputsHash` = tree(coinbase output, out₁, …, outₙ).
  - `payloadHash` = tree(`transactionsHash`, `outputsHash`) = `H(0x01 ‖ tx root ‖ out root)`.

The leaves are the tx objects (`{"hash","sigs","cmd"}` bytes), not the `cmd` strings, so a
tx whose served `cmd` does not hash to its request key (`cmd_reencoded`, below about height
2.4M) still verifies when the payload bytes are the committed ones. Such a block is called
**legacy**; a mismatch on a legacy block is reported apart from other mismatches.

Policy on a mismatch:

- **Backfill:** the bit stays false, `kdx_merkle_blocks_total{result}` counts it
  (`mismatch_legacy` or `mismatch`), a line `{chain, height, hash, which, legacy}` is
  appended to `<data_dir>/merkle-unverified.jsonl` and fsynced after the range commits, and
  the range goes on. While the range is built the lines wait in `etl/merkle-<start>.jsonl`;
  after a crash between the commit and the append the next backfill start appends them. A
  failed append is a warning (the bit is the durable result; `verify merkle` lists the
  blocks). `which` is the first root that differed: `tx_root`, `out_root` or
  `payload_root`.
- **Tail:** the payload is fetched once more. If it still does not verify, the blocks before
  it are committed and the chain halts with reason `merkle` (see `operations.md`, "Halted
  chains").

`kda-indexer verify merkle` recomputes the roots from stored records. The leaves are
rendered back from the records, so it checks the storage round trip as well as the
contents. See "Checking".

### Value codec

`value` fields are MessagePack with two extension types: ext 1 holds the exact text of a
JSON number (so `1.0` and big integers round-trip), ext 2 holds a varint AccountId for a
string that is an interned account name. Maps keep their original key order.

## `keys.ef`

```
[4]  "KDXK"   u8 version = 1   u32 slot_width   u64 slots
sucds EliasFano of slots + 1 values
```

Value `s` is the first TxNum of slot `s` relative to the range's `first_txnum`; the last
value is the range's tx count. An empty slot repeats the next slot's value, so its tx count
is 0. `TxNum → TxKey`: rank gives the slot, the TxNum minus the slot's first gives the
position. `TxKey → TxNum`: select on the slot plus the position.

## `rk.idx` and `bh.idx`

`rk.idx` maps request keys to the tx's TxNum offset inside the range; `bh.idx` maps block
hashes to the slot. Keys are reduced to their first 8 bytes (big-endian u64, the
"prefix"); bytes 8..12 are a 4-byte fingerprint. Every hit is confirmed against the full
32-byte key in the record.

```
[4]  "KDXH"   u8 version = 1   u8 kind   u64 n
```

- kind 0, **PtrHash**: `f64 alpha`, `f64 lambda`, `u64 seed`, `u64 pilots_len`, pilots
  bytes, `u64 remap_len`, remap `u32` each, zero padding to a multiple of 4, then `n` slots
  of `(u32 offset, u32 fingerprint)` indexed by the minimal perfect hash of the prefix
  ([PtrHash](https://github.com/RagnarGrootKoerkamp/ptrhash) with the `Linear` bucket
  function, FxHash, single part, remapped to `[0, n)`).
- kind 1, **sorted**: `n` × (`[8]` prefix big-endian, `[5]` offset big-endian) ascending by
  prefix, then offset; binary search; equal prefixes are allowed.

The sorted form is the fallback: it is written when two keys of the range share a prefix,
when PtrHash construction fails, or when forced for testing (`KDX_DEBUG_RK_FALLBACK=1`).
`range.toml` records which form each index uses.

PtrHash construction is deterministic: the global seed sequence is fixed upstream and the
pilot search uses a fixed per-part seed (a change in the vendored `ptr_hash`), so two builds
of the same keys give byte-identical files.

## `kf.fil`

Key filters of one range: a Binary Fuse 8 filter over the 8-byte key prefixes (the same
big-endian u64 prefix as `rk.idx` and `bh.idx`) of its block hashes and another of its request
keys. A lookup skips a range whose filter says no. The file is optional (present when
`range.toml` lists it) and is read into memory when the range is opened, after its size and
blake3 are checked against `range.toml` (see "Optional files" for what happens when they do
not match). Writer and lookup derive the key with the same function (`filter::key_of`, the
`phf::prefix` of the 32-byte hash).

```
[4]  "KDXF"   u8 version = 1   filter (block hashes)   filter (request keys)
filter: u64 seed   u32 segment_length   u32 segment_count_length   u64 n_keys
        u64 fp_len   [fp_len] fingerprints
```

- `n_keys` counts distinct prefixes (duplicates are removed before construction).
- An empty key set has `n_keys = 0`, `fp_len = 0` and contains nothing.
- Otherwise `segment_length` is a power of two up to 2^18, `segment_count_length` a non-zero
  multiple of it, `fp_len = segment_count_length + 2 * segment_length`, and
  `1 <= n_keys <= fp_len`. A reader rejects anything else, any truncation and any trailing
  bytes (fail-closed).
- A query hashes `key + seed` (wrapping) with the Murmur3 64-bit finaliser, takes
  `h0 = (hash * segment_count_length) >> 64`, `h1 = (h0 + segment_length) ^ ((hash >> 18) &
  (segment_length - 1))`, `h2 = (h0 + 2 * segment_length) ^ (hash & (segment_length - 1))`, and
  answers yes when `fp(hash) ^ f[h0] ^ f[h1] ^ f[h2] == 0`, where `fp(hash) = (hash ^ (hash >> 32))
  as u8`.
- Cost: about 1.13 bytes per key at one million keys (1.125 asymptotically, 9.0 bits), a
  false positive rate of about
  0.39 %, no false negatives. Construction checks every input key against the finished filter
  and fails rather than write a filter that misses one.
- The seed comes from a fixed sequence (splitmix64 from state 1, first peelable seed wins), so
  two builds of the same key set are byte-identical.

## Posting files (`.pst`)

One file per family per range. Families and their entity keys:

| family byte | file | entity |
|---|---|---|
| 0 | `xfer` | `AccountId << 32 | ModuleId`: txs where the account is `from` or `to` of a transfer (chainweb-data's rule, see below) emitted by that module |
| 1 | `acct` | AccountId: txs whose sender, signer `addr` or coinbase miner is the account, or one of whose events names it (see below) |
| 2 | `pk` | PubKeyId: txs signed by the key |
| 3 | `evt` | EventNameId, or `1 << 32 | ModuleId` for "any event of the module" |
| 4 | `code` | first 8 bytes of the CodeHash, big-endian (verify the full hash on read) |
| 5 | `pact` | first 8 bytes of the pactId, big-endian: the exec that starts the defpact and every `cont` step (verify the full pactId on read) |
| 6 | `sndr` | AccountId of the tx's `meta.sender`: txs the account sent (user txs with a parsed cmd and an indexable sender; a subset of `acct`). Optional file, present when `range.toml` lists it |
| 7 | `ptok` | order-preserving entity of a param token (see "`ptok` posting family"): txs with an event whose params text holds the token. Optional file, present when `range.toml` lists it |

A transfer is an event whose qualified name ends in `TRANSFER` with exactly three params:
`from` and `to` strings, and an amount that is a number, a string starting with a rational
(optional sign, digits, optional `.digits`, optional exponent; the rest is ignored), or an
object whose `decimal` or `int` member is one of those (chainweb-data's `mkTransferRows`).

An event names an account when the account is a side of an event named exactly `TRANSFER`
that is a transfer (above; a suffix name such as `WIZ_TRANSFER` does not count here), of a
poly-fungible `TRANSFER (id, from, to, amount)` or of a `TRANSFER_XCHAIN` /
`TRANSFER_XCHAIN_RECD (from, to, amount, chain)`, or when it is a syntactically valid Pact
principal (`k:`, `w:`, `r:`, `u:`, `m:`, `p:`, `c:`) anywhere in the event's params. All of
these, and the `xfer` sides of every transfer (including a suffix name's), are interned
before encoding, so the `acct` and `xfer` posting sets and the record bytes are a pure
function of the block and the ids: backfill, tail, replay and rebuild give the same sets. A non-principal ("vanity")
account name that appears only in the params of other events gets no posting.

```
[4]  "KDXP"   u8 version = 1   u8 family   u64 range_txs
lists area      one list per entity, in entity order
entities        n × u64, ascending
offsets         sucds EliasFano of n + 1 list start offsets (relative to the lists area)
trailer         u64 n, u64 lists_len, u64 offsets_len
```

A list holds TxNums relative to the range's `first_txnum`, ascending. Its first byte picks
the encoding by length:

| tag | when | layout |
|---|---|---|
| 0 | length ≤ 16 | varint length, varint first value, varint deltas |
| 1 | length ≤ max(range_txs / 32, 16) | varint length, sucds EliasFano (universe = range_txs) |
| 2 | denser | Roaring bitmap (standard portable serialization) |

Readers page newest first: ranges from newest to oldest, each list from its last value.

## Lookups

- **TxNum → record**: the manifest gives the range (binary search over `first_txnum`), then
  `txs.seg` record `TxNum − first_txnum`.
- **Request key → tx**: the hot tail first, then `rk.idx` of each range, newest first,
  skipping a range whose `kf.fil` request-key filter rules the key out.
- **Block (chain, height) → record**: the range by height, the slot, the `present` bit and
  its rank give the `blocks.seg` record; adjacent refs resolve through the same range.
- **Block hash → block**: the hot tail first, then `bh.idx` of each range, newest first,
  skipping a range whose block-hash filter rules the hash out.

## Search index (`search/`)

`search/` is derived data: `search rebuild` recreates it from `hot/` and `segments/`, and
neither of those refers to it. Its own layout version is the `format` field of
`search/manifest.json` (1); a build that reads another version asks for a rebuild. It never
changes the store format.

```
search/
  manifest.json   {format, tantivy, mode, fallback_min_len, built_through_height, docs, bytes, built_at}
  meta.json       tantivy's segment list (with .managed.json, tantivy's own files)
  <segment uuid>.{idx,term,store,fast,fieldnorm,...}   tantivy segment files (immutable)
```

One tantivy document per distinct `exec` code body (CodeHash = blake2b-128 of `exec.code`,
the `code` posting family's key). tantivy 0.27.0, doc store zstd, no field
norms.

| Field | Type | Meaning |
|---|---|---|
| `hash` | bytes: indexed (raw), stored, fast | the full 16-byte CodeHash |
| `code` | text, tokenizer `ngram3` (all 3-character n-grams, by Unicode scalar, no lowercasing), doc ids only; stored | the body |
| `first_h` | u64 fast | height of the body's first tx |
| `last_h` | u64 fast | the last height of the body's last range when the doc was written (tail docs: the tx's height) |
| `module` | u64 fast | 1 when the body contains `(module ` or `(interface ` |

Docs are never updated or deleted, so `last_h` is a lower bound of where the body's txs are:
an expansion from a hash to txs reads the `code` postings in `first_h..=last_h` and above
`built_through_height`. A body seen only in a reorged block stays (its expansion finds no
tx).

Modes: `full` indexes every body; `fallback` indexes bodies of at least
`fallback_min_len` bytes plus every module or interface deployment. Compat `/txs/search` serves its hits for a
pattern below the threshold marked truncated, and runs the bounded scan only when it has none. `manifest.json` records the mode the index was built with.

`built_through_height`: every exec tx at or below it on every chain has its body in the
index (bodies of later txs may be there too). A rebuild sets it to the lowest tail
checkpoint it saw (or the segment frontier − 1 when the freezer moved blocks during the
rebuild); the tail stage moves it to the lowest height it has read on every chain after each
commit. `built_at` (unix seconds) changes only with a rebuild; a process that sees it change
reopens `search/`.

**Rebuild.** Pass 0 (census) merges the entity directories of every range's `code.pst` and
the hot `TailPostings` family 4 into the sorted list of distinct 8-byte prefixes with the
first and last range of each (12 bytes per prefix in memory). Pass 1 decodes, per range, the
first tx of each prefix whose first range it is, in TxNum order; the hot store is read last,
every exec tx checked by full hash. Two bodies that share an 8-byte prefix and first appear
in the same range give one doc (expected about n²/2⁶⁵ times for n bodies). The new index is
written to `search.new/` and renamed over `search/` (the old one is moved aside and removed).
A crash between the renames leaves no `search/manifest.json`; `run` then rebuilds.

**Query.** A LIKE pattern's literal runs (`%`, `_` split runs; `\` escapes) of at least 3
characters give the 3-grams the prefilter ANDs (at most 64). Every string the pattern
matches contains every run, so the prefilter never drops a match. Each prefilter hit's
stored code is checked with the LIKE matcher. A pattern without such a run has no index path
(`no_index_path`).

**Snapshot.** `snapshot` reads `search/manifest.json`, then `meta.json`, links the files of
the segments `meta.json` lists, and writes both plus `.managed.json` (the linked names).

## Derived header fields

GraphQL `Block.powHash` and `difficulty` are derived from the stored `BlockRecord`,
following chainweb-node's rules (read from its source, written here in our words):

- The binary header is, in order, all integers little-endian: feature flags (u64), creation
  time (u64, microseconds), parent hash (32 bytes), the adjacent hashes (a u16 count, then a
  u32 chain id and a 32-byte hash per adjacent, ascending by chain id), target (32 bytes),
  payload hash (32), chain id (u32), weight (32), height (u64), chainweb version code (u32:
  5 for `mainnet01`, 7 for `testnet04`), epoch start (u64, microseconds), nonce (u64), block
  hash (32). With three adjacents it is 318 bytes; it equals the node's `/header` binary form.
- The proof-of-work hash is BLAKE2s-256 of those bytes without the trailing block hash. Read
  as a little-endian 256-bit number it is at most the target for every mined block (genesis
  blocks are not mined).
- `target` and `weight` are little-endian 256-bit numbers; difficulty is
  (2^256 − 1) / target, integer division.

## Additive tables

The hot store can gain tables without a format version change (the additive-table rule). Such a table changes no
stored byte of the base tables or the segments, and its rows are derived state that a rerun
rebuilds. `HotStore::open` (read-write) creates every table, so `run` adds them on its first
start. `open_ro` (`serve`, `inspect`, `hot stats`) opens the base tables strictly and the
additive ones only when present; a missing additive table reads as empty, so the routes over it
answer empty lists. Snapshots copy them like any table. They are not undone by tail undo: a
reorg marks the affected balance rows dirty instead.

| Table | Key | Value |
|---|---|---|
| `Balances` | AccountId u32, ModuleId u32, chain u8 | flags u8 (b0: absent at the node, b1: unverified: the last re-read failed, was parked, or was read on another branch than the stored header at `as_of`), balance text as the node printed it, guard hash [16], as_of u32 (the node tip the `/local` answer read: `metaData.blockHeight − 1`, since the node reports the pending block's height; for an absent row, the chain's tail height at the call), reconciled_at u32 (unix s) |
| `BalanceDirty` | same | marked_height u32 (highest block height that marked it; 0 from the seed) |
| `Guards` | guard hash [16] = blake2b-128 of the guard JSON as returned; a resolved keyset reference under blake2b-128 of `keysetref:{chain}:{name}` | guard (or keyset) JSON bytes |
| `KeyAccounts` | blake2b-128 of the public key [16], AccountId u32 | empty |
| `Tokens` | ModuleId u32 | first_height u32, holders u64, kind u8 (0 = fungible) |
| `NftBalances` | AccountId u32, ledger ModuleId u32, blake2b-128(token id) [16], chain u8 | source u8 (1 = ledger event, 2 = `/local`), ledger ModuleId u32, as_of u32, token-id length u16, token id, balance text |
| `NftDirty` | same | marked_height u32, seq u64 (write txn id), ledger ModuleId u32, token id |
| `NftDetails` (GraphQL) | 1, then the `NftBalances` key (a holding's guard) | status u8 (1 found, 2 absent, 3 failed), as_of u32, guard JSON |
| `NftDetails` (GraphQL) | 2, ledger ModuleId u32, blake2b-128(token id) [16], chain u8 (a token's info) | status u8 (1 found, 2 absent, 3 failed, 4 the ledger has no `get-token-info`; never final on `marmalade.ledger`, see below), as_of u32, precision i32, supply length u16, supply text, uri |
| `TokenSwaps` (`lastTokenPriceInKda`) | token name (utf-8, at most 256 bytes), chain u8 | the newest swap naming the token on that chain: `meta.creationTime` u64, TxKey u64, then four varint-length strings: element 0's token, its amount as JSON text, element 1's token, its amount as JSON text |
| `RowCounts` (GraphQL `totalCount`) | kind u8 (0 acct_xfer, 1 xfer, 2 evt_rows, 3 evt_txs, 4 token_xfer, 5 sndr, 6 pk), entity u64 (the kind's posting entity), chain u8 | user rows u64, coinbase rows u64; trusted only while `Meta row_counts_ready` (u64, the `next_txnum` it was built at) is set, every `Meta row_counts_at@<chain>` (the `Tail` checkpoint value the counts follow, written by apply, unwind and `reconcile-counts`) equals that chain's `Tail` checkpoint and `Meta row_counts_txnum` (u64, written by each freeze and `reconcile-counts`) equals `next_txnum` |
| `ChainCounters` (`networkInfo.countersOfEachChain`) | chain u8 | user txs u64, gas KDA whole part u128, gas KDA fraction u128 (units of 1e-36 KDA, below 10^36); Σ `gas × meta.gasPrice` of the chain's user txs, exact. Kept by tail apply and unwind, and by backfill in each range's MDBX commit; rebuilt by `reconcile-counts`. Trusted only while `Meta chain_counters_ready` (u64, the `next_txnum` it was set at; a new hot store sets it at 0) is set and every `Meta chain_counters_at@<chain>` (the `Tail` checkpoint value the counters follow, written by apply, unwind and `reconcile-counts`) equals that chain's `Tail` checkpoint, `Meta chain_counters_txnum` (u64, written by each backfill range with its totals, each freeze, `reconcile-counts` and a new store) equals `next_txnum`, and no row is damaged. A store whose first range starts above height 0 never sets it |
| `Holders` (GraphQL `balance(module:)` without `accountName`) | ModuleId u32, chain u8, first TxKey u64, AccountId u32 | empty; one row per `(account, module, chain)` stock's `Balances` would hold (the sides of an event named exactly `TRANSFER` with three params, the marmalade ledgers' `MINT` account and `TRANSFER` receiver, both `RECONCILE` accounts in the marmalade namespaces, coinbase miners included; accounts 1..=1024 bytes), keyed by the first event naming it. Kept by tail apply (`TxIndex::holders`), the undo of a tx (removes the rows it is the first of, `HolderByTx`) and backfill (each range's first events, in its MDBX commit; the smallest TxKey wins, so a range built twice is harmless). Trusted only while `Meta holders_ready` is set, every `Meta holders_at@<chain>` equals that chain's `Tail` checkpoint and `Meta holders_txnum` (u64, written by each backfill range, each freeze, `reconcile-holders` and a new store) equals `next_txnum`; a new store sets the marker, `rebuild-range` and `run --start-height` clear it |
| `HolderFirst` | AccountId u32, ModuleId u32, chain u8 (the `Balances` key) | first TxKey u64 (the reverse of `Holders`, for exact removal) |
| `HolderByTx` | first TxKey u64, ModuleId u32, AccountId u32 | empty; the rows a tx is the first of, so the undo of that tx removes exactly them (rows whose first is frozen stay; they are never undone) |

`Meta` keys of the balance seed: `balances_seeded` (u32: the highest tail height when the seed
finished), `balances_seed_cursor` (13 bytes while a seed runs: range start u32, range end u32,
family u8, entity index u32) and `balances_reconcile_stats` (JSON heartbeat of the reconciler).

NFT rows (`nft.rs`): only events of trusted ledger modules (`[nft] ledgers`, default `marmalade.ledger` and `marmalade-v2.ledger`; a module merely named `ledger` is not trusted) count, and the ledger is part of the key. A tail block's ledger events update `NftBalances` in the block's own txn.
A v2-shaped `RECONCILE [token-id, amount, sender, receiver]` (both `marmalade-v2.ledger` and
`marmalade.ledger` emit it) upserts both parties' `current` balance; other ledger events of a
module that emitted no `RECONCILE` in the tx mark the accounts they name `NftDirty`. An event
at height `h` replaces a row unless the row is newer, so replays and the history fill never
move a row back. Tail undo marks the rows the undone txs touched `NftDirty`; the reconciler
reads them with `get-balance`. `Meta nft_filled` (u32: the highest tail height when the history
fill finished) marks the one-time fill that walks the `evt` postings of every ledger event name.

Token swap rows (`prices.rs`, [graphql.md](graphql.md#token-price)): a tail block's swaps
replace a `TokenSwaps` row only when newer by (`meta.creationTime`, TxKey), and every row it
replaces is logged with its old value in `Meta price_undo/{chain:02}/{height:010}` (key, flag,
old value; beside the undo record, like the token receivers pass's marks, so older binaries still read `Undo`). An
unwind restores the log newest first, and the freezer drops it with the block. `Meta
price_filled` (u32: the highest tail height when the history fill finished) and
`price_fill_txnum` (u64: the last segment TxNum the fill finished, its resume point) belong to
the one-time fill.

`NftDetails` (`nft.rs`) caches the GraphQL `NonFungibleTokenBalance.guard` and `.info`. `as_of`
is the node tip of the answer, or, without an answer, the chain's tail (at least the balance
row's `as_of`). A row is due again once its balance row's `as_of` passes it. Every balance
row gets a guard row, zero balances included (GraphQL lists one once its guard and info
answer cleanly). Status 4 (undefined) is final except on `marmalade.ledger`, whose info is
read with `get-policy-info`: a status-4 row there, written by an older binary, is read again
and replaced. Guard JSON and uri are capped at 4,096 bytes. Like the other additive
tables it is created by `open` and read as empty by a read-only open of an older store.

`KeyAccounts` is keyed by a hash of the key text, not by a `PubKey` dictionary id: the
dictionary stays a pure function of the blocks (`hot stats --digest` replay checks), and keys
that never signed a transaction are covered.

## Checking

`kda-indexer segments check` verifies the manifest (contiguous heights and TxNums), the
size and blake3 of every file listed in each `range.toml` (optional files included), and
reports orphan files (an optional file the range does not list is one).
`--deep` also decodes every record, checks every tx's TxKey against `keys.ef`, resolves
every request key and block hash through the indexes, decodes every adjacent ref and every
posting list, and walks each Roaring list the way reads do (lazily, by container) from three
bounds, requiring the same values as its full decode. With `sndr.pst` and `kf.fil` present it also decodes
every `sndr` list, requires every `sndr` posting to have an `acct` posting of the same entity
(`sndr_not_in_acct`), runs every stored request key and block hash through its range's
filter (`filter_misses`: a false negative there would be a 404), and reports a listed
optional file that the reader did not load.

`kda-indexer verify merkle [--from H] [--to H] [--chains …] [--sample N | --all] [--json]`
re-renders each block's leaves from its stored records (hot store first, then segments),
recomputes the payload roots and sorts blocks into `ok` (verified, bit set),
`ok_unflagged` (verified, bit clear), `bad_flagged` (mismatch with the bit set: corruption),
`bad_legacy` and `bad_other` (mismatch, bit clear). A record that does not render counts
under `errors`. It exits 1 on anything but `ok`: every era must verify, legacy included, and
`ok_unflagged` points to a bit-setting or render bug (a v2 store sets the bit on every block
that verifies). It opens the store read-only and takes a fresh read txn per 1,000 heights
(or 1,000 samples), then reloads the segments if the manifest changed, so blocks frozen
during the walk are still checked. The default is a sample of 1,000 random blocks.
