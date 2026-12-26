# Operating kda-indexer

## Commands that write

`run`, `backfill`, `rebuild-range`, `unwind`, `segments add-index`, `reconcile-counts` and `reconcile-holders` (and the hidden `tail` and `hot drop-family`) write to the data directory. Each one
takes an exclusive lock on `<data_dir>/LOCK` and exits at once with an error if another
kda-indexer process holds it. Stop the service (`systemctl stop kda-indexer-<network>`) before running
`backfill`, `unwind` or `segments add-index` by hand. Read-only commands (`inspect`,
`segments list|check|digest`, `hot stats`) do
not take the lock and can run next to the service.

## Halted chains

The tail follows reorgs up to `ingest.finality_depth` blocks deep. When a chain's fork is
deeper than that, lies below the frozen frontier, or is at a height whose stored hash is not
known, the tail **halts that chain**: it logs an ERROR with the fork height and depth, stops
following the chain and sets the hot counter `halted.<chain>`. The other chains keep
running, but the freezer stops for all chains (it freezes only heights that every chain has
passed), so the hot store grows until the halt is cleared. On restart a halted chain stays
skipped, with an ERROR line.

To recover:

1. Stop the indexer.
2. Find the chain and the fork height in the ERROR line (`hot stats` prints every counter with its value, one `counter <name> <n>` line each).
3. If the stored branch must go, unwind it and clear the halt in one step:

   ```sh
   kda-indexer -c /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml unwind --chain 3 --to 7390500 --clear-halt
   ```

   `--to` must be at or above `frozen_frontier − 1`; frozen heights are never unwound. To
   only clear the halt (for example after the node has settled on the stored branch), leave
   out `--to`:

   ```sh
   kda-indexer -c /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml unwind --chain 3 --clear-halt
   ```

   `--clear-halt` deletes `halted.<chain>` and its reason counter. It refuses when the chain's hot state is
   inconsistent: the `Tail` checkpoint has no stored header or a different hash, the tip has
   no undo record, or headers are stored above the checkpoint.
4. Start the indexer. The tail resumes the chain from its stored tip (or from the `Headers`
   checkpoint at `frozen_frontier − 1` when every hot block was unwound) and follows the
   node's current branch.

## Running under systemd

The package installs `kda-indexer-mainnet01.service`, one unit per network (Blockbook
layout): binary and config under `/opt/coins/kda-indexer/<network>/` (`bin/`, `config/`),
data under `/opt/coins/data/kadena/kda-indexer/<network>/` (see [install.md](install.md)).

```sh
systemctl start|stop|restart kda-indexer-mainnet01
systemctl status kda-indexer-mainnet01         # STATUS: "backfill r/n" or "tail lag N"
journalctl -u kda-indexer-mainnet01 -f
```

- **Readiness.** The unit is `Type=notify`. The service sends `READY=1` as soon as the store is
  open and the API is bound, before backfill, so a long first sync never trips the start
  timeout. Use `/readyz` (admin port) to know when it has caught up: 503 while backfilling,
  while any chain is halted, or while any chain lags more than `api.ready_max_lag` blocks.
  Lag is judged against the last node tips for up to 10 minutes after the node stops
  answering, so a node restart does not take the indexer out of the pool.
  On a new store the chain counters (`transactionCount`, `totalGasUsedInKda`) and the holders
  list are marked ready from the start and are served partial, with no flag, while the
  backfill from block 0 runs; only `/readyz` tells. So for a from-scratch reindex either let
  the public load balancer check `/readyz`, or keep the GraphQL port private until backfill
  ends.
- **Watchdog.** `WatchdogSec=120`. A dedicated thread pings systemd only while ingest and the
  API runtime are making progress: backfill and the range writer beat per block and per
  postings file, the tail writer on every commit and every 5 s when idle, the freezer per
  block pushed, the API every 5 s. The tail and the freezer count separately, so a busy tail
  cannot hide a stuck freezer. If a component is silent for more than half the watchdog
  period, the thread logs one ERROR naming it and stops pinging; systemd then kills and
  restarts the unit (`Restart=on-failure`). `kda-indexer serve` has no ingest and watches only
  the API.
- **Stop.** SIGTERM finishes the current commit, then exits 0. `TimeoutStopSec=120` leaves room
  for a freezer step that is writing. A step that needs longer is killed by systemd; the
  next start removes its unfinished files and redoes it (the freezer is crash-safe).
- **Priority and memory.** The seccomp filter blocks changing priority from inside the
  process, so use drop-ins: `examples/backfill.conf` (idle IO, nice 10) while backfilling,
  `examples/memory.conf` for per-host limits.
- **Enabled at boot, not started.** A fresh install enables the unit but does not start it;
  start it once the config checks out. An upgrade restarts it only if it was running.

## Moving an existing data dir into a network dir

The unit writes to `/opt/coins/data/kadena/kda-indexer/<network>`. A store built by hand, for example by
`kda-indexer run` at the top of a volume mounted at `/opt/coins/data/kadena/kda-indexer`, has `hot/`,
`segments/` and so on directly in that directory. To make it match the unit, move it one level
down. This is a rename on the same filesystem, so it takes seconds; it still needs the service
stopped and the lock released.

1. Stop whatever writes the store (`systemctl stop kda-indexer-<network>` or the process
   started by hand) and wait for it to exit. Nothing may hold `<data_dir>/LOCK`.
2. Create the target and move every top-level entry of the store into it:

   ```sh
   cd /opt/coins/data/kadena/kda-indexer
   sudo mkdir -p mainnet01
   sudo sh -c 'for f in .[!.]* *; do [ "$f" = mainnet01 ] || [ ! -e "$f" ] || mv "$f" mainnet01/; done'
   ```

   Anything else that lives on the volume (for example `lost+found`) moves too; leave it out
   by editing the loop if that matters to you.
3. Give the service ownership of the store:

   ```sh
   sudo chown -R kda-indexer:kda-indexer /opt/coins/data/kadena/kda-indexer/mainnet01
   ```

4. Check `data_dir = "/opt/coins/data/kadena/kda-indexer/mainnet01"` in `/opt/coins/kda-indexer/mainnet01/config/mainnet01.toml`,
   then `systemctl start kda-indexer-mainnet01`. The log shows the resume point (manifest
   frontier and the tail's stored tips).
5. Read the `run: plan` line in `journalctl`: it must show the old `frontier` and
   `backfill=false` (a store that was found empty would show `frontier=0` and `backfill=true`;
   stop at once if you see that and check the path).

**Alternative, no move.** Keep the store where it is: set `data_dir = "/opt/coins/data/kadena/kda-indexer"`
and install the drop-in `examples/datadir-volume-root.conf`. It replaces the unit's
`ReadWritePaths` so the sandbox opens that directory. Ownership still has to be
`kda-indexer`.

## Format upgrade

A release that changes the store format (see the version and "Changes from version 1" at
the top of [format.md](format.md)) cannot read the old store. It refuses to start with:

```
store format v1, this build reads v2: rebuild it (docs/operations.md#format-upgrade)
```

There is no in-place migration: the new store is a full backfill (7 h 37 min to 8 h 44 min on
mainnet01 on an 8 vCPU, 24 GiB VM that shares its CPU and storage with a node and a stock indexer;
see [Backfill speed](#backfill-speed-november-2026)). Do the "Before any big write" check first.

1. Stop the unit: `systemctl stop kda-indexer-mainnet01`. Record what you want to keep
   from the old store (`hot stats`, `segments list --json`, sizes).
2. Keep or delete the old data dir. In a fleet where other hosts serve traffic, keeping it
   (renamed, for example `mainnet01.v1`) allows a rollback to the old package; on a single
   host whose store nothing consumes yet, delete it so the volume does not hold both:

   ```sh
   sudo rm -rf /opt/coins/data/kadena/kda-indexer/mainnet01
   sudo install -d -o kda-indexer -g kda-indexer /opt/coins/data/kadena/kda-indexer/mainnet01
   ```

3. On thin-provisioned or Ceph-backed volumes, return the freed blocks:
   `sudo fstrim -v /opt/coins/data/kadena/kda-indexer`.
4. Install the new package (`dpkg -i`), which keeps the conffile.
5. Start the unit: `systemctl start kda-indexer-mainnet01`. On the empty data dir it runs a
   full backfill, then tails; `systemctl status` shows `backfill r/n` while it runs.

## Adding the sender index and key filters to an existing store

A store written before the sender index existed has no `sndr.pst` (the sender index) and no `kf.fil` (the
in-memory key filters) in its ranges and steps, and its hot tail has no `sndr` rows. It runs
as before: `transactions(accountName)` keeps today's scan with its 1 s cap and every lookup
probes every range. `segments add-index` adds the missing pieces once, with the service
stopped:

```sh
systemctl stop kda-indexer-mainnet01
kda-indexer -c /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml segments add-index --jobs 4 > add-index.json
systemctl start kda-indexer-mainnet01
```

- It takes the data-dir lock and `segments.swap.lock` (a snapshot placing files makes it
  wait, with a log line). It first finishes or drops any interrupted swap, as every writer
  start does.
- Picked: every manifest entry whose `sndr.pst` is not listed in its `range.toml` or listed
  but missing, and every entry whose `kf.fil` is not listed, missing or not trusted (a
  rollback's old binary deletes both files at startup while `range.toml` keeps listing them).
  Only the missing files are built.
- Per entry: it walks `txs.seg` and `blocks.seg` once in order, writes the missing files and a
  new `range.toml` into `segments/rebuild.<start>/`, checks every sender list against the
  `acct` list of the same account and every key against the new filter, then swaps them in
  with the `rebuild-range` swap (journal, renames, `range.toml` last). Only renames: hard
  links to the old files (a replica, a snapshot) keep the old inodes. The bytes equal what
  the writer would have written for the range.
- `--jobs N` (default 4) entries run in parallel, each independent. Memory per job is about
  8 B per sender posting plus 8 B per request key and block hash of the entry, plus the
  filter under construction (the largest mainnet entry, 14.3 M txs, stays under 0.6 GB).
- Then the hot pass (one write txn): a `sndr` row and its undo op for every hot tx that
  lacks one, and `Meta sndr_hot = 1`. It runs even when the key is already set (it adds
  nothing to a complete tail and takes seconds), so it also repairs a tail an older binary
  extended (see the rollback section below).
- The dictionary is only read. A sender that is an indexable account but has no id fails
  that entry (nothing swapped, exit 1); the other entries still complete.
- `--only sndr` / `--only filter` builds one of the two (`--only filter` skips the hot pass).
  `--dry-run` builds and checks every entry in `<data_dir>/etl/add-index-dry.<start>/`,
  removes it and reports sizes; it swaps nothing, writes nothing to the hot store and takes
  no swap lock (it still takes the data-dir lock).

**Time.** One INFO line per entry gives its txs, seconds and an ETA (the first finished
entry's seconds per tx × the txs left ÷ jobs). Expect roughly 12.5 µs per tx of CPU, so
`txs ÷ jobs × 12.5 µs`: for mainnet's 370 M txs about 20 min at `--jobs 4`. Reading is
sequential and not the limit. If the first entry's rate points much higher, stop it.

**Param tokens (`--only ptok`).** `segments add-index --only ptok` adds `ptok.pst` to every
entry without one (it renders every tx output, so it is slower than the sender pass) and then
backfills the hot `ptok` postings (`Meta ptok_hot = 1`). The default run never builds it.
Same lock, swap and resume rules as below; run it at low priority (`nice -n 19 ionice -c 3`,
`--jobs 1` or 2). `segments add-index --status` prints, read-only and beside the running
service, which entries have `sndr.pst`, `kf.fil` and `ptok.pst`, the hot readiness keys and
`ptok_ready` (the compat `param` seek is on only when it is true). The pass is also the
store's opt-in: until it has run, the tail writes no `ptok` (family 7) hot rows, so the store
stays readable by a binary without the family. Each step and merge now renders every tx
output (for the tokens), a little more freezer CPU. Memory: the pass holds an entry's `ptok`
postings in memory, 16 B each (a few per tx, at most 64): about 800 MB for a merged range of
10 M txs, per job. Before a rollback, see "Rolling back to a build without the param-token
index" below.

**Resumable.** Stopping it (Ctrl-C, kill, a crash) at any point is safe: an entry is either
untouched, or its committed swap is finished by the next writer start (`run`,
`rebuild-range`, `add-index` itself). Run the same command again; it skips the complete
entries and does nothing on a finished store. The JSON report lists per entry `txs`,
`senders`, `sndr_bytes`, `filter_bytes`, `seconds`, the hot pass and the totals; the exit
code is 1 if an entry or the hot pass failed.

Check afterwards with `segments check --deep`. It verifies `sndr ⊆ acct`, that the sender
index is complete (every tx with an indexed sender has its `sndr` posting and, with the hot
dictionary, each `sndr` list is exactly the txs its account sent), and every key against its
filter. The sender index is used for queries only once every range has its `sndr` lists and
the hot pass has set `Meta sndr_hot` (`hot stats` shows it; the `kdx_sender_index_ready`
gauge is 1 from the start).

**A damaged `sndr.pst`.** A listed `sndr.pst` whose header does not decode fails the whole
store open (`run` and `serve` exit, naming the range): the sender lists must not
silently lose a range. Recovery, with the service stopped: delete that `sndr.pst` and run
`segments add-index` again (a listed-but-missing file is rebuilt). A damaged or missing
`kf.fil` only turns that range's filter off (WARN, `kdx_key_filter_untrusted`); the
same rerun rebuilds it. If the writer cannot build a filter at all, it writes the step or
range without `kf.fil` (WARN) rather than stall the freeze or merge.

## Stored totalCount counts

GraphQL `totalCount` of the plain account, token, public-key and event-name lists is read
from a hot table of row counts per (list kind, key, chain) instead of a walk
([graphql.md](graphql.md#transactions-events-and-transfers), `totalCount`). The tail keeps
the table at every block and every reorg (an unwound block's counts are recomputed from its
record and subtracted; the undo format is unchanged), and the freezer leaves it alone. It is
used only while `Meta row_counts_ready` is set; until then, every count walks as before.

A new store keeps the table from block 0, as it keeps the chain counters and the holders: the
marker is set when the store is created, each backfill range adds its counts in its MDBX
commit with the `row_counts_txnum` stamp, and the tail adds each block. A reindex from scratch
needs no `reconcile-counts`. A backfill killed between a range's MDBX commit and its manifest
commit subtracts the range's stored counts and chain totals on resume (`Meta
row_counts_range`, `chain_counters_range`), so both markers stay set. Both blobs are
deleted once the range is in the manifest. The row-count blob takes 26 bytes per distinct
(kind, entity, chain) key of the range and is capped at 2,000,000 keys (52 MB): a range
above the cap stores none and logs `row counts: range blob over the cap not stored`, and a
resume of that range clears the row-count marker as a store without the blob would (run
`reconcile-counts`; the chain counters are not affected).

Build it once on a store that predates this, and again after any command that clears the
marker (`rebuild-range`, `segments add-index`, `hot drop-family`; each logs
`row counts: readiness marker cleared`):

```sh
systemctl stop kda-indexer-<network>
kda-indexer -c <config> reconcile-counts      # [--threads N] [--data-dir D]
systemctl start kda-indexer-<network>
```

**Which offline commands clear the markers.** Opening the store clears nothing; only these
writes do (each logs `readiness marker cleared`, or `the counts do not follow the hot store`
(row counts) or `the counters do not follow the hot store` (chain counters) for a stale
stamp). With the marker cleared, GraphQL `totalCount` walks the lists and
`countersOfEachChain` answers `NOT_AVAILABLE` until `reconcile-counts` (about 35 minutes on
mainnet) has run, so run it before starting the service again. Rows marked "and holders"
also clear the module-holders marker: run `reconcile-holders` as well.

| Command | Row-count marker | Chain-counter marker |
| --- | --- | --- |
| `segments add-index` (not `--dry-run`) | cleared | kept |
| `hot drop-family` | cleared | kept |
| `rebuild-range` (not `--dry-run`) | cleared | cleared (and holders) |
| `backfill` | cleared only when the hot store does not match the manifest at a resume (unless the range's stored counts can be subtracted), and for a tx whose output does not render | same, except for the render case |
| `backfill --from H` with H above 0, into a new data dir | as the row above | cleared (and holders) |
| `run --start-height` (a partial store) | kept | cleared (and holders) |
| `unwind`, `run`, `tail` | cleared if the stored counts do not follow the hot tips or `next_txnum`, or if an undone tx has no hot record (`undone tx has no hot record`) | same rule |
| `reconcile-counts` | cleared first, set last | cleared first, set last, except on a partial store (below) |

- `reconcile-counts --check` returns before it clears anything. A `reconcile-counts` run that
  is interrupted leaves both markers cleared: run it again.
- On a partial store (`run --start-height`, or `backfill --from H` with H above 0)
  `reconcile-counts` restores only the row counts. It never sets the chain-counter marker
  again, so `countersOfEachChain` stays `NOT_AVAILABLE` by design: a store without history
  below H has no all-time counters.
- `reconcile-balances` and `reconcile-holders` do not touch the row-count or chain-counter
  markers. After any command marked "cleared" above, check with `reconcile-counts --check` or
  the service's startup log, and run `reconcile-counts`.

- It clears the marker first, reads every frozen record on `--threads` workers (default
  `[balances] history_walk_threads`, else the cores less 2), then the hot records, rebuilds
  the whole table and sets the marker last. It takes the data-dir lock, so the service must
  be stopped. It is idempotent: run it again at any time. A run stopped or killed at any
  point leaves the marker cleared, and the service walks until the next full run.
- It prints a JSON report (`frozen_txs`, `hot_txs`, `keys`, `rate` in records a second,
  `ready`). A record whose output does not render leaves the marker unset and exits with an
  error (the walk cannot list that tx either).
- `reconcile-counts --check` counts the same way without the lock or any write and reports
  `differing`, the rows of the stored table that differ from a fresh count (0 on a healthy
  store). It can run beside the service. It holds no hot read transaction over the frozen
  walk; one later snapshot reads the heights frozen meanwhile, the hot records and the stored
  table, so both sides of the compare come from the same state. It compares one kind at a
  time against the table read in chunks, so it needs no more memory than a full run. Mind
  the memory below next to the service's own.
- `--check` keeps that one hot read transaction open beside the service for the whole
  second phase, the streamed compare included (minutes on mainnet). While it is open MDBX
  cannot reuse the pages the tail and the freezer free, so the hot `mdbx.dat` can grow by
  what they write meanwhile. Run it when the store has room, and not in a loop.
- Time: measured at about 80,000 records a second per thread and 256,000 on 6 threads
  (mainnet-like synthetic records, release build, warm cache). Mainnet holds about 371
  million records, so plan on 25 minutes at that rate, up to about 50 minutes on slower
  cores or a cold disk.
- Memory: one map per kind of every (key, chain), 44-55 bytes a key measured (2-3 million
  synthetic keys, release build), up to about 75 depending on how full the hash tables
  are. Writing (or comparing) turns one kind at a time into a sorted list. That kind's map
  and its list are alive together until the list is built (per kind, not chunked), so the
  peak is the maps plus the largest kind's list: 54-64 bytes a key measured, up to about 90.
  At 30-60 million keys plan on 2-5.5 GB.
- Hot store: the table holds one row per (kind, key, chain), about 40-60 bytes each in the
  B-tree, so the hot store grows from about 0.85 GB to about 3-4 GB on mainnet (a projection; measured 2.1 GB on 2026-11-30). The default
  `storage.mdbx_max_gb = 64` covers it; check that a config that lowers it leaves room.
- The counts are tied to the tail: every block the tail applies or unwinds records the
  chain's new tip in `Meta row_counts_at@<chain>`, and the run writes it for every chain. A
  build without stored counts moves the tips without it. The counts are then not used (lists walk),
  and `run` clears the marker at startup with a warning that names the chain and heights.
  Run `reconcile-counts` again after such a rollback.
- They are also tied to the TxNum frontier: each freeze writes the store's new `next_txnum`
  in `Meta row_counts_txnum` in its own commit, and the run writes it too. A build without
  that stamp moves `next_txnum` without it when it freezes or backfills a range; the counts
  are then not used either (same startup warning, naming the TxNum). A store whose marker
  was set by a build before this stamp has none, so its lists walk until one more
  `reconcile-counts`.

### Per-chain counters (`countersOfEachChain`)

`networkInfo.countersOfEachChain.transactionCount` and `totalGasUsedInKda` are read from
the hot `ChainCounters` table (one row per chain: user txs, exact gas in KDA). Unlike the
row counts, every writer keeps it from block 0: a new store starts it ready, the tail adds
and unwinds it per block, and backfill adds each range's totals in the range's commit. So a
reindex from scratch serves them with no extra step. Its marker (`Meta
chain_counters_ready`) is cleared by `rebuild-range`, by a backfill resume that resets the
hot frontier (a range committed to MDBX but not to the manifest), by a partial store (`run
--start-height`, or `backfill --from H` with H above 0 into a new data dir: no all-time
counts, and `reconcile-counts` leaves the marker unset there), by a sum out of range and by a
damaged row; the fields then answer `NOT_AVAILABLE` (logged as `chain counters: readiness
marker cleared`).

Two stamps catch writes by a build without this table; the counters are then not served,
and `run` (at startup), every tail apply or unwind, every backfill range and every freeze
clear the marker with a warning:

- `Meta chain_counters_at@<chain>`: the `Tail` tip the counters follow, written with each
  apply and unwind. It catches blocks such a build applied or unwound (a build with the stored counts
  but without this table included).
- `Meta chain_counters_txnum`: the `next_txnum` the counters follow, written in each backfill
  range's commit with its totals and in each freeze's commit. It catches ranges such a build
  backfilled (and, needlessly, ranges it froze).

A build without this table that only reads the store is not caught and needs nothing.

`reconcile-counts` rebuilds this table in the same pass (it adds a JSON parse of each user
tx's `cmd` for `meta.gasPrice`) and sets its marker, so an existing store needs one run
after the upgrade. Its report adds `chain_txs` (user txs counted), `unpriced` (user txs
whose `gasPrice` did not parse; they count, with 0 gas), `chain_counters_ready` and, with
`--check`, `chain_counters_differing` (0 on a healthy store). Unrendered records do not hold
this marker back.

`unpriced` should be 0: such a tx has a price at stock, so each one makes our gas sum short.
Backfill and the tail count them in `kdx_chain_counters_unpriced_total{mode}`. After a
reindex, check that metric's sum over the run, or the `unpriced` of `reconcile-counts --check`,
before claiming gas parity, and explain any non-zero count (the records are those whose
`cmd` could not be parsed or was re-encoded).

### Module holders (`reconcile-holders`)

`balance(module:)` without `accountName` reads the holders table (`Holders`, format.md). A new
store keeps it from block 0 (backfill and the tail), so a reindex from scratch needs nothing.
A store built before the table answers `NOT_AVAILABLE` for these lists until one run of:

```sh
systemctl stop kda-indexer-<network>
kda-indexer -c <config> reconcile-holders     # [--threads N] [--data-dir D]
systemctl start kda-indexer-<network>
```

- Same walk and rules as `reconcile-counts`: marker cleared first, every frozen record on
  `--threads` workers, then the hot records, the table replaced and the marker and per-chain
  stamps set last; idempotent; data-dir lock, so the service is stopped. Memory: one map
  entry per holder row (about 1.2M on mainnet, roughly 100 MB).
- `reconcile-holders --check` compares the walk with the stored table without the lock or
  any write and reports `differing` (0 on a healthy store: backfill and tail equal the walk).
- `rebuild-range`, `run --start-height` and a rollback to a build without the table clear
  the marker: the startup guard sees the per-chain stamps lag the tips (blocks that build
  applied or unwound), or `Meta holders_txnum` differ from `next_txnum` (ranges that build
  backfilled or froze, which move no tip). Each backfill range, each freeze and
  `reconcile-holders` write `holders_txnum` in the txn that moves `next_txnum`.
- A new store serves the list while backfill from block 0 is still running: it is partial
  until backfill finishes, and a row moves down as backfill finds an earlier first transfer
  for it. Same as the per-chain counters.
- Holder names: a side up to 1,024 bytes is interned as an account (stock keeps any non-empty
  string). Each one costs event gas and is already in the stored record; the dictionary holds
  it twice in RAM. There is no separate cap below 1 KB (a dictionary-size metric and alert
  is a possible follow-up).
- `HolderByTx` rows of frozen history are kept (one per holder row). Only hot txs can be
  undone, so they are not needed after a freeze; they are kept because a backfill resume
  uses them to drop the rows of a range that reached MDBX but not the manifest. Pruning them
  in the freezer is a possible later saving (about the size of `Holders` again).
- Since the whole-branch security pass, the holder sides follow stock's amount check too
  (a number, `{decimal: "<s>"}`, `{integer: "<s>"}`) and any truthy marmalade token id; a
  store built earlier needs one `reconcile-holders` (or the reindex) to match.
- The token chain list (`TokenChains`, read by `tokens`) is kept in the same txn as every
  `Holders` write, and a store an older build wrote gets it from one `run` (a seek per
  module and chain, seconds; `Meta token_chains_ready` is set when done). **Downgrade:** a
  build older than the list updates `Holders` without it, so after running such a build on
  a store this build already marked, the list goes stale while the marker stays set. Before
  starting this build again, either delete `Meta token_chains_ready` (the next `run` rebuilds
  the list from `Holders`), or run `reconcile-holders`, which rebuilds both tables together.
- A store whose table was built by an older build (suffix `*TRANSFER` names, no
  marmalade rows, accounts at most 256 bytes) needs one `reconcile-holders` to match the new
  rule; on such a store, names longer than 256 bytes that were never interned stay out until
  a reindex.

## Rolling back to a build without the param-token index

A store that never ran `segments add-index --only ptok` has no `ptok` (family 7) hot rows and
no `Meta ptok_hot`: it rolls back with no extra step (an older binary ignores `ptok.pst`; an
older merge drops it, and the seek then stays off until the pass runs again).

A store that ran the pass (opted in) holds family-7 rows, which an older freezer rejects
(`posting family`). Offline, with the new binary, before installing the older package:

```sh
systemctl stop kda-indexer-mainnet01
kda-indexer -c /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml hot drop-family ptok
```

It removes the family-7 rows, their undo ops and `Meta ptok_hot` (the opt-in). If the older
package also lacks the sender index, run `hot drop-family sndr` too (next section). Going
forward again: install the new package and run `segments add-index --only ptok`.

**Rolled back without the drop, then forward again.** An older binary does not write family-7
rows for the blocks it applies, while `Meta ptok_hot` still says 1, so the new binary would
trust a hot tail with gaps. After such a rollback, run `segments add-index --only ptok` again
before starting the new unit: the hot pass re-adds the rows and re-sets the marker. (If the
older freezer met a family-7 row it stopped with `posting family`; `hot drop-family ptok`
with the new binary gets it freezing again.)

## Rolling back to a build without the sender index

A build with the sender index writes the `sndr` posting family (family 6, the txs an account sent;
see [format.md](format.md)) into the hot store, and every range gets `sndr.pst` and `kf.fil`.
`hot drop-family sndr` is **required** before installing an older package. Offline, with the
new binary:

```sh
systemctl stop kda-indexer-mainnet01
kda-indexer -c /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml hot drop-family sndr
```

It takes the data-dir lock and runs one write txn: it deletes every `TailPostings` row of
family 6, strips the matching `UndoOp::Posting` ops from the `Undo` rows (so an unwind by the
old binary finds nothing it does not know) and deletes `Meta sndr_hot`. It prints the counts.
Only the optional families `sndr` and `ptok` can be dropped; the required ones are refused. A data dir without a hot
store is refused (exit 1); nothing is created. Then install the old package and start the
unit.

The older binary reads the segments as before. At its first start it deletes `sndr.pst` and
`kf.fil` (its cleanup does not know them) while `range.toml` keeps listing them, so its
`segments check` reports them missing. That is expected.

**If `drop-family` was skipped.** The old binary's freezer stops with `posting family` at the
first family-6 row: nothing is frozen and the hot tail keeps growing. The tail rows it writes
have no `sndr` postings while `Meta sndr_hot` still says 1, so the sender index has a gap. Run
`hot drop-family sndr` with the new binary to get the old one freezing again, or upgrade
again.

**Going forward again** (either way): install the new package and run `segments add-index`
before starting the unit. It rebuilds the deleted `sndr.pst` and `kf.fil`, and its hot pass
(which always runs) adds the `sndr` rows any tail block lacks. The new freezer never copies
`sndr` postings from hot rows: it derives them from the records, so a step frozen over a
gappy tail is still complete. `segments check --deep` then proves the index complete.

## Read-only `serve`

`kda-indexer serve` runs the APIs over a data dir that another process writes (a read replica,
or a look at a live store). It opens MDBX read-only, takes no lock and does no ingest.

```sh
kda-indexer --config /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml serve [--data-dir DIR]
```

- Give it its own listeners (`api.*` in a separate config) so it does not clash with the
  writer's ports.
- It polls the node's `/cut` every 10 s for the node tips; `/readyz` is 503 while those are
  unknown or older than 60 s.
- It reports `READY=1` and the watchdog works as for `run`, if you wrap it in a unit.
- A reader never holds an MDBX read transaction longer than one request, so it does not stop
  the writer from reusing pages.

### Merkle halts

The tail also halts a chain when a block's payload does not verify against its Merkle roots
after one refetch (`format.md`, "Payload Merkle verification"). The ERROR
line has `reason=merkle` and the computed and claimed roots. The counters are
`halted.<chain>` and `halted.<chain>.merkle` (the other reasons are `reorg` and `poison`).
The blocks before the bad one are committed; the bad one is not.

A mismatch on a modern block means the node served bytes that do not match what it
committed to, or that the indexer's decode is wrong. Do not just clear it:

1. Check the node first: fetch `payload/<payloadHash>/outputs` for that chain again and run
   `kda-indexer dump --from H --to H --chains C --merkle` on the height. It is read-only.
2. If the block now verifies, clear the halt (`unwind --chain C --clear-halt`) and start.
   The tail refetches from the stored tip.
3. If it still fails, keep the chain halted and report it with the dump output.

Backfill does not halt. A mismatch there leaves the block's `merkle_verified` bit clear and
adds a line to `<data_dir>/merkle-unverified.jsonl`. `kda-indexer verify merkle --sample N`
(or `--all`) re-checks stored blocks at any time, read-only, beside a running indexer.

## Checking the name dictionaries (`verify dict`)

Account, module, event-name, public-key and module-hash names are stored once per kind, as
`DictRev` (id → name, ids dense from 0) and `DictFwd` (name → id). Every stored row refers to
names by id, frozen segments included. A store whose dictionary holds one name under two ids
refuses to start (`Account name N repeats`). `verify dict` finds that, and the other ways
the two tables can disagree, without stopping the indexer:

```sh
kda-indexer --config /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml verify dict [--data-dir DIR] [--json]
```

- Read-only, no data dir lock: it runs beside `run` or `serve`, as `inspect` does. It reads
  10,000 rows per read txn, so it never holds one long.
- Memory does not grow with the dictionary: one chunk of rows (a few MB) plus the problem
  rows it finds, at most 100,000 per kind for matching up duplicates. A healthy mainnet store
  needs well under 50 MB.
- Per kind it prints the `DictRev` and `DictFwd` row counts and:
  - `duplicates`: names held under more than one id, with the ids and the id `DictFwd`
    holds;
  - `rev_mismatch`: a `DictRev` row whose `DictFwd` row is missing or names another id
    (every duplicate shows here too);
  - `fwd_mismatch`: a `DictFwd` row whose id has no `DictRev` row or one with another name;
  - `gaps`: ids that are not dense; `bad_keys` / `not_utf8`: malformed rows.
- Up to 100 rows of each class are listed. For each account id in those lists it also prints
  the rows stored under that id (`id_rows`): `Balances`, `BalanceDirty`, `NftBalances` and
  `NftDetails` holder rows, one prefix scan each in one short read txn. These are the rows a
  wrong `DictRev` row can have spoiled (below).
- Exit 0 when every count is 0, exit 1 otherwise. A clean result does not prove a store
  right that a stale miss feed wrote to: it cannot see ids that were swapped (below). It
  says so on stderr.
- Names are only appended, so a run beside a writer is consistent. If it reports a problem
  while a backfill resumes (resume deletes names past its frontier), run it again.

### A store with a repeated name

**Is your store exposed?** Only if all of these held for at least one `run`:

- the build had the GraphQL miss feed (`[graphql.account_miss]`, on by default) but not this
  fix (`kda-indexer verify --help` lists no `dict` command);
- the `run` started with a backfill still to do and then followed the node in the same
  process;
- while it followed, the GraphQL listener looked up accounts the store did not have, so the
  feed read them from the node.

A store whose every `run` under such a build started with the backfill already complete, or
ran with `[graphql.account_miss] enabled = false`, is not exposed. Upgrading does not undo
damage already done.

**What went wrong.** That `run` gave the miss feed the account dictionary it loaded at start,
holding S names. The backfill then gave ids S, S+1, … to the accounts it found. Once the tail
began, the feed interned each account it read under ids S, S+1, … too, from its own stale
copy: each write replaced `DictRev` at that id with the feed's name and pointed `DictFwd` of
that name at it. Every stored record (postings, segments, holders, row counts) still uses
the ids the backfill and the tail gave, so those records now resolve to the wrong names.

`verify dict` sees only what is left inconsistent, and the feed can leave a dictionary that
agrees with itself and is still wrong. Say the backfill gave A id 5 and B id 6 (S = 5):

- If the feed interned B (→ 5) and then A (→ 6), the tables hold `DictRev` 5 = B, 6 = A and
  `DictFwd` B = 5, A = 6. `verify dict` reports 0 problems, but A's postings at 5 read as B
  and B's at 6 read as A.
- If the feed interned B (→ 5) and then a new name C (→ 6), it reports one `fwd_mismatch`
  (A, 5, B). B's postings at 6 read as C, and no row points B at 6 any more.

So on an exposed store a clean `verify dict` does not prove the dictionary right, and the
problems it lists do not count the overwritten ids. What a wrong id spoils besides the names
the API shows:

- **Balance rows.** The reconciler reads the account name of a dirty row from `DictRev`. A
  `Balances` row of an overwritten id reconciled in that window holds the other account's
  balance and guard, and the same write fed `Guards`, `KeyAccounts` and the `Tokens` holder
  and row counts.
- **NFT rows.** The `NftDirty` reconcile (`get-balance`) and the holder-guard jobs of the
  `NftDetails` fill read the name from `DictRev` the same way.

#### Recovery: replace the data dir

Use the first of these you can. Stop the service first and keep the damaged data dir aside
until the new one is serving.

1. **Your own snapshot from before the damage**: one taken before the first exposed `run`
   started. Run `verify dict --data-dir SNAPSHOT` on it, put it in place, run
   `segments check`, and start. The tail catches up from the snapshot's checkpoints.
2. **A snapshot of another healthy instance on the same network**: one that is not exposed
   (the test above) and whose `verify dict` is clean. Run `kda-indexer snapshot --out DIR`
   there; it runs beside that instance's live `run`. Copy it over as in "A second host from a
   snapshot" in [install.md](install.md), run `verify dict` and `segments check` on the copy,
   and start. See *A snapshot from another host* below for what must match.
3. **A fresh backfill** into a new, empty data dir with a fixed build.

#### A snapshot from another host

A snapshot holds nothing tied to the host it came from. `snapshot` copies only `segments/`,
`hot/` and `search/`, never `LOCK`, `etl/`, `merkle-unverified.jsonl`, `search.new/` or the
request log (`requests/` under the data dir by default). The store keeps no host name,
instance id or absolute path, and the `geometry` meta key is rewritten from the config on
every open. What must match:

- **Network.** The same network id; `run` refuses segments of another one (`segments hold
  network …, config says …`).
- **Build.** The same build or a newer one that reads the same hot format version; another
  version refuses to open the store. `SNAPSHOT.json` in the copy names the source's build.
- **`[nft] ledgers`.** The target must trust every ledger the source trusted. A ledger only
  the target lists is walked by the NFT fill at the next `run`; rows of a ledger only the
  source listed stay in `NftBalances`. The same list is simplest.
- **`[balances]`.** If the target serves balances, the source must have built them
  (`enabled`, and `reconcile-balances --status` shows the seed done). The row caps
  (`module_rows`, `fungible_module_rows`, `account_rows`) decided which rows the source kept:
  use the same values. `key_modules` applies when answering and need not match.
- **Ownership.** The copy must end up owned by the service user
  (`chown -R kda-indexer:kda-indexer` on the data dir), as in install.md.

#### Last resort: repair in place (experts only)

Only when none of the above is possible, with the service stopped throughout. It edits the
dictionary by hand; there is no command for it. These limits apply:

- **Every id from S to S+f is suspect**, for each exposed `run`: S is the number of account
  names when it started, f the number of names its miss feed interned. If you cannot bound S
  and f for every exposed `run`, every account id those backfills gave is suspect, which on a
  store backfilled from empty is all of them. Restore instead.
- **A clean `verify dict` proves nothing here** (the swap above passes it).
- **Prove the owner of each suspect id i from stored records before trusting it.** For the
  name N that `DictRev(i)` holds, check that `DictFwd(N)` = i, run
  `kda-indexer inspect postings acct N` (it walks the id `DictFwd(N)` points to and lists the
  request key `rk` of each tx), then `kda-indexer inspect tx RK` for several of them, and
  check that the account the tx itself names (the sender, a transfer's from or to, the
  account `create-account` made) is N. An id no name points to cannot be walked this way.
  If any suspect id cannot be proven, restore instead.

Then, in one reviewed write txn: set `DictRev(i)` to each suspect id's proven owner and
`DictFwd` of that owner to i, and delete `DictFwd` of a name the feed wrote that owns no
proven id (it is interned again under a new id on its next lookup miss). `verify dict` must
then report 0 problems; that is needed, not sufficient. The balance and NFT rows still need
re-reading:

1. Delete the `NftDetails` holder rows of every suspect id (key `0x01` ‖ the id, 4 bytes
   big-endian, ‖ …) in the same reviewed write. No command re-marks them, and a holder row is
   read again only once its balance row moves; a row with no details is due on the next lap.
2. `reconcile-balances --all`. There is no per-account or per-id mark: `--seed` marks rows
   from postings and receivers, `--rewalk` takes modules. `--all` marks every `Balances` row
   dirty, about 10.4M on mainnet. That is about 3 days at one key a call, or about 7 hours
   near the batched-read ceiling of about 400 keys a second (see *Faster drain* below).
3. `reconcile-balances --nft-fill` if `id_rows` counts `NftBalances` rows under any suspect
   id. It walks the ledger events again and re-reads their holdings with `get-balance`.
4. `reconcile-holders --check` and `reconcile-counts --check` (read-only): both tables are
   built from stored records, so they should pass.
5. Start the service. A `serve` process loads the dictionary at start: restart it too.

## Behind a load balancer

To serve the compat and GraphQL APIs through a load balancer (HAProxy in the examples), and,
if chainweb-data serves those routes today, move them all in one step (or one route group at a
time) with a one-line rollback, see [load-balancer.md](load-balancer.md). After the move, run the hourly validation below. In short: bind
the compat, graphql and admin listeners to loopback plus the host's private address, set
`api.trusted_proxies` to the balancer's address, and let the balancer check `/readyz` on the
admin port. A host that is not ready leaves the pool, and its routes fall back to
chainweb-data. Drain the server on the balancer before a planned restart.

## Request log

`[api.request_log]` writes one JSON line per request served on the compat and GraphQL
listeners (not native or admin). It is off by default; turn it on when routes move to kda-indexer, for
the hourly validation (next section), then off again.

```toml
[api.request_log]
enabled = true
path = "requests/requests.jsonl"   # relative = under the data dir
max_mb = 256                       # rotate at this size
keep = 8                           # rotated files: .1 (newest) .. .8
sample_rate = 1.0                  # share of requests logged, every n-th request
max_body_bytes = 16384             # GraphQL bodies larger than this are not written
queue = 8192                       # lines waiting for the writer
queue_mb = 8                       # bytes waiting for the writer (1 to 1024 MB)
client_ip = "hash"                 # or "omit"
internal_clients = []              # peers (IP or CIDR) logged as local, see below
```

A relative `path` is under the data dir, which the systemd unit may write
(`ProtectSystem=strict`); an absolute path elsewhere needs its own `ReadWritePaths=`. The file
is opened at start-up, so a path that cannot be written stops the start with an error.

`internal_clients` lists the other hosts that replay requests against this one (for example
the hourly check on a peer, which compares its own answers with this host's). A request whose
socket peer is in the list is logged with `local: true`, like a loopback request, so the
hourly check skips it. Without it, a peer's replay arrives from a private address, is logged as
client traffic, and the next hour's sample would replay the replays. Entries are IPs or CIDRs
of either family, for example:

```toml
internal_clients = ["192.0.2.11", "192.0.2.12", "2001:db8:10::/64"]
```

The default is empty: only loopback is local, as before. The match is on the address the
listener sees as the peer of the connection, not on `X-Forwarded-For` (`api.trusted_proxies`
does not apply), so a client cannot make itself internal with a header. That is why the
peers must connect to the compat and GraphQL listeners directly, on the private interface,
not through the load balancer: through it the peer is the balancer, which must not be listed
(it would hide all client traffic). The start stops with an error naming the entry when:

- an entry is not an IP or CIDR, or its prefix is not plain decimal digits (no sign, no
  leading zeros: `/+24` and `/024` are refused, so each network has one spelling);
- an entry covers a whole address family, however it is written: `0.0.0.0/0`, `::/0`, and also
  `0.0.0.0/00`, `::/000` or the IPv4-mapped `::ffff:0.0.0.0/96` (a mapped network is its IPv4
  equivalent), because it would mark every client local;
- an entry overlaps an `api.trusted_proxies` entry (the error names both), because a listed
  proxy would hide all client traffic.

The checks run when the config loads, also with `enabled = false`.
The address itself is never written to the log.

One line, for example:

```json
{"t":1795780800123,"listener":"compat","method":"GET","uri":"/txs/account/k:abc?limit=20","route":"/txs/account/{account}","status":200,"ms":4.2,"client":"5f0c9a1e22b7d3c4","tip_min":6012340,"tip_max":6012342,"lag_max":1}
```

| Field | What |
|---|---|
| `t` | time the request arrived, Unix milliseconds |
| `listener` | `compat` or `graphql` |
| `method`, `uri` | method, path and query string (cut at 8,192 bytes, then `uri_cut: true`) |
| `route` | the route template that served it (null when none matched) |
| `status`, `ms` | status the client got (the limits' 429/503/504 included) and the time to the response head |
| `client` | keyed hash of the client address (after `api.trusted_proxies`); absent with `client_ip = "omit"` |
| `local` | `true` when the client address (as for `client`, after `api.trusted_proxies`) is loopback (127.0.0.0/8 or ::1), or the socket peer is in `internal_clients`; absent otherwise, and written with `client_ip = "omit"` too. The address itself is never written. `hourly_check.py` skips these lines, so its own loopback replays, and those of the `internal_clients` peers, are not sampled again |
| `reject` | which of our own limits refused the request; absent when none did. `rate` (429, the per-client token bucket), `in_flight` (503 with `Retry-After: 1`, `api.max_in_flight`), `deadline` (504, the request deadline passed: the listener cut the request, or its read ran out of time), `heavy_queue` (503 with `Retry-After: 1`, the client already has `api.heavy_waiting_per_client` heavy reads waiting behind its running one; default 32, raise it if wallets with many accounts are refused, lower it to shed one client's load sooner), `v1txs_slots` (503 with `Retry-After: 1`, no `/v1/txs` slot within the deadline), `search_client` (429, the client's search queue is full), `search_wait` (504, the deadline passed while the search waited behind the client's earlier ones), `search_global` (503, `search.concurrency` searches run) |
| `tip_min`, `tip_max`, `lag_max` | lowest and highest indexed chain height and the largest chain lag, as last sampled for `/metrics` (at most 10 s old) |
| `gql` | GraphQL POST only: the body's `operationName`, `query` and `variables` (each request of a batch) |
| `gql_cut`, `gql_len` | instead of `gql`, when the body is over `max_body_bytes` or not JSON (a 400 for a body that is not JSON or not a valid request is logged too) |

What it never holds: the client address (the hash key is random per process, so a hash does
not link across restarts, and nothing can turn it back without the key), headers, cookies,
response bodies. GraphQL variables and REST paths hold account names and keys, which are public
chain data; treat the file like an access log anyway.

The request path only takes a sample decision and queues a small record; a writer thread
formats, writes and rotates. The queue is bounded twice: by `queue` lines and by `queue_mb`
of URIs and GraphQL bodies. A line over either bound is dropped and counted
(`kdx_request_log_lines_total{result="dropped"}` or `{result="dropped_bytes"}`); serving
never waits for the disk. The GraphQL handler hands the log a body only when it fits
`max_body_bytes`; a larger body is released with its request and only its length is queued,
so the queue never holds more than about `queue_mb`, whatever the request-body limit. At 50
requests/s a line is about 300 bytes (GraphQL lines more), about 1.3 GB a day: size `max_mb`
and `keep` for the hours you need, or lower `sample_rate`. The default path is under the data
dir, so with the defaults the log takes up to `max_mb × (keep + 1)` = 2.3 GB on the same disk
as the store, inside the headroom the disk guard watches (`kdx_disk_free_bytes`); point `path`
at another volume, or lower `max_mb`/`keep`, when that headroom is tight. The file is created
mode 0640 (`keep` is at most 1000; `max_body_bytes` at most `queue_mb`).

## Hourly validation

After routes move to kda-indexer, `scripts/hourly_check.py` (installed under
`/usr/share/kda-indexer/compare/`) checks every hour that the requests served in that hour
were answered correctly and that the indexer follows the chain. It needs the request log on,
the stock services still running, and a compare config for the replay; the example
`hourly-check.toml.example` holds both configs.

```sh
python3 /usr/share/kda-indexer/compare/hourly_check.py --config /etc/kda-indexer/hourly-check.toml
python3 /usr/share/kda-indexer/compare/hourly_check.py --config /etc/kda-indexer/hourly-check.toml --hour 2026-11-27T13
```

Without `--hour` it checks the last full hour (UTC); run it a few minutes past each hour (a
systemd timer with a oneshot service, or a cron line). One run at a time: a run holds
`<out_dir>/hourly.lock` (flock), and a second run exits 2 with "busy", so two runs never add
up their stock rates. `--dry-run` samples and runs the chain checks without replaying.

1. **Sample.** It reads the hour's lines from the log and its rotations and takes one request
   of every distinct query shape (route and query-parameter names; for GraphQL the document and
   its variable names), then up to `per_route` per route, `budget` in all (default 2,000).
   Identical requests are replayed once. Non-GET REST requests (they stay on the old backends),
   GraphQL batches and bodies over the log's cap are counted, not replayed. Only GraphQL
   documents whose every operation is a query are replayed: a mutation or subscription anywhere
   in the document is skipped (`not-query`), here and again in `kda-compare`. The client's
   `operationName` is replayed with the document. The document is parsed as GraphQL, so a
   comment in it (a `# kdx:` directive of the compare harness included) changes nothing.
   A GraphQL route is the first root field past its alias (`a0: fungibleAccountsByPublicKey`
   is `graphql:fungibleAccountsByPublicKey`), and string and number literals do not split a
   shape. A document bounded only by inline literal arguments (no bounding variable) is
   compared on the peer and node pairs, never against the stock GraphQL indexer
   (`literal-peer-only`): stock's account guard and rules read the variables.
2. **Replay.** `kda-compare replay-batch` sends each request to kda-indexer and to the stock
   side the compare config pairs it with (chainweb-data, kda-txs, the GraphQL indexer), and to
   the node where a node check applies (transaction existence by `/poll`, block hashes,
   balances). GraphQL `pactQuery`/`gasLimitEstimate` requests run the client's Pact code through
   the stock side's node `/local` (read-only and gas-capped, but the client's code). It uses
   the harness's normalisers, field rules, allowlist and node oracles, and
   each target's `rate_rps`: keep chainweb-data at 1 r/s and kda-txs and the GraphQL indexer at
   2 r/s or less; `concurrency` (default 2) bounds the requests in flight. A request that
   differs, or that ours throttled (`throttled` below), is asked again once after
   `recheck_delay_s`. The whole run, re-check included, has
   one deadline, `deadline_minutes` (default 50) from the start: the re-check only gets the
   time left. What did not answer by then counts as `not-run`.
3. **Classify.** Each request takes the worst class of its pairs:

   | Class | Meaning | Fails the hour |
   |---|---|---|
   | `equal` | same answer | no |
   | `legacy-equal` | kda-compare's `legacy-cmd` against the node with an empty difference list: an old tx whose cmd the node serves re-encoded (it does not hash to the request key), every compared field equal. A `legacy-cmd` with any difference stays `unexplained` | no |
   | `allowlisted` (a) | a documented difference ([comparison.md](comparison.md)) | no |
   | `known-gap` (d) | a known gap the allowlist names | no |
   | `timing` (c) | a tip race, a balance row read while the drain had it stale, or a difference the re-check clears: the item is `equal` or `allowlisted`, and every pair that differed now compares `equal` or `allowlisted` (a differing pair that fails, lags or is not compared on the re-check keeps it unexplained) | no |
   | `stock-unavailable` | the stock side failed, or answered a server fault with no data, where ours answered well (`oracle-fault`, [comparison.md](comparison.md)); not compared | no |
   | `stock-unconfirmed` | a difference only against stock pairs whose re-check found those stock pairs failing (`b-error`, `oracle-fault`) and nothing else wrong: stock could not re-confirm it. Ours failing or differing on the re-check is never softened. Listed in the examples (marked `stock-unconfirmed`) with its signature | no, but the hour is INCONCLUSIVE (never accepted by the wrapper) |
   | `refused-as-stock` | ours refused a GraphQL document over stock's complexity limit exactly as stock does, and kda-compare's own cost of it confirms the refusal (allowlist `graphql-stock-complexity-refusal`, [comparison.md](comparison.md)). Nothing was compared: it is in no coverage floor and does not clear a difference on a re-check | no, but many of them make the hour INCONCLUSIVE through the floors |
   | `refused-over-cap` | ours refused a `/txs/search` answer over its 8 MB response cap (`503 response larger than 8 MB: narrow the query`), and kda-compare read the same rows in small pages and found them over the cap (on the node pair a sampled part of them, at most 19 rows by default, is also proven on the node; at most 200 pages per run, past which the refusal is `ours-error`) (allowlist `search-response-cap-refusal`, [comparison.md](comparison.md)). Nothing was compared: as `refused-as-stock` | no, but many of them make the hour INCONCLUSIVE through the coverage floors |
   | `not-compared` | nothing to compare (a tip-only GraphQL document, no oracle; a GraphQL node check whose node read failed, `node-unreachable`, or that the node cannot prove, `node-unprovable`; a replay of ours' `next=` cursor that chainweb-data answers 500 with exactly "Invalid next token", `cursor-unreadable`; ours' replica tip answered but unread, `replica-identity-unread-ours`: many of them drop the differential floor and make the hour INCONCLUSIVE) | no |
   | `throttled` | kda-compare's `a-throttled`: ours answered with its own per-client throttle (a GraphQL error whose `extensions.limit` is `pact_rate` or `pact_busy`, [graphql.md](graphql.md)), still on after kda-compare backed off and retried 3 times (2, 4, 8 s, each plus a jitter of up to half, a hash of the request so throttled workers do not retry in lockstep and a run stays reproducible). The replay sends many Pact items from one client, so it can drain ours' bucket. Not compared and never a pass of that request; counted on its own in `classes` and on the `v2=` line (`throttled=`). An item with a difference on another pair stays `unexplained`. The item is asked again after `recheck_delay_s` (30 s, the bucket has refilled by then): still throttled there, it is `ours-error`, since a limiter that never lets one client through is a real fault (a bucket that never refills, a rate key every client shares behind a proxy, a burst below a full request). A re-check that answers with a difference, or with ours or config failing, gives the item that class (`unexplained`, `ours-error`, `config-error`), since it was the only comparison the item got; a clean re-check leaves it `throttled`. A throttled item the deadline kept from its re-check makes v1 INCONCLUSIVE (v2: `deadline`). Any other error, a fixed cap such as `pact_items` or a throttle error next to another error included, stays `ours-error`; the indexer's limits are not changed for the checker. `a-node-incomplete` is counted here too: ours' answer was still flagged `extensions.nodeReadIncomplete` (a degraded node read, [graphql.md](graphql.md)) on the last round, with data equal to the peer's. It is not a pass and is asked again after `recheck_delay_s` like a throttle, but it never becomes `ours-error`, not even when ours is still flagged on that re-check: ours told the client its node read was incomplete and gave the same data as the peer, the designed answer while a read node is briefly on another branch. It stays `throttled`, so the cover gate below still counts it, and the reasons text names a node read still incomplete, not a throttle. `a-search-busy` is counted here too, with the same never-`ours-error` rule: ours' search gate refused the replayed search (REST `503` "too many searches in flight: retry shortly", `429` for a client whose search queue is full, `504` for a queued search whose turn did not come, each with exactly that body, on `/txs/search`, `/txs/events?search=` and the native `/api/v1/search/code` and `/api/v1/search/events`; GraphQL `transactionsByPactCode` with the gate's code and message, after the same retries). That is designed load shedding: the replay sends its items from one address against `search.per_client`, and the hosts' checkers replay against each other as peers. Any other 5xx of ours, or the gate's text under another status, stays `ours-error`. Only ours' own throttle on both passes is `ours-error` | no, but INCONCLUSIVE (`throttle-cover`) when more than max(5, 2% of sampled) items end throttled, or every sampled item of a route does (items `not-compared` for another reason aside); FAIL (`ours-error`) when ours' own throttle is still on at the re-check |
   | `ours-error` | kda-indexer failed | yes |
   | `config-error` | a replica peer that cannot be told apart from ours: `replica-same-instance` (the peer answers with ours' instance id), or `replica-identity-unread` (a side answered its tip without `x-kdx-instance`: a proxy that drops it, or not our build). A tip that was answered but could not be read on an item's first reading is split by side: ours' (`replica-identity-unread-ours`, e.g. ours' own read cut by its request deadline during a storage stall) is `not-compared` (never `timing`: a lasting fault of ours' tip read must lower the differential floor, not count as compared), the peer's (`replica-identity-unread-peer`) is `peer-error` (v1: `not-compared`). Ours not answering its tip at all is `ours-error`. A verdict line of an older kda-compare that says `replica-identity-unread` for an unread tip stays `config-error` | yes |
   | `unexplained` | any other difference | yes |

   GraphQL node checks (the `["<ours>", "node"]` pair in replay,
   `crates/kdx-compare/src/graphql_node.rs`): `transaction(requestKey)`,
   `transactions(blockHash)`, `blocksFromHeight`, `lastBlockHeight`, `pactQuery`, `events` of
   one block (`blockHash`, or `minHeight` equal to `maxHeight`) and `networkInfo` are checked
   against the node with the window referee's row proofs, the block payload's request keys
   and event outputs, the node's cut, its `/info` and its own `/local`. A list is claimed complete only for a complete
   first page: a page from `after`, `before` or `last` has its rows proven and is
   `node-unprovable`. `blocksFromHeight` completeness is checked only for a range below the
   node's cut of at most 2,000 (chain, height) pairs on distinct chains that are in the chain
   graph for the whole range (wider, or an empty `chainIds`: `node-unprovable`), and each pair
   ours lacks is a difference only once the node's canonical header there is read within the
   read cap. A `blocksFromHeight` page that does not select `hasNextPage` is complete only
   when it lists every (chain, height) pair of the range (else `node-unprovable`, never a
   difference), and a row that selects only `chainId` and `height` (the explorers' range
   crawl) is proven by the node's canonical header at that pair. Either way the rows must be
   in ascending height and number at most `first` (20 without it); more rows than the page,
   or a row out of order, is a difference. `transactions(blockHash)` on a block off the
   node's canonical branch is `node-unprovable`. A tx row's `goodResult` and `badResult`, and a `/v1/txs` row's `result`
   and `success` (`node-rows`), are checked against the block payload's output for the key,
   its bytes recomputed up to the canonical header's `payloadHash`, never against `/poll`:
   for older txs `/poll` re-renders the result lossily (a guard argument without `refInfo`; a
   failure with `callStack: []` and `info: "<toplevel>:0"`). An output that does not read or
   does not hash to the header leaves the row unsettled (`node-unprovable` on `node-rows`),
   never a match. Each `events` row is also checked against the node's event at its
   index in its transaction (name, parameters, module hash), taken from the canonical
   block payload's output, never `/poll`'s re-rendering (`/poll` sorts a module reference's
   `refSpec`; the payload output keeps the committed order); the list is complete
   only for a first page without `after`, `before`, `last` or `first` (variable defaults
   included) of canonical blocks, against the events of `qualifiedEventName` in the block
   payload's outputs, the coinbase's included, by request key and index (by count when rows
   carry no index; the coinbase by count per chain). `networkInfo` proves `networkId`, `nodeChains`
   and `numberOfChains` against `/info`, and `countersOfEachChain` `chainId` and `blocksCount`
   against the cut (ours at most 20 blocks below and 3 above, checked again 10 s later);
   every other field is `node-unprovable`. Ours' own "not ready" error answer (HTTP 200, every
   error coded `NOT_AVAILABLE` or `TIMEOUT`) leaves the fields it nulls `node-unprovable` and
   the other fields are still proven, so a provable difference is `node-diff`; any other error
   answer (another or a missing code, any other status) is `a-error`.
   `lastBlockHeight` allows ours 3 blocks above the node's highest chain and
   checks a difference again 10 s later. `pactQuery` answers that are ours' own server errors
   (`[ERROR][...]` size limits, `"{}"` node failures) are `node-unprovable`. A variable not
   sent takes its definition's default (`$x: T = value`), as ours runs it; a default that
   cannot be read is `node-unprovable`. A gap proof stops after 10 proven gaps.

   Classes, shared with the REST node checks: `node-diff` (provably differs) is `unexplained`;
   `node-unreachable` (the node is down or erroring) and `node-unprovable` (cannot be proven,
   or the read cap is spent) are not compared, never equal. In v2 they count toward node
   coverage only on a pair whose A side is ours. A near-tip difference that a second check
   clears is `skew` (`timing`). `match` only when every selected field is proven; cursors are
   left out, as in the window referee. Other GraphQL documents get no node outcome.

   A re-check that answers `ours-error` makes the request `ours-error`; a re-check where only
   stock differed and stock failed is `stock-unconfirmed`; any other re-check (not compared,
   still different, no answer) keeps it `unexplained`.

   `allowlisted` covers verified classes too: a rule settles the difference against the node
   and the record keeps a visible hit (`/~...`) that one allowlist entry names. Each accepts
   only where ours is shown correct; any failed proof leaves the request `unexplained`. Two
   such classes (both PROPOSED in `compare/allowlist.toml`):

   - **`cwd-offset-shift`** (`/~cwd-offset-shift`, `crates/kdx-compare/src/run/offset_shift.rs`).
     A `/txs/events` page with `offset` and `limit` (no `next`) against chainweb-data, whose
     rows still differ after the other rules. chainweb-data sorts by height only, so its
     offset queries repeat rows at page boundaries and skip as many, and it lists orphaned
     blocks' events; both shift every later page. The rule refetches both sides' pages
     before the offset and the page after it (at most 4 extra chainweb-data GETs, at its
     rate; an offset deeper than 3 pages is not tried) and reads the node. It accepts only
     when all of these hold:
     - Ours, over all its fetched rows, is in its order (height desc, request key desc, idx
       asc) with no repeated (chain, request key, idx).
     - Both compared pages lie above the edge. The edge is the higher of chainweb-data's
       lowest height on its last non-empty fetched page (full or short) and ours' lowest
       height on its next page when that page is full. A short chainweb-data page is not
       taken to mean it listed everything: a short or cut answer, or chainweb-data lacking
       the rows below some height, also ends its list, and its lowest height may then be
       listed only in part.
     - Every chainweb-data row above the edge that ours does not list is in a block that is
       not the node's canonical header at that chain and height.
     - At each height above the edge, chainweb-data's canonical rows, repeats counted, are
       no more than ours'.
     - Every row ours lists that chainweb-data lacks (above the edge, or on the compared
       page) is on the node: `/poll` in that block and height, the event at that `idx` of
       that block's payload output (never `/poll`'s re-rendering) with that name, params
       and `moduleHash`, and the canonical header there, whose
       `creationTime` equals the row's `blockTime` to the microsecond. Name and params are
       compared by strict JSON equality (`json_exact_eq` in `crates/kdx-compare/src/diff.rs`):
       numbers as exact decimals (never f64; a number whose canonical exponent is past
       `MAX_DECIMAL_EXP`, 1,000 either way, is not canonical and equals only its own text,
       so a hostile `1e999999999999` from either side neither matches another value nor
       sizes an allocation), strings byte for byte (no ISO time matched at
       the coarser fraction), arrays in order, objects on the same keys. A value the node
       writes in another form (Pact's `{"decimal": ..}`) is not confirmed. Coinbase rows
       never pass.
     - Every row that leaves the compare and both sides list (on another page of the other
       side) equals the other side's copy on every field, after the compare's normalisation
       (the chainweb-data compare's path: numbers as exact decimals, never f64), and its
       `params` also by strict JSON equality.

     Not covered: cursor pages (a `next` in our format is chainweb-data's 5xx,
     `oracle-fault`), and page sets holding two coinbase rows at one `idx` on one chain.
     Ours' repeat check keys rows by (chain, request key, idx), and coinbase rows of
     different blocks share the request key `<coinbase>`, so such a set is refused as a
     repeat (a known coverage gap that fails closed).

     Assumed, not checked: chainweb-data's rows within one answer are in height order
     (its SQL `ORDER BY height DESC`), and its page, prefix pages and next page come from
     one snapshot. The page is the primary fetch, taken before the others are refetched. A
     row chainweb-data inserts in between leaves one position unseen above the page and
     adds one repeat at the page/next boundary. The traced variants are all refused (the
     new row is an unknown canonical row, ours repeats a row, or the slot count refuses);
     hiding a missing row of ours would also need ours to hold a node-verified row that
     chainweb-data lacks at exactly that height.
   - **`graphql-malformed-input-both-refuse`** (`/~graphql-malformed-input`,
     `malformed_input_both_refuse` in `crates/kdx-compare/src/graphql.rs`). Every root of the
     operation is `block(hash:)` or `transaction(requestKey:)` with a string argument
     (literal or variable) that is not 43 characters of unpadded base64url; ours answered a
     2xx with null data and every error coded `BAD_USER_INPUT`; stock gave no data and at
     least one error. Anything else stays `/~oracle-fault-ours-unchecked`. Ours answering
     non-null data at any top-level field root with such an argument is that unchecked diff
     too, never `oracle-fault`, whatever the operation's other roots. A root inside a
     fragment (`{ ...F }` or an inline fragment) is not looked into: such a record goes to
     `oracle-fault`, as it did before this class (a known gap).
   - **`graphql-unknown-block-hash`** (`/~graphql-unknown-block-hash`,
     `unknown_block_candidate` in `crates/kdx-compare/src/graphql.rs`, `node_lacks_block` in
     `crates/kdx-compare/src/graphql_window.rs`). The operation's only root is
     `block(hash:)`, its one argument a string of 43 characters of unpadded base64url; ours
     answered a 2xx with `data` holding that root, null, and nothing else, and no errors;
     stock gave no data and at least one error. The node must then show the hash unknown, in
     this order:
     1. Freshness. Ours' `lastBlockHeight` is read after ours answered. The node's cut (read
        once a run, and again only when ours' tip passes it) must have every chain of its
        current graph at or above that tip. Otherwise the note says "the node is behind": a
        stalled or resyncing node 404s blocks ours should hold.
     2. Positive control. The same header-by-hash route must answer the cut's own header on
        one chain (a 200 with that hash and height). A wrong network segment, base path or a
        proxy that 404s every route fails here.
     3. The route (`GET /chain/{c}/header/{hash}`) answers 404 on every chain of the graph.

     That is about 22 reads at the header rate (1 a second, so about 22 s a record), under the
     compare's node read cap and the run's budget. A run makes at most 10 such checks
     (`UNKNOWN_HASH_CHECKS`); past that a record stays unchecked with the cap in its note. A
     hash proven absent is reused within the run, with no node read, while ours' tip stays at
     or below the node floor it was proven at. A header on any chain (canonical or not), a node
     behind ours, a failed control, any other status, a failed read or a cap reached stays
     `/~oracle-fault-ours-unchecked`, its note saying why.

     Limits: the 404 body is not checked against chainweb's not-found shape (the control
     covers a route that 404s everything, not one that 404s only some hashes). A node started
     with fork pruning 404s an orphan it pruned, but stock answers no such block either. `transaction(requestKey:)`
     is not covered: the node's `/poll` answers only from its transaction index for canonical
     blocks, so an empty poll does not prove a request key unknown the way a header 404 does;
     those records stay manual.
   - **`graphql-stock-self-transfer-count`** (`/~graphql-stock-self-transfer-count`,
     `stock_self_transfer_count` in `crates/kdx-compare/src/graphql_window.rs`). Stock's
     `transfers(accountName)` `totalCount` is its rows sent by the account plus its rows
     received, so a self-transfer counts twice; ours counts it once. Run by the count walk only
     (the record's one raw difference is the root `totalCount`, stock's above ours'), on an
     operation whose only root is `transfers` with a string `accountName` and no argument but
     `chainId`, `fungibleName`, `first` and `after`. Both lists walked within the count walk's
     budget. Ours' rows: none above stock's height, each with a decidable identity that holds
     its transfer index (without it a self-transfer and its gas transfer share a key) and none
     repeated, each naming the account as sender or receiver, as many as ours' count. Stock's
     walked rows, each with its transfer index, are ours' rows (the same set, repeating only a
     self-transfer, at most once). At least one of ours' rows is a self-transfer, and stock's
     count less ours' is exactly their number. Live, ours' count is read once more after the
     walk and must still be the recorded count, so a reorg between the record and the walk
     cannot pair a count ours has wrong with a list that happens to fit it. A transient wrong
     count that ours corrects before the re-read, together with such a reorg, is not caught. Anything else, a negative gap, or a list past the budget
     (`/~graphql-count-walk-capped`) stays unexplained. An account above the budget is not
     settled by this class (the 2026-12-03 account lists 2.4 million rows): ours' schema
     offers no self-transfer count, so ours' side cannot be shown right without walking it.
     In referee mode (stored records) stock's walked rows above the record's height are not
     set aside, so they refuse ("the oracle lists a row ours does not"): safe, but on an
     active account the class rarely settles a stored record.
   - **`graphql-orphan-transfer-count`** (`/~graphql-orphan-transfer-count`,
     `orphan_transfer_count` in `crates/kdx-compare/src/run/orphan_counts.rs`). Stock's
     `transfers(accountName)` `totalCount` holds its rows of orphaned blocks; ours drops them.
     Run only live, after the count walk is capped, on the same operations as the
     self-transfer class. Both counts are read per chain and must sum to the record's; each
     chain that differs (stock above, at most 5,000) is walked on both sides within the
     class's run budget of 20,000 rows and its cap of 200 stock reads a run (count reads and
     pages together, about three and a half minutes of the oracle); neither list may repeat a
     row, and stock's must cover its count; the stock rows outside ours' blocks must be exactly
     stock's count less ours', and each of their blocks known to the node by hash at the height
     stock gives and not the node's canonical header there on the cut's branch. Details in
     [comparison.md](comparison.md).

   - **`graphql-balance-node-exact`** (`/~graphql-balance-node-exact`, PROPOSED;
     `balance_candidates` in `crates/kdx-compare/src/graphql_norm.rs`, `gql_balance_exact` in
     `crates/kdx-compare/src/graphql_balance.rs`). A `balance` or `totalBalance` difference
     whose two numbers are equal within the f64 tolerance (relative 1e-14). It used to be the
     accepted `graphql-r57-float` hit without any check, which let ours off by a few units of
     1e-12 pass on any balance from about 100 KDA up (KDA has 12 decimals). Now the node must
     show ours exact, in this order:
     1. The row is placed from the operation's document (`place_balance`), never from
        response key or variable names: the root field, by its name whatever its alias, is
        `fungibleChainAccount`, `fungibleAccount` (its `totalBalance`, or a row of its
        `chainAccounts`) or `fungibleChainAccounts`; the account, the module and (for
        `fungibleChainAccount`) the chain are that field's own arguments, a literal or a sent
        variable of any name (`fungibleName` absent, or a variable not sent with no default
        of its own, is `coin`; an explicit null or a variable's own default refuses); a row
        of a list takes its chain from its `chainId`, which it must select under that name;
        the leaf must be the `balance` or `totalBalance` field under its own name. Without
        the document, or for any other shape, the candidate refuses.
     2. Every node read the candidate may make is reserved at once, before any read of ours
        or the node: one a chain, plus one cut read for `totalBalance` (given back when not
        made). The compare's node read cap must leave that many, then the run's balance cap
        and the referee's `--max-reads` budget each give that many, or nothing is taken and
        the candidate refuses.
     3. Ours' `lastBlockHeight` is read after ours answered.
     4. The node's `(<module>.details (read-msg "a"))` on `/local`, the account sent as
        data (never in the code): on the row's chain for `balance`; on every chain of the
        current graph for `totalBalance` (20 reads on mainnet, a failed read never taken as
        no row). Each read that finds a row must answer at a height at or above ours'
        height on that chain (the freshness rule of `graphql-unknown-block-hash`), else "the
        node is behind". Ours' height per chain comes with ours' tip read (`lastBlockHeight`
        and ours' newest `blocksFromDepth` blocks of the read chains); a chain that read does
        not list takes ours' tip. A chain one height below the highest on the braid is not
        behind (seen 2026-12-03: a correct `totalBalance` refused with chain 0 read at ours'
        own height there, one below ours' tip). A node behind ours (a row read below ours'
        height there, or a chain with no row below it on the cut) is read once more after a wait of 3 s (`BALANCE_BEHIND_WAIT`), on reads
        reserved anew from the same caps (the compare's node read cap, the run's balance
        cap and node budget); the value compared is the second read's, which must itself
        be at or above ours' height there. Behind on both reads, or no reads left for the second,
        the candidate refuses. (Seen in production 2026-12-03: a correct balance refused
        with the node one block behind.) An
        answer of no row carries no height, so on `totalBalance` a chain with no row adds 0
        only when the node's cut, read before the chain reads (or the run's cached cut when
        its lowest chain is already at or above ours' tip), puts that chain at or above
        ours' tip; node heights only grow, so the later read is at least that fresh. Else
        the candidate refuses ("the node is behind: chain N has no row ...").
     5. Ours equals the node exactly. `totalBalance` (an exact `Decimal` on ours): the node's
        balances summed exactly, as exact decimals. `balance` (a schema `Float`, which ours
        fills with its stored decimal rounded once): the node's decimal rounded once to f64,
        bit for bit. Ours then serves exactly what a correct ours serves; digits of ours'
        stored decimal past f64 are not visible in this field (the native pair compares them
        exactly).
     6. Ours is read again after the node read (`fungibleChainAccount` or `fungibleAccount`
        on the same account, chain and module) and must equal ours' first value exactly, so a
        balance that moved between ours' answer and the node read cannot pass.

     Node reads go through the shared `/local` client and its limiter, under the compare's
     node read cap (and the referee's `--max-reads`) and a run cap of 200 balance reads
     (`BALANCE_NODE_READS`). A failed or refused read, a node behind ours, a cap reached, a
     row the check cannot place, any inequality, or ours moving between the reads puts the
     difference back at its balance path as unexplained, with why in `b.why`. A difference
     past the tolerance is a plain diff and never reaches the check. In referee mode (stored
     records) ours' first value is the stored one and the node and ours' second read are
     current, so an account whose balance moved since the record refuses.

     Known limits of this class:
     - Not caught: a wrong ours whose value the balance later moves to, exactly, between
       ours' answer and the node read.
     - A reorg that lowers a node chain's height between the cut read and a no-row read
       breaks "node heights only grow" for that read (the node sends no height with a
       no-row answer); the row reads' own heights are always checked.
     - On `balance` (an f64 on the wire), from about 4096 KDA up an f64 ulp is about
       1e-12, so a stored digit of ours wrong past f64 is not visible in this field (see
       step 5).
     - A token not deployed on every chain of the graph never settles on `totalBalance`:
       the node answers "Cannot find module" on the chains without it, a failed read, so
       the candidate refuses (a safe false refusal).

    - **`graphql-orphan-page-shift`** (`/~graphql-orphan-page-shift`, PROPOSED;
      `gql_orphan_page_shift` in `crates/kdx-compare/src/run/orphan_blocks.rs`). Stock's
      GraphQL indexer lists an orphan beside a chain's canonical block on
      `blocksFromHeight(startHeight: H, endHeight: H)`; the extra row pushes another chain's
      canonical block to its next page (`hasNextPage: true`) and its rows come in no stable
      order (seen 2026-12-03 at h7457665: chain 2 twice, its orphan marked `canonical:
      false`, chain 19 on page 2). It runs before the other GraphQL rules and accepts only
      when all of these hold:
      - The root is `blocksFromHeight` with `startHeight` = `endHeight`, no filter but
        `chainIds` and no paging argument but `first`.
      - Ours lists exactly one block on each requested chain (`chainIds`, or every chain of
        the graph at H), all at H, and says no next page.
      - Each of ours' blocks is the node's canonical header at its chain and H, read on the
        branch of the node's current cut (`POST header/branch` with the cut's hash as
        `upper`). The plain `GET header?minheight=H&maxheight=H` lists forks too and is never
        used. Ours' `canonical`, when selected, is `true`.
      - Every stock row ours lacks is not canonical at its own chain and height on the
        node. Stock's own `canonical: false` is not taken as proof.
      - Stock lists no block twice. The blocks of ours its page lacks are no more than its
        extra rows; with any, its page says it has a next page and, with `first` given, is
        full.
      - Every field a block of ours that stock's page lacks (a shifted block) selects is
        proven by the node's canonical header (`block_fields`: hash, height, chainId,
        creationTime, epoch, parent, payloadHash, nonce, target, weight, difficulty, powHash,
        id; `canonical` must be `true`). A shifted block that also selects `transactions`,
        `coinbase`, `minerAccount` or any other field the header cannot prove (its header
        fields still checked) needs stock's own copy: in the live compare the harness asks
        stock the same document for that one chain (`chainIds: ["<chain>"]`, the other
        arguments kept), and the answer must be exactly one row with the same chain, height
        and hash. That copy joins stock's page, so every field of the block is compared. The
        referee (no stock reads), a failed read or any other answer refuses. The harness does
        not fetch stock's next page (a replayed document need not declare `$after`). Seen
        2026-12-05 at h6949444: 20 stock rows (its page cap) in no order with an orphan on
        chain 6, chain 3 missing, and a selection beyond the header.

      Then stock's extra rows leave its page, ours' header-proven shifted blocks leave ours,
      stock's copies of the others join its page, stock's rows take ours' order (the page
      compares as a set keyed by chain, height and hash: block order within one height is not
      a contract) and its `hasNextPage` takes ours'. The blocks both sides list still
      compare on every field, nested lists included. Reads: one cut and one branch read per
      chain, within the compare's node read cap, the run's node budget and the two orphan
      classes' own run cap (2,000 proof steps a run, one per canonical lookup or `/poll`;
      a lookup is up to four node reads); at most 20 chains and 5 extra stock rows a compare.
      The node part of the proof is on one cut: when the cut is read again partway (a height
      above it), the proof starts over once on the new cut, and a second re-read refuses.
    - **`cwd-recent-orphan-block`** (`/~cwd-recent-orphan-block`, PROPOSED;
      `recent_orphan_blocks` in `crates/kdx-compare/src/run/orphan_blocks.rs`).
      chainweb-data's `/txs/recent` can serve a tx in an orphaned block (seen 2026-12-03:
      three txs on chain 1 at h7458308 in `WIPHEThW`, a header the node holds off the
      branch; ours and the node's `/poll` `-wK2DwF6`; 2026-12-04: a tx listed twice, the
      orphan copy one height lower). For a request key ours lists exactly once and stock once
      or twice (then one copy in ours' block), stock's copy in another block on the same
      chain is accepted only when the node's `/poll` puts the request key in ours' block (at
      ours' height when it reports one), ours' block is the canonical header at ours' chain
      and height on the current cut's branch, and, when stock's copy is at another height,
      its block is not the canonical header at its own height (both reads on one cut). Stock's copy is the
      orphan's execution, so ours' block-dependent fields are proven on the node: `result` is
      the `/poll` outcome (`success` = `TxSucceeded`, `failure` = `TxFailed`), `continuation`
      the `/poll` one, and `blockTime` that header's `creationTime` to the microsecond, also
      when it equals stock's. Then a single stock row takes ours' `blockHash` and `height` (and
      `blockTime` when it differs) and every other field still compares: a row that differs
      anywhere else stays a diff; a duplicate orphan copy leaves stock's answer and its copy
      in ours' block compares on every field. At most 10 rows a compare (one `/poll` and
      one or two branch reads per row, one cut read per compare). It replaces the old `/txs/recent`
      arm of `orphan-rows-txs`, which swapped in ours' whole row (hiding its other fields)
      and read canonicity from the run's cut, so a recent row above that cut never settled.

   Any read error, 5xx, timeout or spent cap in either class leaves the answers as they
   were, and the request stays `unexplained`.

   The older orphan rules prove ours' rows the same way (`crates/kdx-compare/src/run/orphan_rows.rs`):
    - **`oracle-orphan-rows`** (account, events, `/v1/txs`; PROPOSED again). Stock rows in a
      block off the node's canonical branch move under `/orphans` as before. Ours' rows whose
      only stock copies moved are no longer removed on ours' block alone (a tx whose canonical
      execution moved another amount, failed, or emitted no such transfer would have hidden a
      row ours carried over from the orphan). They are paired with stock's orphan copies by
      request key and `idx` (one to one, every row of the request key on both sides) and
      proven on the node: `requestKey`, `chain` and `idx` equal to stock's copy; `blockHash`
      and `height` by `/poll` `metaData` and the canonical header on a fresh cut's branch;
      `blockTime` as that header's `creationTime` to the microsecond; a transfer's `token`,
      `fromAccount`, `toAccount` and `amount` (exact decimal) as the TRANSFER event at its
      `idx`, `crossChainAccount` and `crossChainId` as joined from the events; an event's
      `name`, `params` and `moduleHash` as the event at its `idx` (strict JSON). The events
      are the canonical block payload output's, never `/poll`'s re-rendering. A coinbase transfer (no request key to poll) is proven by the canonical block's
      payload: its coinbase output pays the row's `toAccount` exactly the row's amount.
      Any other field, `/v1/txs` rows (the tx's whole output: `gas`, `logs`, `txid`,
      `metadata`, ...) and coinbase event rows refuse. A refusal keeps ours' rows and puts
      stock's copies back. At most 50 rows a compare, within the compare's node read cap and
      the run's node budget.
    - **After a refusal** no other rule takes ours' row out on its block alone, even when a
      page edge then cuts stock's put-back copy (the node-gap cut, `ours-limit-edge`, the
      lag window or the `/v1/txs` limit edge). `cwd-missing-node` (`node_confirms`) proves
      each account row field by field on the `/poll` entry it already reads: `height` and
      `blockTime` as `metaData`'s, and the TRANSFER at its `idx` with its accounts, exact
      amount and cross-chain fields; any other field and coinbase rows refuse.
      `kdatxs-missing-node` and `kdatxs-gap` (no field proof for a `/v1/txs` row) refuse a
      row whose request key kda-txs lists anywhere on its page as fetched. A row ours lists
      twice settles nothing on the node-gap arm or the `/txs/search` arm (each copy would
      pass on its own). So the record fails unless the node proves ours' row.
    - **`oracle-gap`** (`/txs/search`; PROPOSED again). A row only ours lists, at or below
      chainweb-data's tip, leaves only when `/poll` puts it in ours' block, that block is
      canonical, and its fields are proven: `result` as the `/poll` outcome, `continuation`
      as the `/poll` one, `height` as `/poll`'s `blockHeight` when reported, `blockTime` (when
      the row has one) as the canonical header's `creationTime`, and, when chainweb-data
      lists the tx in an orphaned block, `code`, `sender`, `creationTime`, `initialCode` and
      `previousSteps` equal to that copy. Any other field refuses.
    - **`orphan-rows-txs`** (`split_by_node`). A stock row is an orphan only when the node's
      canonical block at its chain and height, on a fresh cut's branch, is another block.
      A row the node cannot settle (a failed cut or branch read, a spent cap, a height above
      the cut) is undecided and stays in the compare: on `/txs/txs` a row ours lacks, on
      `/txs/tx` the 404 stays a difference. Either fails the record.

   Known limit: `kdatxs-events-node` (`events_node_tiebreak` in
   `crates/kdx-compare/src/run.rs`) compares ours' events with the node's at f64 precision
   only, as the whole kda-txs compare does by design (kda-txs writes doubles), so a digit of
   ours wrong past f64 on a kda-txs pair is not caught there.

   The replay runs after the request was served, up to an hour later. It checks the same
   request's answer now, not the bytes that were served: what moved with the tip in between is
   what the timing class and the re-check absorb.
4. **Follow the chain.** Our tip per chain (native `/status`) against the node's cut: the lag,
   and the node's canonical block hash at our height, read on the cut's branch
   (`POST header/branch` with `upper` = the cut's hash for the chain; the plain
   `header?minheight` range also lists orphan siblings and is not used). A tip at lag 0 whose
   hash differs from the cut's may be a tip fork the node has not settled yet (two blocks at
   that height, the cut on the one that loses), so it is judged again once the node's chain
   is past our height: the cut is re-read every `fork_settle_poll_s` (10 s) until a child
   has landed, and the branch from it down to our height is the one the node built on. It
   also settles, with no branch read, when the node's tip at our height switches to ours'
   hash (the node took ours' side of the fork). A mismatch on the node's branch is final only
   once the node's chain is `fork_settle_depth` (3) blocks past our height: inside that reorg
   window the node's own branch at our height can still switch (seen live 2026-12-08: the
   node held a sibling at our height, built its next block on it, then reorged onto ours), so
   a mismatch there, at lag 0 or behind, is judged again on each deeper block, and passes as
   soon as ours is on the node's branch. Ours can reorg too, after `/status` was read (seen
   live 2026-12-25: a depth-1 reorg on every host around the sample), so on each mismatch
   inside the window ours' hash is read again: `/status`, and the block route
   (`/api/v1/chains/{chain}/blocks/{height}`, the headers table). While `/status` (the ingest
   checkpoint) is still at that height its hash counts, so a checkpoint that stays wrong fails
   though the table is right; below that height ours has no block there. Once a re-read
   differs, ours passes only when the node's chain is `fork_settle_depth` blocks past the
   height and the last two re-reads, on two different cuts, are both on the node's branch.
   Ours going back to a hash it had left fails ("is not stable"), so a host that really
   reorged twice around the sample fails too. A mismatch the node was already
   `fork_settle_depth` blocks past at the first sample fails at once, with no re-read. A used
   re-read is shown in the first summary line (`hash re-read: chain 8 at 7521811 (passed)`), as
   `hash-reread=<chains>` on the `v2=` line, and so in `hourly-verdicts.log`, and as
   `reread_hash` in the report. A re-read that fails is `follow-incomplete`. Not seen: a
   checkpoint that moved past the height is judged at its new height only by the next hour's
   check. The hour fails with "hash differs from the node's
   canonical branch ... once the node's chain was N block(s) past it" when ours' hash is
   still off that branch at the settle depth, with "... did not move past it within N s"
   when no child lands within `fork_settle_s` (300 s, one budget for all chains), and with
   "... did not reach 3 blocks past it within N s" when the budget ends inside the window
   with ours off the branch (nothing proves ours). The budget is wall-clock: the cut reads
   count as well as the waits, and each read's timeout is cut to what is left, so the wait
   ends within about 301 s. Known gap (not checked yet): when ours' tip is above the node's
   cut on a chain (ours ahead of the node), no hash is compared on that chain; only the lag
   is judged.
   From `/metrics`: halted chains, 5xx since the last
   run, the balance drain (`kdx_balance_dirty_rows` and its change), and the request log's
   dropped lines. Restarts from the unit (`NRestarts`, `MainPID`).

The hour **passes** with no `unexplained` and no `ours-error`, every chain within
`ready_max_lag` (default 20) now and in every logged request of the hour, no halted chain or
hash mismatch, no restart since the last run, and no route with more than `max_5xx_share`
(0.5%, at least 2) of its answers 5xx. The `5xx` reason counts the hour's request log lines
that are not `local` (`served`), not the `/metrics` counters: the check's own replays and probes
(which can draw ours' designed heavy-pool 503s) count only if they reach ours as client
traffic. The 503 lines of a request whose replay is `refused-over-cap` do not count (shown as
`refused_over_cap` on the route), except a line with `reject` (one of ours' limiters refused
it) or one answered in under 5 ms (ours cannot have built an 8 MB answer). Those, that
request's other 5xx and every other request's 5xx do count. The log holds neither the body nor
its size, so another 503 of that same request with no `reject` and 5 ms or more cannot be told
from the cap's. Run the hourly check on the indexer host with its compare targets on loopback, or list
the checking host in that indexer's `api.request_log.internal_clients` and point its targets at
the compat and GraphQL listeners directly (not through the load balancer); see "Request log".
An hour with no failure but too few requests compared is
**inconclusive**, not a pass: compared (every class except `stock-unavailable`,
`refused-as-stock`, `refused-over-cap`, `not-compared` and `not-run`) below `min_compared_share` (default 0.6) of the sample or below
`min_compared` (default 200), whichever is higher. That covers stock down all hour and a
deadline hit before the answers came back; a quiet hour with a small sample is inconclusive
too (lower `min_compared` if such hours are expected). Exit 0 = pass, 1 = fail, 2 = the check
could not run (or "busy"), 3 = inconclusive.

Output: a short summary on stdout (pass or fail, counts per class, a line per route, the chain
line, up to five difference examples marked `NEW` when that route and set of differing fields
was not seen in an earlier hour, and the reasons for a fail), and the full report as
`<out_dir>/hourly-<hour>.json`. `stock-unconfirmed` items are listed apart
(`replay.unconfirmed_examples`, up to 20, at most three printed) with their own saved
signatures, so they never push out an unexplained example or mark one `seen`.
`<out_dir>/hourly-state.json` carries the restart counters, the drain level and the newest
5,000 differences seen (and, separately, 5,000 stock-unconfirmed ones) to the next run. The report holds
request paths and GraphQL variables: both files are written mode 0640; keep them on the host.

### Coverage by family

The report and the summary count the sample by family: `compat` (the chainweb-data compatible
REST routes) and `graphql`. `coverage` in `hourly-<hour>.json` holds, per family, `sampled`,
`compared` (the classes above that count as compared), `not_compared` (the stock side failed,
or there was nothing to compare) and `not_run` (no answer before the deadline), plus the
totals and `deadline_hit` (also `replay.deadline_hit`, now always present). The inconclusive
reason ends with `by family: compat 95/95 compared, graphql 0/60 compared`
(compared/sampled). The verdict itself is unchanged: PASS, FAIL or INCONCLUSIVE with the same
floor. An example compare config for the time after the GraphQL oracle is removed is at the end
of `hourly-check.toml.example`.

### v2 verdict (shadow)

The report also carries `v2`, the verdict without the stock oracle (checker-after-oracles
design, section 3), computed next to the verdict above; it sets the exit code only under
`gate = "v2"` (see "Gate: v1 or v2" below). It
reads only the node pairs (B `node` or `node_local`), the replica pairs (ours against ours on
another host, with the node referee classes) and the internal pair (GraphQL against the
native API); the pair roles come from the compare config's `pairs` and target kinds. A pair
counts as node or internal only when its A side is one of ours (`kda_indexer_compat`,
`kda_indexer_graphql`, `kda_indexer_native`): a stock-vs-node pair such as `["cwd", "node"]`
has no role. Stock-pair outcomes are ignored, except ours' `a-error` on any pair. An outcome
with no `pair` tag or a pair of no known role is unattributed: a difference there is
unexplained, and the item stays unattributed even after its difference clears on the
re-check. On a replica pair, a peer that does not answer (REST `b-error` or `oracle-fault`,
GraphQL `peer-error`, or its tip unread, `replica-identity-unread-peer`) is `peer-error`. A config error on the re-check is `config-error`.

- **FAIL**: any `unexplained` (incl. `host-divergence:*`, `node-undecided`,
  `replica-both-fault`), `ours-error` or `config-error` (`replica-identity-unread`,
  `replica-same-instance`) after the re-check, read on the v2 pairs with the same rule as
  above; or any of the follow, restart, 5xx and request-log failures.
- **INCONCLUSIVE**, never PASS: a dry run; the compare config unreadable; any unattributed
  outcome; the deadline hit or an item not run; a coverage floor missed; or `peer-error` plus
  `peer-lagging` items at 10% or more of the items with a replica pair (at least 1).
- Node row checks: on the node pair (`["compat", "node"]`), `/txs/account`, `/txs/events`,
  `/v1/txs`, `/txs/search` and `/txs/recent` are checked row by row on the node (kda-compare
  `run/node_rows.rs`): up to 25 rows per item (evenly spaced above that, and fewer where each
  row's proof needs the block, so the item fits its read cap), their request keys polled in
  batches per chain, each row in the node's canonical chain in its block at its height, then
  the route's proof (the TRANSFER or event at the row's `idx`, the whole `/v1/txs` row on the
  signed command, the search or recent summary fields, the search term in the proven code).
  A proven row must also be one the query selects: a row on another chain, of another token
  or account, outside `minheight`/`maxheight`, or whose event name, module, request key or
  block fails the filter is a mismatch; a row whose selection cannot be told here (a LIKE
  pattern, a `param` or `search` term, an unknown parameter, a `+`) is unchecked. A row that
  breaks ours' contract (no request key, chain, height, `blockHash` or `idx`, a field the
  route does not list, an event without `moduleHash`) is a mismatch. A row or field the node
  cannot prove (a coinbase row, a continuation's history, a re-encoded legacy command) is
  unchecked, never equal.
  `/txs/recent` is also checked complete for the heights above its lowest listed one (at
  most 3, not within 5 heights of the node's cut). On live traffic this window is nearly
  always at the tip, so it rarely runs: completeness of `/txs/recent` is carried by the E1
  probes. Its outcome per item is counted in `v2.families.node.rows` (`window_checked`,
  `window_tip`, and `window_none`, `window_wide`, `window_cap`, `window_budget`,
  `window_unavailable` for the other skips) and printed as `v2 recent window: ran <n> ...,
  skipped near the tip <t>, skipped otherwise <o> (...)`.
  Classes (shared with the GraphQL node pairs): `node-diff` is unexplained;
  `node-unreachable` (a node read failed) and `node-unprovable` (nothing provable, e.g. an
  empty list or only rows whose selection cannot be told; ours not 2xx, counted as
  `ours_not_2xx`; or the read budget spent: `node_rows_item_reads`, 60 per item, or the REST row
  checks' own `node_rows_reads_per_hour`, 3,000, counted as `budget`; the GraphQL window
  referee does not draw on it) are not compared, so they count as
  attempted but not compared toward the node floor; in v2 they count toward coverage only
  when A is ours. The rows checked against the rows listed are in `v2.families.node.rows`
  (per route and total) and in the summary line `v2 node rows: checked <n> of <listed> listed
  ...`. v1 reads these outcomes as well: `node-diff` fails v1 too, and a node `match` adds to
  v1's compared count for these routes during the shadow window (the loud direction,
  intended).
- Floors: differential (a replica pair compared) at least max(ceil(0.6 × sampled), 1);
  node (a node pair compared) at least min(100, items with a node pair); total compared on
  v2 pairs at least 200; probes at least 15 blocks compared and 50 queries to ours on them
  (`floor-probe`); golden at least 50 entries of the hour's slice compared, counted only on
  outcomes whose A is ours (`floor-golden`; compared entries top up the total). There is no
  acceptance path.
- Golden replay (D, `kda-compare golden replay`, after the probes within the same deadline):
  `golden_slice` entries (default 100; an integer below the floor of 50 is refused at config
  load) of the corpus in `golden_dir` (no default: unset, the family is off and v2 is
  INCONCLUSIVE), slot = the hour since the epoch, so the slices walk the whole corpus. Only
  ours' local targets are replayed: the A sides of the compare config's `[<ours>, "node"]`
  pairs, passed by name (`--rest-ours`, `--gql-ours`); with no such pair, or two for one API,
  nothing is replayed. A replay that does not run (that case, a nonzero exit, a missing
  binary) is INCONCLUSIVE with its own code, `golden-replay-error`, and the reason. A changed answer (`golden-diff`, `shape-diff`) is unexplained and FAILs
  v2; a corpus or golden-update manifest error (`golden-config`) is a config error and FAILs
  v2; ours' designed load shedding (`golden-shed`) is not compared. v1 does not read the
  golden family. Building and updating the corpus: docs/comparison.md, "Golden corpus".
- Golden-update builds: an entry of `compare/golden/manifest.toml` applies only when ours'
  `kdx_build_info` sha equals kda-compare's own sha from a clean tree. kda-compare's sha gets
  `-dirty` when its tree has uncommitted changes, kda-indexer's never does, so binaries built
  from a dirty tree never match: every corpus entry an update touches is then `golden-config`
  (FAIL) each hour it is replayed, never `match` or `allowlisted`, as when ours' `/metrics`
  cannot be read. Build both from one clean tree (`make build`, one deb).
- Node-forward probes (E1, `kda-compare probe-batch`, run after the replay within the same
  deadline): `probe_blocks` canonical blocks (default 32) drawn with a seed derived from the
  hour, one chain after another, at heights up to ours' tip and the node's lowest cut less
  `max(min_depth, 5)`, so nothing near the tip is probed, and never a chain's genesis height
  (0, and the graph-change height of chains 10-19: ours' REST hides genesis txs). Each draw
  reads the 32 heights at and below the drawn one from the node (headers on the cut's branch
  and their payloads with outputs, two reads: a range and a batch) and keeps one of its blocks
  with a user tx, chosen uniformly with the run's seed (so busy stretches are not
  under-sampled), else the drawn one (only 2-6% of mainnet blocks have a user tx; one block per
  draw spent the 400 reads on empty blocks and kept 12-19, around the floor of 15). The window
  saves round trips, not data: a run reads about 1,000-1,800 mostly coinbase-only payloads. A
  payload the batch leaves out only drops that block from the draw's choice; a failed read is
  `node-unreachable` for the draw. When two draws keep the same block, the second writes no
  line (logged on stderr); an
  empty block (no user tx) is kept for at most a quarter of the blocks, decided before ours is
  asked, so an empty block past that quota costs no query (`skip: "empty-quota"`) and every
  block ours answered for is reported. Ours is asked on every `[<ours>, "node"]` pair: REST
  `/txs/events?modulename=..&name=..&minheight=h&maxheight=h` per event name (rows of the
  block's chain) and `/txs/account/{a}?token=..&chain=c&minheight=h&maxheight=h` per transfer
  account (at most 40 REST queries per block, a seeded subset above that), GraphQL
  `block(hash)` with its `transactions` and `events`, every page (no `totalCount`: the pages
  prove the count). Ours must list exactly the node's rows: a missing, extra or different row
  (event params and Pact values compared by value, amounts by exact decimal value whatever
  their encoding; `1` and `1.0` are equal, so this is not a JSON type check) is `node-diff`
  and FAILs v2 as `unexplained` unless its re-check clears it. The re-check (`--recheck`, after
  `recheck_delay_s`) asks again exactly the queries that differed (`probe.differed`), on the
  differing pairs only, nothing capped: the block clears to timing only when it still has the
  same hash, each of those queries was asked (`probe.asked`) and answered in full, and each
  differing pair is now equal. Another pair matching never clears a diff. Ours failing
  (transport, a 5xx other than designed load shedding, a bare 503 included, GraphQL errors
  other than `LIMIT`) is `a-error` (`ours-error`). A pair is `match` only when every planned
  query answered in full; a pair where ours refused a query (4xx, 429, or a GraphQL answer
  whose every error has code `LIMIT`), shed it by design (the heavy-pool and in-flight 503s
  and the search-gate 504, told by their exact body texts, after one retry 1 s later), an answer did
  not end within 5 pages (`partial`), queries were capped, or the budget ran out is
  `node-unprovable`. Such blocks count as `incomplete`: not compared and not in the floor.
  `node-unreachable` (a node read failed) and `node-unprovable` (a payload the decoder cannot
  read) are not compared either. Heavy REST queries (event names with `_`, `%` or `\`) are
  paced 250 ms apart so the probe does not shed itself. A probe counts only on a pair whose A
  is ours. Read budget per run: `probe_max_node_reads` (default 400) node reads and
  `probe_max_queries` (default 800) queries to ours, all pairs together, on top of each
  target's rate cap and `node_max_rps`; a block reached with the node budget spent is skipped
  (`skip: "budget"`). The defaults aim at about 30 compared blocks in a normal hour, twice the
  floor of 15: most mainnet blocks are coinbase-only, so 24 of the 32 blocks need a user tx,
  about 120 blocks read at one in five non-empty (240 node reads, up to 200 blocks within
  budget); a non-empty block costs about 12 queries on a REST and a GraphQL pair, an empty
  one 4. The probes reach ours like the replay: from loopback or an `internal_clients` host,
  or their 503s raise v1's `5xx` (above). The family is `v2.families.probe` (`attempted`,
  `compared`, `not_compared`, `incomplete`, `queries`, `classes`, `skipped`, `error`), its
  failing blocks are in `v2.probe_examples` (with `lag` when ours' chain tip from the follow
  check is below the block: the diff is lag, still a FAIL), and the summary prints `v2 probes:
  <compared> of <attempted> block(s) compared, <incomplete> incomplete, <queries> queries to
  ours, ...`. Probe blocks are not sampled requests: they are not in `v2.classes`, but a
  compared block adds to the total compared. `probe_blocks = 0`, or no `compare_config`, turns
  them off, which leaves v2 INCONCLUSIVE (`floor-probe`, with the reason).

`v2.reasons` are `<code>: <text>`. Codes: FAIL `unexplained`, `ours-error`, `config-error`,
`replay-error`, `lag`, `hash`, `halted`, `follow-incomplete`, `served-lag`, `restart`, `5xx`,
`no-lines`; INCONCLUSIVE `dry-run`, `roles`, `unattributed`, `deadline`, `floor-differential`,
`floor-node`, `floor-total`, `peer-unavailable`, `floor-probe`, `floor-golden`,
`golden-replay-error`, `throttle-cover` (too many items, or a whole route, throttled by ours or answered with its node read still incomplete;
v1 gives the same reason as INCONCLUSIVE). The v2 part of the summary ends with one line
`v2=<status> unexplained=.. ours-error=.. config-error=.. unattributed=.. throttled=.. peer-error=..
peer-lagging=.. compared=<n>/<sampled> differential=<n>/<sampled> node=<n>/<with a node pair>
codes=<codes>`.

The v2 block is also written alone, with the hour and the v1 status, to
`<out_dir>/hourly-v2-<hour>.json` (mode 0640). The summary then compares v1 with v2 for this
hour and the 23 before it whose files are in `out_dir` (`v1_v2` in the report): `v1/v2 last
<n> hour(s): agree <a>, differ <d>, no v2 <x>`, and one line per hour where they differ.

### Gate: v1 or v2

`gate` in `hourly-check.toml` picks the verdict that sets `status`, `reasons`, the exit code
and the wrapper's line; any other value is a config error (exit 2):

- `gate = "v1"` (the default): v1, the stock-based verdict above, gates; v2 is the shadow.
- `gate = "v2"`: v2 gates; v1 is still computed as the shadow. The compare config then needs
  no stock pair (`chainweb_data`, `kda_txs`, `graphql_oracle`): with only ours, a peer host and
  the node, the hour passes on the replica pairs (node as referee), the node pairs, the probes
  and the golden slice. v1's floor counts node and replica items too, so v1 does not go
  INCONCLUSIVE just because stock is gone.

Either way the report carries `gate`, `v1` (`status`, `reasons`) and `v2`;
`hourly-v2-<hour>.json` carries `gate` and `v1_status`, and the `v1_v2` comparison reads v1
from `v1` (or from `status` in reports written before the key existed). Under `gate = "v2"`
the summary's first line ends with `gate v2 (v1 shadow <status>)` and lists v1's reasons as
`v1 shadow reason:`.

Cross-host rules under v2, unchanged by the switch: kda-compare clamps both hosts to their
common tip, so tip drift is bounded by height. An item equal only after the clamp dropped rows
(`replica-tip-skew`) or after a re-check at a stable tip (`replica-settled`) is timing: it
counts as compared and never fails. A peer that did not answer (`peer-error`, a replica
`b-error` or `oracle-fault`) or that lags the node (`peer-lagging`) is not compared, never a
difference against ours; enough of them (10% of the items with a replica pair) or a
differential floor missed makes the hour INCONCLUSIVE (`peer-unavailable`,
`floor-differential`). A difference the node settles fails and names the host
(`host-divergence:a` or `host-divergence:peer`); one it cannot settle is `node-undecided`.

Rollout:

1. Parallel day: keep `gate = "v1"` with the stock pairs and add the peer and node pairs
   (replica `[ours, peer]` for REST and GraphQL, `[ours, "node"]`), `golden_dir` and the
   probes. v2 runs as the shadow; read `v1/v2 last <n> hour(s)` in the summary (the `v1_v2`
   block) and adjudicate every hour where they differ.
2. Set `gate = "v2"`. The wrapper line now ends with `gate=v2` and quiet hours are no longer
   accepted.
3. Remove the `["gql", "oracle"]` pair and `[targets.oracle]`, later the `cwd` and `kdatxs`
   pairs and targets, from the compare config, and run `kda-compare --config <compare config> check-config`.

### The hourly wrapper

`kdx-hourly-wrap` (installed as `/usr/share/kda-indexer/compare/kdx-hourly-wrap`; the timer runs
`/usr/local/sbin/kdx-hourly-wrap`, which must be a symlink to it, never a copy: a copy keeps the old
wrapper after the next upgrade:
`ln -sfn /usr/share/kda-indexer/compare/kdx-hourly-wrap /usr/local/sbin/kdx-hourly-wrap`) runs `hourly_check.py` with the same arguments and appends
one line per run to `<out_dir>/hourly-verdicts.log`:
`<UTC time> rc=<exit code of the check> <PASS|FAIL|NOT-RUN|INCONCLUSIVE> [<note>] v2=<...>`, the
`v2=` part copied from this run's summary (`v2=NONE` when it printed none); it never changes
the exit code or the note. Exit codes 0, 1
and 2 pass through. Exit 3 becomes 0 and the line ends with `ACCEPTED (owner ruling 2026-11-28:
coverage floor only)` only when all of these hold:

- the one reason is the coverage floor, and nothing else is wrong: no `unexplained` or
  `ours-error`, every chain followed with a matching hash and not halted, no follow-check error,
  no restart;
- the deadline was not hit and `not_run` is 0;
- every family with sampled requests compared at least one of them, and something was compared.

Otherwise the exit stays 3 and the line ends with `INCONCLUSIVE NOT-ACCEPTED (<reasons>)`, for
example `graphql sampled 60 compared 0`, `deadline hit`, `not_run 12` or `nothing compared`
(a report without the `coverage` block is not accepted either). A floor failure for another
reason ends with `INCONCLUSIVE kept: not only the coverage floor`. So a quiet hour is accepted
only when every kind of traffic was checked: a GraphQL family with no pair (after the oracle is
removed) shows up as NOT-ACCEPTED, never as a pass.

With `gate = "v2"` in the hourly config there is no acceptance rule (design section 3.2: v2
tops up quiet hours with golden and probe items, so INCONCLUSIVE always means something was
unavailable and should alert): every exit 3 stays 3 with the note `INCONCLUSIVE kept: gate
v2, no acceptance rule`, and the line ends with ` gate=v2` after the `v2=` part. Under
`gate = "v1"` the line is unchanged.

## Golden capture

While the stock services still run, `kda-compare golden capture` records their answers to
requests whose answers can no longer change, so the set can be replayed against kda-indexer
after the stock services are gone. It only captures; `kda-compare golden classify` turns a
capture into the golden corpus, and the hourly check replays it (docs/comparison.md, "Golden
corpus").

```sh
kda-compare --config /etc/kda-indexer/compare-hourly.toml golden capture \
  --out <golden dir> --log <request log> --seeds <seeds file> \
  --ours-metrics http://127.0.0.1:<metrics port>/metrics --plan-only
```

Run it with `--plan-only` first, read `plan.jsonl` and `manifest.json`, then run the same
command again without `--plan-only` to capture. It uses the compare config's targets: the first
`kda_indexer_compat` against the first `chainweb_data` for REST, the first
`kda_indexer_graphql` against the first `graphql_oracle` for GraphQL (`--rest-ours`,
`--rest-stock`, `--gql-ours`, `--gql-stock` pick others). The config's `[node]` is only read
for its tip.

**Sources.** `--log` (repeatable) is the request log of `[api.request_log]`; its rotations
`<log>.1`, `<log>.2`, ... are read too, and lines marked `local` (the hourly check's own
replays) are skipped. `--corpus` (repeatable) is a `replay-import` TSV (`count`, `GET`, path)
or `replay-batch` JSON lines. `--seeds` adds the edge seeds (request keys as `/txs/tx`,
`/txs/txs` and GraphQL `transaction`; heights as one-height `blocksFromHeight`). A built-in
set of edge shapes is added unless `--no-edges`: an unknown but well-formed request key on
`/txs/tx`, `/txs/txs` and `transaction`, an unknown block hash on `block`, and a chain id that
does not exist on `blocksFromHeight`.

**Bound.** The capture bound is the lowest tip read (ours, chainweb-data and the GraphQL
indexer, each by its own API, and the node's lowest chain) less `--confirmations` (default
1,000), or `--bound-height`. The bound is fixed when the plan is written.

**Only allowlisted shapes go to stock.** Stock (chainweb-data and the stock GraphQL indexer)
runs some list and search queries as unbounded table scans that keep running after the client
gives up, so the capture sends stock only the shapes below, which it answers from an index.
Everything else is left out before the plan is written, whatever its height window:

| Shape | Accepted only when | Stock lookup |
|---|---|---|
| REST `/txs/tx?requestkey=K`, `/txs/txs?requestkey=K` | the query is exactly `requestkey=K`: one parameter, no repeat, no percent-encoding, K 43 base64url characters | request key |
| GraphQL `transaction(requestKey: K)` | the only argument; K a well-formed key (inline, from a variable or a default) | request key |
| GraphQL `block(hash: H)` | the only argument; H a well-formed hash | block hash |
| GraphQL `blocksFromHeight(startHeight, endHeight, chainIds[, first])` | both heights present, `1 <= startHeight <= endHeight <=` the capture bound, at most `--max-window` heights (`endHeight - startHeight + 1`, default and cap 20; edges `--edge-window`, default 1), `chainIds` an explicit list of 1 to 20 distinct chain ids, `first` 1 to 100 if given | block height and chain |

A GraphQL document must have one query operation (or `operationName`) and exactly one root
field; aliases do not change what is checked, and fragments are followed. The operation name
`IntrospectionQuery` is refused (stock skips its own cost check for it). The selection under
the root may only use fields read from the row already found or objects read by key or hash,
none of them with arguments, except `first` on the two connections of a transaction's result
(below). Breadth is limited after fragments are expanded: at most 96 selected fields in all
(the explorer's transaction page selects 77), counted after identical selections are merged.
The same response key naming the
same field twice under one parent is one selection, as GraphQL merges it (the `__typename` Apollo
adds to every fragment, or a union's members each selecting `data`). A second response key onto a
field already selected (an alias), or one key used for two fields, is refused, so aliases cannot
multiply a field (`signers` included):

| Under | Allowed fields |
|---|---|
| `Transaction` | `hash`, `id`, `cmd`, `result`, `sigs { sig }`, `orphanedTransactions { id hash }` |
| `cmd` | `networkId`, `nonce`, `meta { chainId creationTime gasLimit gasPrice sender ttl }`, `payload { code data pactId proof rollback step }`, `signers { address id orderIndex pubkey scheme clist { args name } }` |
| `result` | `badResult`, `goodResult`, `gas`, `height`, `logs`, `continuation`, `transactionId`, `status`, `eventCount`, `block`, `events(first)`, `transfers(first)` |
| `events(first)` | `totalCount`, `pageInfo`, `edges { cursor node { id name moduleName orderIndex parameterText parameters qualifiedName requestKey chainId height } }` |
| `transfers(first)` | `totalCount`, `pageInfo`, `edges { cursor node { id amount creationTime moduleHash moduleName orderIndex receiverAccount requestKey senderAccount tokenId chainId height blockHash crossChainTransfer } }` |
| `crossChainTransfer` | the transfer's leaves above, `block` (the `Block` leaves below, without `parent`), `transaction { hash id result { badResult goodResult gas logs continuation transactionId eventCount status } }` |
| `Block` | `hash`, `id`, `height`, `chainId`, `creationTime`, `difficulty`, `epoch`, `flags`, `nonce`, `payloadHash`, `weight`, `target`, `coinbase`, `canonical`, `parent` (not under `crossChainTransfer.block`) |
| `blocksFromHeight` | `edges { cursor node }`, `pageInfo { hasNextPage hasPreviousPage startCursor endCursor }` |

`first` is accepted only on `events` and `transfers` of a transaction's result: absent or null
(stock's own default page of 20) or an integer from 1 to 50 (what the explorer's transaction
page sends), inline or from a variable or the operation's default. Stock has no ceiling on `first`
(`LIMIT first + 1`), so 51 or more, 0, a
negative or a non-integer is refused, as are `last`, `after`, `before` and any other argument. The
same connection selected twice must resolve to the same `first`; an alias of it is refused, as
for every field. These connections hang only under `transaction(requestKey)`: they are not
reachable from `block`, `blocksFromHeight`, an orphan, the counterpart transaction or any
other root, and `Block.transactions`, `Block.events` and the root `events` and `transfers` stay
out. `crossChainTransfer` has no `crossChainTransfer`, `cmd`, `events` or `transfers` of its own.

Evidence for the newest entries (stock source, schema and resolvers; plain `EXPLAIN` on
production, every plan uses index scans and none a sequential scan, highest cost about 90). The
index scans do not by themselves bound the rows read: see the bounds on the event, transfer and
`crossChainTransfer` entries below:

- `cmd.signers`: the resolver calls `getSigners({ transactionId })`, which is `SELECT ... FROM
  "Signers" s JOIN "Transactions" t ON s."transactionId" = t.id WHERE t.id = $1`. Its production
  plan is a nested loop of an index scan on `Transactions_pkey` and one on
  `signers_transaction_id_idx` (cost 5.6, about 3 rows). `Signer` and `TransactionCapability`
  have no field resolver, so every field is a property of the row `getSigners` returned
  (`address`, `id`, `orderIndex`, `pubkey`, `scheme` and `clist { args name }`): nothing runs
  per field. `signerMetaValidator` shapes the rows in memory: `id` is a base64 of the request
  key and the order index, and `scheme` is a constant empty string. The leaf is named `pubkey` in
  the schema (the SQL column alias `publicKey` is not a field).
- `Block.canonical`: a plain column of the block row already loaded (`buildBlockOutput`), with no
  field resolver. It is allowed wherever a `Block` is reachable.
- `orphanedTransactions`, `sigs`, `eventCount`, `logs`, `continuation`: no resolver of their own;
  they are columns of the rows the `transaction(requestKey)` root query already reads
  (`transactions_requestkey_idx`, `Blocks_pkey`, `transactiondetails_transactionid_idx`: three
  index scans, cost 8.5). Only `id` and `hash` of an orphan are allowed, so no per-orphan
  `cmd` or `result` resolver runs.
- `... on TransactionMempoolInfo { status }`: stock's union resolver always returns
  `TransactionResult`, so the fragment never applies and runs nothing.
- `result.events(first)`: `Events` joined to `Transactions` and `Blocks` by transaction id, with
  `LIMIT first + 1`. Plan: `Transactions_pkey`, `Blocks_pkey`, `events_transactionid_idx`
  (cost 74). The rows read are bounded by that one transaction's own event count, not by
  `first`: stock reads and sorts all of the transaction's events, and only then applies the
  `LIMIT`. `totalCount` is `Transactions.num_events` by `Transactions_pkey`. The event leaves are
  built in memory (`qualifiedName` is `module.name`, `parameterText` is the JSON of `params`);
  `Event.block` and `Event.transaction` have resolvers and stay out.
- `result.transfers(first)`: `Transfers` joined by transaction id with `LIMIT first + 1`. Plan:
  `Transactions_pkey`, `Blocks_pkey`, `transfers_transactionid_idx` (cost 74). As for events, the
  rows read are bounded by that transaction's own transfer count, not by `first`: stock reads and
  sorts all of its transfers, then applies the `LIMIT`. `totalCount` is a
  count of one transaction's transfers: `Transactions_pkey` and `transfers_transactionid_idx`
  (cost 54). The transfer leaves are built in memory.
- `crossChainTransfer`: runs only for a page row with an empty sender or receiver (otherwise null,
  no query), once per such row, so at most 50 per request. Plan:
  `transactiondetails_transactionid_idx` for the pact id, then `transactiondetails_pactid_idx`, `transfers_transactionid_idx`,
  `Transactions_pkey`, `Blocks_pkey` (cost 58). The query has no `LIMIT` and stock takes the
  first row: the rows read are the transfers of every transaction that shares the pact id,
  normally 2 (a defpact's init and its continuation steps). Each such row costs three
  statements in all (this lookup, then its `block` and its `transaction` below), so 150 for a
  page of 50; with the fixed reads the worst allowed request is about 161 statements, every one
  an index scan.
  Its `block` is a `Blocks` read by hash
  (`blocks_hash_idx`, one row, the lookup of the `block(hash)` root) and its `transaction` a
  read by `Transfers_pkey`, `Transactions_pkey`, `Blocks_pkey` and `transactiondetails_transactionid_idx` (cost 11); the
  `result` leaves are columns of that row. The block here is leaves only: its `parent` has a
  resolver of its own and is refused, so a page of 50 cannot multiply it.

`__typename` is allowed anywhere. Not allowed under a root: every other connection
(`Block.transactions`, `Block.events`, the connections above under any parent but a pinned
transaction's own result), the `block` and `transaction` of a page's event or transfer node,
anything read now (`balance`, accounts), and
the two block fields stock resolves with a call to its node for every block: `minerAccount` (a
Pact `/local`) and `powHash` (an HTTP fetch without a timeout).

Left out, with the reason recorded (`<family>: <why>`, counted in the manifest with up to three
examples each): every other REST route (account histories, events, searches, `/txs/recent`,
`/stats`, ...); the GraphQL roots `events`, `transactions`, `transfers`, `search`, the
account and balance roots, `lastBlockHeight` and the other tip-relative roots; cursors
(`next`, `after`, `before`), `minimumDepth`, an empty or malformed key or hash, a height of 0,
an inverted or open height range, a repeated parameter or argument, an extra parameter or
argument, several root fields, mutations and subscriptions. The genesis height of a seed is
left out too (stock reads a height of 0 as no bound).

A request key or block hash can name a tx or block newer than the bound. Ours is asked first;
when ours' answer holds a `height` or `blockHeight` above the bound, the item goes to
`immature.jsonl` and stock is not asked. When ours' answer holds no height at all (a "not
found" for a key that is still pending, a selection with no height field such as
`transaction(requestKey) { hash }`), the gate could not decide: the item is captured with
`maturity: "unverified"` (otherwise `"height-checked"`), and `last_seen_ms` (the newest request
log time, unix ms, of the merged lines) says how old the request is. Such an answer can still
change when the tx is mined; T8 should drop an unverified "not found" seen within the tx TTL or
check it against the node.

**Dedup and pick.** Requests are merged by normalised request (query parameters sorted;
GraphQL whitespace collapsed, variables with keys sorted); counts add up. The logs are merged
while they are read, so memory depends on the number of unique requests, not on the size of the
logs; the filter then runs on unique requests only. The pick is stratified: families (REST
route, GraphQL root fields) take turns, and inside a family its shapes (parameter names;
GraphQL document and variable names) take turns, one item per turn, so every shape gets an
item before any shape gets a second. `--per-shape` (default 300) and `--max-items` (default
30,000) cap it; both are applied when the plan is made, so pass `--max-items` (and
`--per-shape`) to the `--plan-only` run, whose `plan.jsonl` is then the one to check.
`--plan-only` prints, per family, the items selected, the candidates on the
allowlist, and the ones left out by reason (also in `manifest.json` under
`plan.filter.per_family`).

**Rates.** Every target has its own rate and one request in flight: `--rps-ours` (default 5,
compat and GraphQL each), `--rps-cwd` (1), `--rps-oracle` (1); `--concurrency` (4) items are in
progress at once. The oracle is never asked faster than 1 request a second: a higher
`--rps-oracle` is lowered to the cap (and to the config's `rate_rps` for it, when that is
lower), and the manifest's `targets.graphql.rps_stock` is the rate used. The capture does not
take `hourly.lock`, so while the hourly check runs the stock targets see both loads; see the
run below.

**Failures, pauses and the stop on a stock timeout.** An answer with a transport error, a
timeout, status 429 or 5xx on either side is not a capture: the attempt goes to `retry.jsonl`,
the item is not done, and a rerun asks again (stock is not asked when ours failed). After 3
failed attempts the last answers are kept as a record marked `persistent_failure`. A timeout
on stock, or a 502 or 504 from stock, is final at once (`persistent_failure` and
`stock_timeout` on the first attempt, no `retry.jsonl` line): the query it started most likely
keeps running on the stock side, and asking again would start another. The first stock timeout
or 502/503/504 also stops the whole run: nothing more is sent to stock, items in progress stay
to do, the stock target is paused (chainweb-data 60 s, the stock GraphQL indexer 120 s), and the
manifest says `partial` with `runs[].stopped_on: "stock-timeout"` and `stop_detail` (which
target, timeout, status or transport error). Any other transport error on a stock target that
is not a failed connection (a reset, a connection closed before the answer) is treated as a
timeout, because the request may have reached stock: it is final, stops the run and is never
sent again (the harness does not retry a failed send to a stock target either). A 503 stops
the run but its item stays retryable; a 429, a refused connection or another 5xx is retried on
a later run. The tip refresher sends nothing to a stock target that is halted or paused: it
skips such a target before taking its gate (so it does not queue behind a request sleeping out a
pause), then takes the gate, as a request does, and checks the halt and the pause again under
it, so a request ahead of the read that times out or sets a pause is seen. A stock tip read that
fails (a timeout, a 502, 503 or 504, a transport error after the connection) is noted like a
failed request: it halts the run or pauses the target. Any target is also paused for
120 s, doubling to 15 minutes, after 3 failures in a row (the run mode's oracle pause), and after
`--max-consecutive-failures` (10) failures in a row on one target the run stops with status
`partial`. Status is `complete` only when the whole plan is done and nothing is left to retry
(`retry_pending` 0 in the manifest).

**Output** in `--out`, all files mode 0640 (they hold request paths, variables and answers;
keep the directory outside the repository and copy it to the other hosts as it is):

- `plan.jsonl`: the picked items in pick order (`id`, `family`, `shape`, `source`, `count`,
  `request`, `pins`; plans from older builds may also hold `original` and `caveats`).
- `families/<family>.jsonl`: one record per captured item: the plan fields, `bound_height`,
  `confirmations`, `ours_build` (read again with every tip refresh), `tips` (every target's tip
  at that time, refreshed every five minutes), `last_seen_ms`, `maturity`, `heights_visible`
  (an answer holds a height, so T8 can see an ignored bound), `stock_over_bound`, `attempt` and
  `persistent_failure` on a record that took several attempts, `stock_timeout` when stock
  timed out or answered 502/504, and `ours` and `stock`, each with `target`, `t` (unix ms),
  `ms`, `status`, the kept `headers`, the raw `body` (text, or `{"base64": ...}`),
  `body_sha256` and `max_height`, or `error` when the request failed.
- `immature.jsonl`: items whose answer on ours was newer than the bound (ours only).
- `pruned.jsonl`: plan lines dropped by `golden prune`, with the reason.
- `retry.jsonl`: failed attempts (see above), kept for the log of what went wrong; they are
  not records.
- `manifest.json`: format, status (`planned`, `running`, `partial`, `complete`), network, the
  harness sha, ours' build sha (`--ours-metrics`, from `kdx_build_info`), the bound, the tips
  at plan time and at the end, the sources, the filter's counts, the pick per family, the
  capture window, every run's counts and errors, and every file's lines, bytes and sha256.

Running the same command again on the same `--out` resumes: it keeps the plan and its bound
and skips the ids already written (a line cut by a kill is dropped when the run starts, and
its item is captured again). If the last run in the manifest stopped on `stock-timeout`, the
resume is refused, with the time left, until its pause (120 s for the stock GraphQL indexer,
60 s for chainweb-data, counted from that run's `ended_ms`) has passed; it sends nothing
meanwhile, and there is no option to skip the wait. Check stock's health before the rerun. A new
`--out` does not wait: after a stop, wait out the pause by hand before starting a slice in a new
directory, and do the same after a run that was killed (it writes no stop). The directories are
created mode 0750. To plan again, use a new `--out`.

**Resuming a directory planned by an older build (`golden prune`).** A plan written before
the allowlist can hold requests that are not on it, and `golden capture` refuses to resume it
("run `kda-compare golden prune`"), as it does when `retry.jsonl` records a stock timeout for
an item still to do. Prune sends nothing, needs no config, and must not run while a capture
runs in the directory:

```sh
kda-compare golden prune --out <golden dir> --dry-run   # what would go, by reason
kda-compare golden prune --out <golden dir>             # drop it, then resume the capture
```

It drops, from `plan.jsonl` and `retry.jsonl`, the items not yet captured that are not on the
allowlist or whose stock side already timed out (a `retry.jsonl` line with a stock timeout,
502 or 504), judged against the plan's own bound, and every `retry.jsonl` line that records a
stock timeout. Items that already have a record (`families/`, `immature.jsonl`) and their plan
lines stay, and so do all records. The dropped plan lines are appended to `pruned.jsonl` with
the reason, and the manifest gets a `prunes` entry and status `partial`. Pass the same
`--max-window` and `--edge-window` as the capture. Prefer a fresh `--out` over resuming an old
directory. SIGINT or SIGTERM stops the capture and writes the manifest as `partial`.

### Running it on a production host

The capture shares the host with kda-indexer and the stock chainweb-data database, and it does
not take `hourly.lock`. Run it on one host only and copy `--out` to the others as it is. The
paths, user and ports below are placeholders. Run it in a low-traffic hour, in small slices,
and check stock's health between slices.

1. **A fresh `--out`** (for example `<golden dir>/run-2`). Do not resume a directory from an
   older build; keep it as an archive. If one must be resumed, run `golden prune --dry-run`,
   then `golden prune`, first.
2. **A compare config without a chainweb-data target** (`<compare config gql-only>`: a copy of
   the compare config with the `chainweb_data` target and its pair removed). Use it for every
   run below, so REST items have no pair and are left out; the GraphQL slices run as usual.
   Enable REST (the full config) only after the indexes on chainweb-data's `transactions` and
   `events` tables are confirmed to lead with `requestkey` (`\d transactions`, `\d events`
   with read-only access, or the chainweb-data source), and then start again at slice A with a
   small `--max-items` (for example 20).
3. **Plan only, and check the plan before anything is sent.** It sends only the tip reads:

   ```sh
   sudo install -d -m 0750 -o <service user> -g <service user> <golden dir>/run-2
   df -h <golden dir>; ls -l <request log dir>   # disk, and log size against MemoryMax below

   sudo systemd-run --unit=kdx-golden-plan --uid=<service user> --gid=<service user> \
     -p MemoryMax=4G -p CPUWeight=20 -p IOWeight=20 -p Nice=10 \
     /usr/bin/kda-compare --config <compare config gql-only> golden capture \
     --out <golden dir>/run-2 --log <request log> --seeds <seeds file> \
     --ours-metrics http://127.0.0.1:<metrics port>/metrics \
     --max-window 20 --edge-window 1 --max-items <n> --plan-only
   ```

   Read the per-family printout (selected, allowlisted, excluded by reason) and
   `manifest.json` (`plan.filter.per_family`, `excluded_examples`, the bound against the tips).
   Then check `plan.jsonl` offline; each of these must print nothing:

   ```sh
   jq -r '.family' plan.jsonl | sort -u | grep -vE '^(rest-txs?|gql-(transaction|block|blocksFromHeight))$'
   jq -r '.request.path // empty' plan.jsonl | grep -vE '^/txs/txs?\?requestkey=[A-Za-z0-9_-]{43}$'
   jq -r 'select(.request.query) | .request.query' plan.jsonl | grep -E 'events|transfers|transactions *[({]|signers|minimumDepth|after:|before:|last:|minerAccount|powHash|totalCount|IntrospectionQuery'
   ```

4. **Rates**: `--concurrency 1 --rps-oracle 0.2 --rps-cwd 0.5 --rps-ours 2
   --max-consecutive-failures 1`. The first stock timeout or 502/503/504 stops the run anyway.
5. **Slices**, each a fresh `--out` and a small `--max-items` (the pick is stratified, so a
   prefix covers every family), each started when no hourly run is in progress
   (`flock -n <hourly out_dir>/hourly.lock true` succeeds, for example about 12 minutes past
   the hour), with a new `--unit` name:
   - A. Pinned only: `--seeds <seeds file> --no-edges`, no logs, `--max-items 50`.
   - B. Edges only: no logs, no seeds, `--max-items 40`.
   - C. Logs: `--max-items 100`, then 500, then the full run, each only after the slices before
     it came out clean.
6. **Between slices, and every ~5 minutes during one** (stop the capture with
   `systemctl stop <unit>` on any hit; SIGTERM writes a `partial` manifest):
   - the stock GraphQL indexer answers `{ lastBlockHeight }` in under 2 s and keeps advancing;
     chainweb-data answers `/txs/recent` in under 2 s;
   - with database access, no `pg_stat_activity` row with `state = 'active'` older than 30 s
     from the harness (cancelling one is an owner decision);
   - `grep -l '"stock_timeout":true' <out>/families/*.jsonl` prints nothing, no stock `ms`
     above 10 s (`jq 'select(.stock.ms > 10000)'`), and `runs[].stopped_on` is empty.
   On any hit, leave stock alone until the checks are clean, then find the shape that caused
   it and keep it out before going on. After a `stopped_on: stock-timeout`, wait at least the
   pause above and until the checks have been clean for 5 minutes; a rerun of the same `--out`
   is refused until the pause has passed, and a new slice should not repeat the shape.

The full run takes roughly 8 to 9 hours per 30,000 items at 0.5 r/s on the oracle, so at
0.2 r/s plan with a smaller `--max-items`. Disk is typically 1 to 3 GB; the ceiling is
`max_items` x 2 x the body cap (8 MiB), plus `retry.jsonl`, which keeps up to 3 failed attempts
per item (each with ours' body; error bodies are small in practice), so check `df` first. If
the log rotations together are larger than the memory limit, the plan step can hit `MemoryMax`: raise it or plan from fewer
logs.

## `/stats` freshness

The compat `/stats` (and GraphQL `networkInfo`) never counts on the request. A background task
started with the server recounts the user transactions, starting each count 2 minutes after the
previous one ended (counts never overlap), and stops with it: an in-progress count is abandoned
on shutdown, so the exit does not wait for the walk. Otherwise a count runs to completion,
however long it takes. A request answers the last count with `X-Count-Age: <seconds>`
since that count started (the snapshot the count read), so the header stays under the 2 minute
interval plus one count time when refreshes succeed and grows when they do not. There is no age after which the count is
refused.

- A refresh that takes over 60 s logs one `stats: count refresh was slow` WARN with its
  duration when it ends; the age grows meanwhile and requests keep the last count. A refresh
  that fails keeps the last count and logs one `stats: count refresh failed` WARN per 10
  minutes. A repeated slow WARN means cold pages: check the disk and the `read_threads` load.
  A request that finds the count older than 6 minutes (3 intervals) logs one
  `stats: the count is stale` WARN per 10 minutes: a count is stuck or failing.
- Right after a start there is no count yet. A request waits up to the API deadline, then
  answers `503` with `Retry-After: 5`; GraphQL `networkInfo` answers the same error at once.
  Both clear when the first count finishes, which takes as long as one walk of the hot window.
  A failed first count is retried after 5 s (later counts after 2 minutes).
- The transaction count in a `/stats` answer can be up to the refresh interval plus one count
  behind the store (`X-Count-Age` measures from the start of that count); the supply is computed
  per request.

## Swagger UI (`/docs`)

The native and compat listeners serve Swagger UI at `/docs`, with the OpenAPI documents of both
APIs at `/docs/openapi.json` and `/docs/openapi-compat.json`. Everything is embedded in the
binary (no CDN, nothing fetched at runtime) and read-only. `[api] docs_enabled = false` turns it
off: `/docs` and every file under it answer 404 (a restart is needed). The admin listener
(`/healthz`, `/readyz`, `/metrics`) and the GraphQL listener never serve it. Behind a load
balancer, route `/docs` the way you route the listener's other paths, or leave it unrouted so the
public name does not expose it; the native listener is internal by rule. The page costs about
2 MB of response bytes on the first load (cached for a day by the browser) and counts against the
per-client rate limit like any request. The embedded UI is swagger-ui-dist 5.34.1 (Apache-2.0,
see `THIRD_PARTY_NOTICES`).

## Metrics and alerts

`/metrics` on the admin port (OpenMetrics text); the same families are written to the
node_exporter textfile when `metrics.textfile` is set (see [install.md](install.md)).

| Metric | Labels |
|---|---|
| `kdx_build_info` | version, git sha, network |
| `kdx_node_tip_height`, `kdx_indexed_tip_height`, `kdx_chain_lag_blocks` | chain |
| `kdx_chain_halted` | chain |
| `kdx_frozen_frontier_height` | |
| `kdx_ingest_blocks_total`, `kdx_ingest_txs_total` | mode (backfill, tail) |
| `kdx_stage_duration_seconds` | stage |
| `kdx_backfill_blocks_per_second`, `kdx_backfill_next_height`, `kdx_backfill_end_height` | |
| `kdx_reorgs_total`, `kdx_reorg_depth` | chain |
| `kdx_node_requests_total`, `kdx_node_request_seconds` | endpoint, status |
| `kdx_hot_store_bytes`, `kdx_segment_bytes` | kind |
| `kdx_segment_optional_missing_total` | file (sndr, kf): a file `range.toml` lists is missing at range open |
| `kdx_key_filter_untrusted_total` | none: a `kf.fil` failed its checks at open; the range is probed without it |
| `kdx_key_filter_bytes` | none: key filter memory of the newest segment view |
| `kdx_sender_index_ready` | none: 1 when sender lists read the `sndr` postings (every range has `sndr.pst`, hot `sndr_hot = 1`), 0 while they use the old scan; `[graphql] sender_index = false` forces the old scan whatever this shows |
| `kdx_disk_free_bytes` | |
| `kdx_mdbx_commit_seconds` | |
| `kdx_http_requests_total`, `kdx_http_request_seconds` | api, route, status |
| `kdx_request_log_lines_total` | result (written, dropped, dropped_bytes, error): `[api.request_log]` lines; `dropped` = the queue had `queue` lines, `dropped_bytes` = the line would have taken the queue over `queue_mb`, `error` = the write failed |
| `kdx_freezer_runs_total`, `kdx_freezer_seconds` | op (freeze, merge) |
| `kdx_read_view_seconds` | phase (open, held) |
| `kdx_merkle_blocks_total` | result (verified, mismatch_legacy, mismatch) |
| `kdx_chain_counters_unpriced_total` | mode (backfill, tail): user txs added to `countersOfEachChain` with 0 gas because their `gasPrice` did not parse |
| `kdx_fill_failures_total`, `kdx_fill_failed`, `kdx_fill_timeouts_total` | fill (prices, dex, token_chains): failed attempts of a one-off fill (retried with backoff), 1 while the last attempt failed, attempts stopped by the 24 h per-attempt timeout |
| `kdx_balance_receivers_pass`, `kdx_balance_receivers_pass_failed` | rules (d1, d3): 1 while a balances receivers pass walks; 1 while the last attempt of that pass failed and it retries a minute later, 0 after an attempt succeeds |
| `kdx_dex_ranked_neighbors_capped_total` | price searches that ranked only the oldest 1,024 pairs of a token with more |

Alerts to set up in your own alerting:

- chain lag above 20 blocks for 5 minutes on any chain (`kdx_chain_lag_blocks`);
- any `kdx_chain_halted` equal to 1 (see "Halted chains" above);
- `kdx_balance_receivers_pass_failed` equal to 1 for 15 minutes (a receivers pass keeps
  failing; the log line `balances: receivers pass failed` has the error);
- any increase of `kdx_merkle_blocks_total` with `result` other than `verified`
  (`mismatch_legacy` or `mismatch`: every era must verify);
- any increase of `kdx_chain_counters_unpriced_total` (`totalGasUsedInKda` is then short of
  stock's by those txs' gas; see "Per-chain counters");
- `kdx_disk_free_bytes` below 15% of the volume;
- a reorg deeper than 50 (`kdx_reorg_depth`);
- the comparison harness reporting unexplained differences over an hour;
- the unit restarting (`NRestarts` or a `systemd` failed-unit alert): the watchdog restarts a
  hung process and logs which component was silent.

- A `serve` fixes its table list when it opens the store: one started before a newer build's `run`
  created the additive tables (balances, keys, tokens, NFTs) keeps answering them as empty.
  Restart `serve` (on replicas too) after the first `run` start of any release that adds a
  table.

## Snapshots and replicas

`kda-indexer snapshot --out DIR` writes a consistent copy of a data dir. It only reads the
source, does not take the data dir lock and can run beside the live `run` (and beside the
freezer and merges); it holds the swap locks (`segments.swap.lock`, `search.swap.lock`) only
while it places files. The copy is a data dir: `serve --data-dir DIR` answers on it, and `run`
on it resumes the tail from the checkpoints it holds.

```sh
sudo install -d -o kda-indexer -g kda-indexer -m 0750 /opt/coins/data/kadena/kda-indexer/mainnet01.replica
sudo -u kda-indexer kda-indexer --config /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml \
    snapshot --out /opt/coins/data/kadena/kda-indexer/mainnet01.replica [--copy]
```

- Run it as the service user (`sudo -u kda-indexer`), the owner of the data dir. The volume
  root is owned by root (see [install.md](install.md)), so that user cannot create `DIR`
  there: root creates the empty `DIR` owned by `kda-indexer` first (the `install -d` line),
  and does nothing else. The command refuses to run as root on a data dir root does not own,
  before it opens or creates anything: as root it would read and write, by path, in a tree
  the service user controls. Run it as root only on a data dir whose whole tree root owns:
  as root it also refuses when `segments/`, `hot/`, `search/`, or `DIR` if it exists (even
  empty), is not root-owned, and names each such path.
- Every file the manifest (or `search/meta.json`) lists must be a regular file. A symbolic
  link at a listed file's name, or anything else that is not a regular file, makes the
  command fail: with `--copy` the file is opened with `O_NOFOLLOW` and checked on the open
  descriptor, and the copy is created with `O_CREAT | O_EXCL | O_NOFOLLOW`; without `--copy`
  the hard link is made without following a symlink and must be the file checked before it.
  The swap lock files are opened with `O_NOFOLLOW` too: a symlink at `segments.swap.lock` or
  `search.swap.lock` is never followed and makes the command fail (without the lock a swap
  already in progress could pair files from both sides); remove it as the data dir's owner
  and run again. Any other failure to open a lock file (a read-only data dir where it cannot
  be created) is logged as a warning and the snapshot runs without that lock. Only the
  symlink form is closed this way: a race that remains (a directory planted at the lock
  path, or the lock file renamed away) needs write access as the service user, so it crosses
  no privilege boundary, and `segments check` on restore catches a mixed set. Directories
  above a listed file (`segments/`, `search/`, a `rebuild.<S>/` of a pending swap) are opened
  as their paths resolve. The manifest's `network` must be a plain name (`A-Z a-z 0-9 . _ -`,
  no leading `.`, no `..`, at most 64 characters), so a listed name never points outside
  `segments/`.

- `DIR` must not exist or be empty, and must not lie inside the source data dir. Without
  `--copy` it must be on the same filesystem as the source: the segment files are
  **hard-linked** (they are immutable), so the snapshot costs almost no extra space until a
  merge replaces files in the source. With `--copy` they are copied and `fsync`ed.
- Order: the command begins a fresh read transaction on the hot store, reads
  `segments/manifest.json`, checks that the transaction sees every dictionary name the
  manifest's segments refer to, writes a **compacted** copy of the hot store from that
  transaction into `DIR/hot` and closes the transaction, then links every file the manifest
  names and writes the manifest bytes. If the name check fails (a backfill range or a freeze
  committed between the two reads), the transaction and the manifest are taken again after a
  one-second pause (up to 30 reads, then the command fails and asks to retry). If a merge
  removes a step file before it is linked, the transaction, the manifest and the hot copy are
  taken again and the missing links are redone (up to five reads). Files of an earlier read
  that the final manifest no longer names are removed.
- A refused `--out` (inside the data dir, not empty) creates nothing; after any later failure
  the command removes what it created, so the same `--out` can be used again.
- `search/` (when the source has one) comes last: its `manifest.json` and tantivy's
  `meta.json` are read once and the files of the segments `meta.json` lists are linked (or
  copied); a file a commit or merge removed first restarts this step (up to five reads).
  The copy's tail stage re-reads from the copied `built_through_height`.
- Never copied: `etl/`, `LOCK`, `merkle-unverified.jsonl`, `search.new/`, `search.lock`.
- `DIR/SNAPSHOT.json` records the format versions, network, frozen frontier, `next_txnum`, the
  tail checkpoint per chain, the manifest's blake3, the binary version and the creation time
  (no paths).
- The read transaction stays open for the hot copy only (minutes on a large store), not for
  the segment links or copies, so the source writer cannot recycle the pages that transaction
  still sees for that long. Do not start a snapshot when the volume is short of free space;
  run the checks of "Before any big write" first.

A local replica:

```sh
sudo install -d -o kda-indexer -g kda-indexer -m 0750 /opt/coins/data/kadena/kda-indexer/replica
sudo -u kda-indexer kda-indexer --config .../mainnet01.toml snapshot --out /opt/coins/data/kadena/kda-indexer/replica
sudo -u kda-indexer kda-indexer --config .../replica.toml segments check
sudo -u kda-indexer kda-indexer --config .../replica.toml serve   # replica.toml: data_dir of the snapshot, own api.* ports
```

Restoring a data dir (a snapshot, a copy on another host, a backup put back) always runs
`segments check` on it before its first `serve` or `run`. The check verifies the manifest and
the size and blake3 of every file each `range.toml` lists, so a copy that lost a file in
transit, or paired the old and new files of a range that was swapped while it was taken, is
refused before it answers anything. Start the service only when it passes.

Snapshots taken by older builds (before the snapshot fix for optional files) lack the optional files of every range that
has them (`*.sndr.pst`, the sender postings, and `*.kf.fil`, the block-hash and request-key
filters): the snapshot placed them and then deleted them again. `segments check` on such a copy
fails on those files. Take a new snapshot with a fixed binary, or keep the copy and rebuild the
files there with `segments add-index` (see above), then run `segments check` again. A host
already restored from such a snapshot serves sender lists by the slow fallback until then.

To seed another host, take a hard-linked snapshot on the source volume (no `--copy`: on the
same volume `--copy` writes a second full copy of every segment file there; keep it for
another local filesystem), then
`rsync -aH SNAPSHOT_DIR/ other-host:/opt/coins/data/kadena/kda-indexer/mainnet01/` (`-H` keeps
the hard links that exist inside the copy). See "A second host from a snapshot" in
[install.md](install.md). A `run` on the copy catches up from the snapshot's checkpoints: it
follows the node block by block and resolves duplicate hot rows below the frozen frontier at
start, as after a crash during a freeze. A snapshot that is older than the node's history is
not a problem; one that is older than the tail can follow quickly is just slower to catch up.

## Code search index

`run` keeps `search/` itself: when `search/manifest.json` is missing and backfill
is done it builds the index in the background (status line `search rebuild d/n`), then its
tail stage adds the body of every new exec tx it has not indexed yet, committing every
`[search] commit_secs`. `serve` only reads it. Search failures are logged and retried after
a minute; they never stop ingest.

```sh
kda-indexer -c /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml search rebuild --dry-run
kda-indexer -c /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml search rebuild [--mode full|fallback]
kda-indexer -c /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml search query 'coin.transfer'
```

- `--dry-run` measures the exact number of distinct bodies (census), samples 1% of them per
  range (average length, module share), builds a trial index of the first 1,000,000 bodies
  (`--trial-docs`) in `search.dryrun/` (removed afterwards) and prints the projected size and
  the decision `mode = "auto"` would take: `full` when the projection is at most 40 GB, else
  `fallback` with the smallest `fallback_min_len` whose projection is at most 30 GB. On
  mainnet the full index is well above 40 GB, so `auto` (the default) picks `fallback` there;
  an explicit `mode = "full"` overrides the limit. Set `[search] mode` and `fallback_min_len`
  from it.
- Size on mainnet: production runs `mode = "full"` (since 26 November 2026), and its index was
  <!--m:disk-part-search-->105.3 GB<!--/m--> on 30 November 2026, out of a <!--m:disk-total-vs-cwd-->234.4 GB<!--/m--> data
  directory. The fallback index was <!--m:disk-part-search-fallback-->11.97 GB<!--/m--> on 17 November 2026, for a
  data directory of 140.2 GB then; choosing `fallback` saves about 93 GB (105.3 − 11.97; the
  two were measured 13 days apart). Full mode indexes every distinct exec body, so while the
  index is current every pattern with a 3-character run is answered from it. Fallback leaves
  out bodies shorter than `fallback_min_len` that are not modules or interfaces, so for a
  pattern shorter than that threshold the index hits are marked as possibly incomplete
  (`X-Search-Truncated: true`, `partial: true`; see [api.md](api.md)). Size details are in
  [comparison.md](comparison.md#disk).
- Trade-off between the modes: `full` indexes every contract body, which on mainnet is about
  105 GB and needs about the same again in free space during a `search rebuild`, and it
  gives complete results for short patterns. `fallback` saves about 93 GB but leaves out what
  `index_covers` excludes. `auto` would choose `fallback` on mainnet, because its projection
  exceeds 40 GB. The production hosts run `full` by explicit config.
- A rebuild writes a complete second index in `search.new/` before the swap, so it needs free
  space for one more copy of the index: about 105 GB on mainnet in full mode. That applies to
  the periodic rebuild below too.
- `search rebuild` is read-only on `hot/` and `segments/`, so it can run beside the service
  (as the service user, `nice -n 19 ionice -c3` on a busy host). It holds
  `segments.swap.lock` shared while it runs, so a `rebuild-range` waits for it (see
  "Rebuilding a range or step"). It writes `search.new/`, then
  swaps it in; the running `run` notices the new `built_at` and reopens. One rebuild at a
  time (`search.lock`). It is a big write: run "Before any big write" first.
- `[search] build_threads` and `heap_mb` set the rebuild's threads and tantivy writer heap;
  the tail stage uses one thread and 64 MB.
- Periodic rebuild: `run` rebuilds the index in-process when it is `rebuild_days` old or when
  readers' upper expansion window (tip − `rebuilt_through_height` in `search/manifest.json`)
  reaches `rebuild_window_heights`, whichever comes first (defaults 7 days, 30,000 heights;
  checked every 10 minutes, at most one attempt an hour). It keeps the live index's mode
  (or an explicit `mode = "full"` / `fallback` with `fallback_min_len`) and the configured
  threads and heap, so plan for the rebuild's memory beside the service. The tail stage keeps
  serving the live index meanwhile; the swap and every stage commit take
  `search.swap.lock`, so they never interleave. `periodic_rebuild = false` turns it off
  (then run `search rebuild` by hand when hits get slow).
- Alert when `kdx_search_built_through_height` trails the tip by more than 20 heights for 15
  minutes (a failing or backed-off tail stage; its errors are in the log). Meanwhile compat
  `/txs/search?search=` serves the index hits with `X-Search-Truncated: true` (the bounded
  scan only when there is none) and native `/search/code` answers `partial: true` (`kdx_search_rejected_total{reason="lag"}` counts it).
- Deleting `search/` and restarting the service rebuilds it in the background; nothing else
  depends on it.

## Balances

`run` keeps the balance tables itself: when `Meta balances_seeded` is
absent and backfill is done it runs the seed, then a reconciler reads every dirty row from the
node's `/local` and writes the balance, guard and key rows. `serve` only reads them. Turn it off
with `[balances] enabled = false`.

- **Seed** (no node calls): marks every known `(account, module, chain)` dirty: both sides of
  every `TRANSFER` (`xfer` postings) on each chain they touch, and every account seen in any
  event (`acct` postings) for `coin` on each chain it touches. It walks the hot tail, then the
  segments, and writes 100,000 rows per commit with a resume cursor, so a restart continues
  where it stopped. Mainnet: roughly 1–2M rows.
- **Reconcile**: up to 256 dirty rows per batch (`local_batch_keys` × 80, at most 1,024, once
  reads are batched; see *Faster drain* below), chosen fresh for every batch: tail marks first
  (`coin` first, then at most `[balances] module_share` keys per other module, round-robin),
  the seed backlog (`BalanceSeed`, `coin` first, then the other modules round-robin) only
  behind them. `module_share` shares the slots fairly; it does not shrink a batch: in the seed
  backlog, room left after the fair pass is topped up from the rest of the window (the first
  16 × batch keys), so a window of one module still fills the batch. Through a node client of its
  own at `[balances] local_rps` calls per second (default 50) with `local_concurrency` in
  flight (default 8). Each call is
  `(map (lambda (a) (try {"account": a, "absent": true} ({module}.details a))) (read-msg "as"))` with up to
  `[balances] local_batch_keys` accounts of one module on one chain in the request data
  (default 25), or `({module}.details (read-msg "a"))` for one account, gas limit 150,000;
  keyset references are resolved with `describe-keyset`.
  Mainnet first pass: about 6–12 h at 50/s; everything else runs meanwhile.
- **Marks**: every tail block marks the balances it may change (`TRANSFER` sides, every account
  of its events for `coin`), and a reorg's undo marks the unwound blocks' rows again. A row
  that is dirty is served with `stale: true` until it is re-read.
- **Branch check**: an answer clears a row's mark only when it was read on the block the
  indexer holds at that height: the answer's `metaData.prevBlockHash` must equal the stored
  header's hash at its `as_of`. Right after a quick reorg flip-and-back the node can still
  answer from the orphan's state at the same height; such an answer (or one read above the
  indexer's tail) is stored flagged unverified (served `stale: true`) and the row stays queued
  at the back. When the indexer holds another header at that height (a definite other
  branch) and already has a row, that row (balance, guard, public-key index) is kept and only
  flagged unverified. Such answers count as `result="other_branch"` (in addition to `ok`).
  When every answer of a batch was off-branch, the reconciler waits 2 s before the next
  batch; it never stops re-reading. It logs a WARN when answers carry no
  `metaData.prevBlockHash` (at most once a minute: a node or Pact change makes every row
  unverifiable), and when off-branch answers are more than half of at least 50 `ok` answers
  in a 60 s window (node off our cut, a balancer in front of several nodes, or a lagging
  tail). An "absent" answer carries no block metadata and cannot be checked: a row the
  node reports absent from an orphan's state is stored as absent until the account's next
  posting on that chain or `reconcile-balances --all`.
  NFT rows (`get-balance`, `NftDirty`) get the same check: an off-branch answer keeps the
  mark (served `stale: true`) and does not replace a row already held. The NFT holding guards
  and token info (`NftDetails`, GraphQL only) are still checked by height alone:
  they are re-read whenever the balance row's `as_of` moves, and rarely differ between
  sibling blocks.
- **Errors**: a node error (timeout, connection, HTTP status) keeps the row dirty and moves it
  to the back of the queue: its mark moves up to the tail height, and while the mark is still
  the one the failed read wrote it is left out of the batch's tip share (see *Batch order*
  below), so it waits behind the older backlog instead of being re-read every batch (an
  off-branch answer is treated the same, without a retry count). The reconciler backs off (up to 60 s) only when node errors are at
  least half of a batch, and a row that fails 5 times in a row is parked (`result="parked"`,
  mark dropped until its next tail mark). It never becomes a zero balance. A Pact failure (for
  example a token module without a `details` function) drops the mark it read (a newer mark
  survives) and keeps any stored row, flagged unverified (served `stale: true`), with no
  back-off. An unusable answer (not JSON, too large, no decimal balance) does not drop the
  mark at once: it is logged (`balances: details answer unusable; key kept dirty`), counted
  (`result="invalid"`); a tail mark keeps its place so the same key is read again, and a
  seed mark becomes a tail mark at the back of the queue (out of the tip share). After 5 in a row the key is parked
  like a node error and listed (`parked_invalid` in `--status`, at most 100,000 keys);
  `reconcile-balances --all` puts the listed keys back in the queue. Unusable answers count
  as module failures: a module none of whose keys answers usably in 3 batches in a row is
  marked not fungible, like one whose calls fail, so a hostile `details` cannot hold batch
  slots. A batch of only unusable answers pauses the next one for 30 s (the pause also covers
  a proxy answering HTML with status 200, which is not a node error and gets no back-off).
  Balance text is accepted up to 1,024 bytes: Pact decimals carry up to 255 places, so a
  full-precision balance (for example `free.wiza`, about 260 bytes) is stored exactly. A module name that fails the safety
  check is skipped without a call. A node outage parks nothing: retry counts only run in
  batches that do not back off.
- **Trust**: a guard adds the account to `/keys/{pk}/accounts` only for `coin` and for a module
  whose `describe-module` lists `fungible-v2` on that chain (checked once per module and chain
  through `/local`, re-checked every `[balances] recheck_hours`, default 24). Any other module's
  balances are stored and served, but its guard indexes no key, and its keyset references are
  not resolved.
- **By-key listing**: `GET /keys/{pk}/accounts` lists only the modules in
  `[balances] key_modules` (default `["coin"]`; each entry must be `name` or
  `namespace.name`). A confirmed `fungible-v2` module still only proves the interface: its
  `details` can report any balance under any key. Another module's rows are listed only when
  a client asks with `?token=<module>`, and only on chains where that module is a confirmed
  `fungible-v2`. Each row carries `trusted` (the module is in `key_modules`). Adding a module
  to `key_modules` takes a restart of `serve`/`run`; the stored rows do not change.
- **Not fungible**: a module whose `details` calls all fail in 3 batches in a row is marked
  not fungible: the tail stops marking it, its dirty rows are dropped without a call
  (`result="not_fungible"`) and `/tokens` hides it until the re-check `recheck_hours` later.
- **Caps**: an untrusted module gets at most `[balances] module_rows` rows (default 1,000,000;
  then the tail marks no new key of it) and an account at most `account_rows` untrusted rows
  (default 1,000); `coin` rows are always kept (`result="capped"`). A confirmed `fungible-v2`
  module other than `coin` is not counted against an account's cap but has its own row cap,
  `fungible_module_rows` (default 1,262,460: 10x the largest mainnet token, `free.finux` with
  126,246 rows in Nov 2026), since anyone can deploy one. `--status` shows both caps,
  `largest_module_rows` and `capped_modules`; a module at its cap is logged at WARN. As with
  `module_rows`, the capped flag is sticky: raising the cap later does not resume the module
  (no command clears the flag yet).
- **Guard limits**: a `details` guard or `describe-keyset` answer over 4096 bytes of JSON is
  stored as null (the balance row is still written) and counted in `--status`
  `guards_capped`. A keyset of more than 64 keys, or with a key over 256 bytes, gives no
  `KeyAccounts` rows (WebAuthn keys reach 191 bytes on mainnet).
- **Marks off**: with `[balances] enabled = false` the tail writes no marks. Each chain keeps a
  watermark of the last block applied with marks; when the tail applies a block past it
  (balances were off, or an older binary ran on the store) the reconciler re-runs the seed, so
  rows changed meanwhile are re-read (a full pass behind the tail marks).

```sh
kda-indexer -c /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml reconcile-balances --status
kda-indexer -c /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml reconcile-balances --seed --dry-run
# service stopped (both take the data dir lock):
kda-indexer -c /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml reconcile-balances --seed
kda-indexer -c /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml reconcile-balances --all
```

- `--status`: dirty rows, balance/absent/guard/key/token counts, seed state (`seeded_height`,
  `seed_in_progress`), keys parked for unusable answers (`parked_invalid`), the reconciler's
  rate (`rate_per_s`, rows per second inside a batch; `wall_rate_per_s`, rows per second of wall
  time since the reconciler loop started, waits and the work between batches included), ETA
  and heartbeat age. `eta_secs` is the dirty count divided by `wall_rate_per_s` (absent until
  the loop has reported one). Read-only; runs beside the service.
- `--seed`: runs (or resumes) the seed walk now; the next `run` reconciles what it marked.
- `--all`: marks every stored balance row dirty, so the next `run` re-reads them all, and
  re-queues the keys parked for unusable answers (`parked_invalid_requeued`).
- `--nft-fill` (service stopped): runs the NFT history fill again (below), then drains the
  marks it made with `get-balance`. `--status` also prints `nft_rows`, `nft_dirty_rows` and
  `nft_filled_height`.

#### Faster drain: batched reads and read nodes

After a fresh mainnet reindex `BalanceDirty` holds about 10.4M rows. One `details` call a key
at the 50/s cap drains about 38 rows/s, about 3 days. Two settings shorten that:

- **Batched reads** (`local_batch_keys`, 1..=100, default 25): the distinct keys of one module
  on one chain go `local_batch_keys` at a time into
  `(map (lambda (a) (try {"account": a, "absent": true} ({module}.details a))) (read-msg "as"))`.
  A key listed twice in a batch is asked once. All entries of an answer were read at the same
  block, so each key gets the answer's height and `prevBlockHash` and the branch check below,
  exactly as a single answer. Plain `map` would fail the whole call on the first account with
  no row (about 4% of keys on mainnet); `try` turns that entry into the marker
  `{"account": a, "absent": true}` instead. `try` catches any recoverable error, so a marker is
  never taken as absent, for any module: that key is read again alone on `node.url`, and that
  read decides absent or failure exactly as before (about one extra call per batch). A present
  entry counts only when it names the account asked for and has a decimal balance; any other
  entry (a module whose `details` does not echo `account`) reads that key alone. A failed call
  (a module with no `details`, out of gas, a too-large answer) reads the batch's keys one by
  one. Rows, marks and the key index end up exactly as with single reads. `1` turns batching
  off. Measured on mainnet (chain 0): 1 key 19–23 ms, 25 keys 20–21 ms (gas 390, 5.8 KB), 49
  keys 25 ms.
- **Batch size and the write transaction**: a reconcile batch is `local_batch_keys` × 80 rows,
  clamped to 256..=1,024 (1,024 at the default 25). The whole batch is written in one hot-store
  write transaction after its slowest call returns. A larger batch means fewer commits but a
  longer writer hold (rows, guards, key index and marks for every key), which the tail and the
  receivers pass wait behind, and tip marks (the tip share of the batch) wait for the whole
  round. Watch `kdx_balance_reconcile_seconds` and the tail's lag when raising
  `local_batch_keys`.
- **Refill window** (`refill_window_batches`, 1..=32, default 8): picking a batch walks all of
  `BalanceDirty` (seconds on a 10M-row backlog, whatever the batch size), so one walk takes
  keys for this many batches at once. Each batch of the window keeps its own write
  transaction, bookkeeping and backoff, and clears only the exact mark it read, so a key the
  tail marks again meanwhile is read again later. The window is taken again once used up or
  5 s old (counted from the end of its walk). The walk takes the window's batches' tip
  shares, and every batch of the window takes its own: at most 25% tip keys (the newest marks
  of each chain), the rest from the old backlog, oldest first, as with a walk per batch. The
  next window's walk runs while the window's last batch reads, and leaves that batch's keys
  out. A tip mark made just after a walk passed its key is picked up by the next window's
  walk, so it waits at most about that walk, 5 s, the next walk or the batch it overlaps
  (the longer of the two) and the batch that reads it: a few seconds past 5 s on a large
  backlog. A mark that changes while its window is in use costs one more read at most, never
  a wrong row (each batch clears only the exact mark it read). 1 walks the table before every
  batch (the behaviour before windows). Batched `details` calls go to the `local_urls` nodes other than
  `node.url` while one is up (one with a free slot first): `node.url`'s `local_rps` is the
  budget of the reads only it decides, and one absent key costs one call there, so with about
  12% absent keys the drain tops out near `local_rps` / 0.12 keys a second (about 400). Two
  exceptions keep a node a few blocks behind (within the 10-block lag limit, so still up) from
  holding fresh marks back: the tip share's batched calls are spread over every node,
  `node.url` included, and a key a batched answer read below its mark is read once more
  alone on another node (`node.url` included). The INFO line
  `balances: reconcile` shows `refill_secs` (the last walk) and `window_left`, and its `st`
  carries `phases`, the last batch's seconds per phase; `kdx_balance_batch_phase_seconds{phase}`
  has them all: `refill`, `prep`, `fungible`, `reads_batched` (until the last chunk's batched
  answer), `reads_rereads` (keys read alone after it: `try` markers and absent answers asked
  of `node.url`, at most `local_rps` a second), `txn_wait`, `branch`, `write`, `clear`,
  `commit` and `after`.
- **Read nodes** (`local_urls`, at most 8): the `details` reads are spread round robin over
  these chainweb service APIs, each with its own `local_rps` (≤ 50) and `local_concurrency`
  caps, so N nodes give N times the budget, and up to N × `local_concurrency` `/local` calls
  are in flight at once (each node sees at most its own `local_concurrency`). Empty (the
  default) means `node.url` alone; list `node.url` too to keep reading from it (it then shares
  the reconciler's client). A call goes to a node that is up and has a free concurrency slot,
  round robin. A node is skipped for 30 s (WARN `balances: read node skipped for a while`)
  when it gives a transport or HTTP error or answers from a tip more than 10 blocks below our
  tail on that chain (the read is sent to the next node), answers from more than 10 blocks
  above our tail (we hold no header there to check it against: the key is read again later),
  or, for a node other than `node.url`, gives a Pact failure (it may not know a module deployed
  after its tip: the key is read on `node.url`). With every node down the one back first is
  tried. The fungible checks, keyset reads, NFT rows, key listing and discovery stay on
  `node.url`.
- **Trust**: every read node is trusted for state exactly like `node.url`. The branch check
  binds only the block an answer claims (its height and `prevBlockHash` against our stored
  header); `/local` has no state proof, so a node that lies about a balance under a real block
  hash is not caught. List only nodes you run.
- **Forks and lag across nodes**: every answer, whichever node gave it, goes through the same
  branch check against our own store (the stored header hash at the answer's height). A node
  on another fork gives `other_branch`: the row we hold is kept (only flagged unverified) and
  the key is read again later, never stored as verified. An answer from an older block than the
  verified row we hold (a node a few blocks behind) never replaces it: the row stays and the
  key is read again later. What a node other than `node.url` cannot decide is asked again of
  `node.url`: an absent answer (it carries no block metadata), a Pact failure and an unusable
  answer. Absent rows, dropped marks and the not-fungible verdict are therefore exactly the
  single-node reconciler's.
- **Expected rate**: with 25 keys a call (about as fast as one key on mainnet), one node at 50 calls/s reads up to about 1,250 keys/s
  where the queue is mostly `coin` (fewer where a module has few dirty keys per chain in a
  batch); three nodes triple the call budget. Watch the node's CPU and `/local` latency
  (`kdx_balance_reconcile_seconds`) when raising either setting.

```toml
[balances]
local_rps = 50
local_concurrency = 8
local_batch_keys = 25
refill_window_batches = 8
# node.url first; the others are extra chainweb nodes reachable from this host.
local_urls = [
  "http://127.0.0.1:1848",
  "http://<read-node-1>:1848",
  "http://<read-node-2>:1848",
]
```

Metrics, labelled `node` = `n0`, `n1`, … in `local_urls` order (never the URL; the start-up
log line `balances: details reads spread over the read nodes` names the primary):

- `kdx_balance_local_node_calls{node,result}`: calls per node, `result` = ok | absent | error |
  invalid | node_error | lagging | ahead;
- `kdx_balance_local_node_keys{node}`: keys answered per node; `rate()` of it is the node's
  rows/s;
- `kdx_balance_local_node_up{node}`: 1 while the node is in use, 0 while it is skipped.

Before raising `local_batch_keys` above 25, check on the node that a full batch stays well
under the 150,000 gas limit and the 1 MiB answer cap (`node.max_body_bytes`): send the batched
form for 100 real `k:` accounts to `/local` and read `gas` and the body size from the answer.
A batch that runs out of gas is not wrong, only slow (it falls back to single reads).
Raising it does not grow a reconcile batch past 1,024 rows.

#### Receivers pass

Before coin v3 some KDA credits named the receiver in no event, so no posting marks its row.
After the seed, once per store (`Meta balances_seed_receivers`), the receivers pass walks every
stored user tx below the network's coin v3 height and marks `(receiver, coin, chain)` dirty:
below the Pact events fork, every account-like string in `exec.data` and every string literal
in `exec.code`; at any height, the receiver of a `coin.transfer-crosschain` finish. A key that
already has a `Balances` row is skipped (the tail keeps it correct). Fork heights are per
network; a network this build has no heights for uses mainnet01's and logs a warning.

- **It runs beside the reconcile loop**, in the service's receivers task (the receivers pass, then the token receivers pass, then
  both again an hour after the round ended; a pass postponed because the store is not ready
  or has no coin module yet also waits that full hour). The loop starts right after the
  posting seed, so dirty rows are reconciled while the pass walks the segments (minutes to a
  few hours on mainnet); the rows it marks are read as the loop reaches them. Before this
  change the pass ran inline and held every `Balances` and `KeyAccounts` write until it
  ended. Its progress is logged every 1M txs, and the gauge
  `kdx_balance_receivers_pass{rules="d1"}` is 1 while it walks.
- **Batch order while the passes mark.** The two passes mark rows at the credit's historic
  height, and the loop takes coin marks oldest first, so a large pass backlog would hold the
  tip back. Each batch therefore reserves a quarter of its slots for the newest tail marks of
  each chain (round-robin over chains; coin marks fill it first, the other modules take the
  room coin leaves, within their share): a miner's or a recent receiver's coin row is read
  within a batch or two. A row marked again after a node error, an off-branch answer or an
  unusable seed answer is not a fresh tip mark and stays out of this share until a newer
  mark replaces it. The other
  three quarters go to the oldest coin marks, then the other modules round-robin; tail marks
  of tokens outside the tip share, and the seed backlog, wait until the older coin backlog
  drains. Watch `kdx_balance_dirty_rows` fall, against the pass report's `dirty_inserted`.
- The pass and the loop may touch the same row in either order: a row the loop read at or
  above the credit's height is skipped, and a mark the pass writes after the loop read the
  old one survives the loop's compare-and-clear, so the row is read again. The final value is
  exact either way. A failed pass is logged (`balances: receivers pass failed`) and retried a
  minute later from its cursor; it does not stop the loop, and a receivers-pass failure does not keep the token receivers pass
  from running in the same round (separate cursors). While the last attempt failed,
  `kdx_balance_receivers_pass_failed{rules="d1|d3"}` is 1 (0 after an attempt succeeds);
  alert on it staying 1, since the walk gauge alone reads 0 between attempts.
- Count it first, read-only (no lock, beside the service):
  `reconcile-balances --seed --dry-run` prints `candidates`, `new_accounts`, `skipped_existing`
  and `dirty_inserted` (rows it would mark). The posting seed does not run.
- Then run it at a quiet hour (the service runs it by itself), or with the service stopped:
  `reconcile-balances --seed`.
- It refuses a store with no tail yet or an incomplete backfill (the service postpones it to the
  hourly recheck).
- `errors` must be 0. Each unreadable tx is logged with block height, chain and request key;
  `--seed` exits non-zero when any was found and `--status` prints `seed_receivers_errors`
  (with `seed_receivers_height` and `seed_receivers_in_progress`).
- To force a rerun, delete Meta `balances_seed_receivers`.

<a id="token-receivers-pass-d3"></a>

#### Token receivers pass

Some credits name the receiver in no TRANSFER event, for coin and for tokens alike, so no
posting marks its row. Since fix round 1 the **tail marks them itself**, in the block's txn,
with the same rules as the pass (one shared extraction, `kdx_decode::receivers::d3_candidates`
then `d3_filter`): each row is marked at the tx's height through the postings' mark path, with
no verified-row skip, and a reorg's undo marks it again like an undone posting. The tail keeps
the per-tx caps below and allows one emitter at most 1,024 rows per block; more are dropped and
counted (counter `d3_tail_dropped`), and the block is applied regardless. The tail interns no
names: decode interns the event accounts (postings), a cross-chain defpact's module and account,
and the modules a tx may put forward as tokens, so backfill and tail build the same dictionary.
A row whose account or module is still unknown (for example a string of an `exec`) is left to
the hourly pass, which interns it.

The token receivers pass marks the same rows for stored history, with its own flag
(`Meta balances_seed_token_receivers`), cursor and error count, and the same mechanics as the receivers pass
(resumable, `stop` polled per chunk, refused until the backfill is complete and the tail has
started, run beside the reconcile loop in the same receivers task right after the receivers pass). It walks
every stored height, not only those below coin v3. On a fresh store that first walk takes
hours; the loop reconciles meanwhile, the newest tail marks of each chain (miners included)
in each batch's tip share and the rest after the older coin marks (see *Batch order* above),
and `kdx_balance_receivers_pass{rules="d3"}` is 1 while it walks (`--status`:
`seed_token_receivers_in_progress`). A restart resumes it from its cursor; no reindex. The
first pass stores the tokens queued for a history walk when it started
(`Meta balances_seed_token_receivers_start`) and clears only their queue entries at its end: a
token tracked while it ran (by the pass itself, the tail or a confirmed discovery) was walked
only from the cursor of a resumed attempt, so it keeps its entry and the history walk covers
it from height 0. Each row is marked at the
height of the latest tx that names it, like a posting; a verified `Balances` row is skipped only
when it was read at or above that height (`as_of`), so a row read before the credit is re-read.
After the first walk it is pending again whenever the tail grew, and the service's hourly
recheck walks only the new heights (a safety net now that the tail marks). Candidates:

- an injected early miner account (a dictionary name holding a `"`, mainnet 2020): the
  accounts its coinbase really credited, as coin rows on that block's chain only;
- a cross-chain defpact of any module, matched on the defpact's own name (never a suffix):
  `<module>.transfer-crosschain (sender receiver guard target-chain amount)`, whose step 1
  credits `args[1]` and step 0 debits `args[0]`; and the Hyperlane bridge tokens'
  (`n_e595….kb-*`) `<module>.transfer-create-to-crosschain (receiver guard amount
  target-chain)`, whose step 1 credits `args[0]` (step 0 runs inside the mailbox's `handle` and
  debits nobody). Tokens emit no TRANSFER for either. The bridge tokens' other
  credits are covered by the rules below: `handle` emits `RECEIVED_TRANSFER_REMOTE` (an event
  of a tracked token), and `transfer`/`transfer-create` emit TRANSFER;
- an `exec` below the events fork: the receivers pass's strings plus every string of `result.data`, for coin
  and for each tracked token the code calls; from the events fork on, the same strings for a
  tracked token the code calls only when the tx has no event of that token. A tx that deploys
  a module (`(module <name> ..)` after `(namespace ..)`, a literal or `(read-msg 'k)`) counts
  as calling that module, since its init runs unqualified: its code literals without
  whitespace (a `ROOT` or genesis account) are candidates for that module only, up to 512 per
  tx; calls into other modules in the same tx keep the normal cap of 64;
- a tracked token named anywhere in the code, with no event of that token in the tx,
  for example `(n_e595….mailbox.dispatch n_e595….kb-USDC 1 "<remote recipient>" 97.84)`
  burns `meta.sender`'s kb-USDC through the token's `transfer-remote` and emits nothing of
  kb-USDC. The tx's `meta.sender` is a candidate for every such token on that chain. A name is
  a dotted reference (`ns.module`) anywhere in code, including a `let` binding, a dead
  `if false` branch or a `[..]` list, or the module of a qualified call (`ns.module.fn`);
  strings, `'symbols` and comments never are. Over-marking costs one read; a missed debit
  serves a wrong balance. When the token is passed directly to a qualified call of another
  module, that call's account-like string arguments are candidates too (for a bridge dispatch
  that includes the remote EVM recipient, a harmless zero row). At most 8 tracked tokens
  (counted after the tracked-token filter, so untracked names cannot use them up) and 16 rows
  per tx, every sender row first, charged to the sender like other exec rows. Each dropped
  token and row is counted once (`d3_modref_capped` in the tail's counters, `modref_capped` in
  the pass's dropped report, with one warning per pass and a debug log per tx);
- an event of a tracked token that is not a well-formed TRANSFER (`WRAP`, `UNWRAP`, `MINT`,
  ...): its string params, for that token;
- an event param holding a `fungible-v2` module reference: the event's string params, for the
  referenced module, when the event's module is that module, a module of the same governed
  namespace (not `free` or `user`), or a tracked token naming another tracked token.

Token discovery: a cross-chain defpact's module, and a modref named by its own module or a
module of the same governed namespace (`kaddex.skdx` is only ever minted by
`kaddex.alchemist`, so no TRANSFER ever made it a token), are put forward as tokens, at most 4
per tx, 16 per tail block, and per pass 8,192 with at most 4 per namespace (anyone can create
`n_` namespaces; a flood of them must not crowd out a real token). A plain object renders exactly
like a modref, so a name is only queued (`Meta balances_d3_discover/<ns>/<chain>/<module>`, at
most 4 per namespace and 16,384 in all). In the open namespaces (`free`, `user`) the quota is
per module, so junk modules there cannot starve a real one. A discovery dropped at any quota is
counted (`d3_discover_dropped`) and kept in `Meta balances_d3_discover_pending/<chain>/<module>`
(at most 1,000,000; beyond that only counted, `d3_discover_lost`); the next pass re-queues these
first, so nothing is lost for good. Each re-queue scans from after the last pending key it
scanned (`Meta balances_d3_discover_pending_from`) and wraps around, so entries the queue keeps
refusing cannot hold back the rest. A discovered name longer than 256 bytes is dropped and
counted (`d3_discover_too_long`, and `discovered_too_long` in the pass's dropped report): it
could never be an MDBX key, and real module names are far shorter. The reconciler checks 4 queued names per
round with `describe-module` on that chain; a module that lists `fungible-v2` becomes a tracked
token, anything else is dropped. Note: a namespace whose user guard lets anyone deploy behaves
like `free`; add it to `OPEN_NAMESPACES` if one is found.

History of newly tracked tokens: when a module gets a `Tokens` row (first TRANSFER in the
tail, a confirmed discovery, or a reconciler check) whose first height is below the token receivers pass's done
height, it is queued in `Meta balances_d3_rewalk/<ModuleId>`: a credit below that height may
predate its tracking. A token first seen at or above the done height is covered by the tail
marks and the next pass, so it queues no walk. The walk reads the token receivers rules for the queued tokens
only over heights `[0, done)`. In the service it runs in slices of 50,000 txs, one per
reconcile round, so tail marks, NFT steps and dirty rows keep flowing; each slice commits its
marks with the walk's cursor (`Meta balances_d3_rewalk_walk`: done height, tokens, next TxNum
or hot key, budget counters), so a restart resumes there. A new walk starts at most once a day
(`balances_d3_rewalk_at`); tokens queued during a walk wait for the next one. The CLI walks to
the end on every run.

To re-mark and re-walk given tokens now (for example after a fix to the token receivers rules or to the
reconciler, when their rows were missed), stop the service and run:

```
kda-indexer reconcile-balances --rewalk free.wiza,kaddex.skdx
```

It takes the data dir lock and, for the listed modules only: marks every row their `xfer`
postings name (`coin`: also its `acct` postings), as the seed does, without touching the seed's
own state; queues each in `Meta balances_d3_rewalk/<ModuleId>`; and deletes
`balances_d3_rewalk_at`, so the service starts the walk at its next history slice instead of a
day after the last one. A walk in progress is restarted from height 0 with its own tokens and the
new ones together (its tokens stay queued until a walk ends). It prints `posting_rows_marked`,
`rewalk_queued`, `walk_in_progress_restarted` and `rewalk_pending`. An unknown module name is
an error and writes nothing. `coin` queues only its history walk, and marks no posting holders
(that would mark every coin holder; use `--seed` or `--all`). Its walk begins at the events
fork (1,138,000 on mainnet) and marks the accounts `coin.create-account` created (a token receivers
rule, zero rows): run `kda-indexer reconcile-balances --rewalk coin` once on a store whose token receivers pass
predates that rule. Stop the service first: the command takes the data dir lock and fails
(writing nothing) while the service holds it. The sequence is stop the service, run
`reconcile-balances --rewalk coin`, start the service. On mainnet it walks about 357 M of the 371 M frozen txs, about 50 min at
the measured 100 to 120 k tx/s, plus one `/local` read per created row it finds. Running it again marks nothing new but restarts a walk in progress from 0 again (about
14 h on mainnet). Start the service again; it reconciles the marks and runs the walk
(`--status` shows `d3_rewalk_pending`). Only tracked tokens are walked; an untracked name is
queued and silently skipped by the walk, so check `/tokens` or `--status` first.

Modules whose name fails the `/local` module check (for example a non-ASCII name that
Pact 5 cannot parse) are never marked, queued or tracked: the node API cannot read them.
Likewise `lago.kwUSDC`, `lago.USD2` and `lago.kwBTC` (chains 0–2): the live modules
are empty stubs with no `get-balance`, so the 489 funded rows left in their old `token-table`
cannot be read by any node API and are excluded from balances. GraphQL and the native API
serve no row for these modules, where the stock GraphQL indexer may list one (in the replay of real production traffic, November 2026,
it listed `lago.kwUSDC` at 0); the 23 non-ASCII rows that replay's balance recheck met are treated the
same way.

After a change to these rules, rows the old rules missed in history stay missing until they are
marked again: the tail and the hourly pass only see new blocks. Re-mark them with `--rewalk`
for the affected tokens (below). For the bridge-token rules above that is every tracked `n_e595….kb-*` module.

Only successful txs give candidates. The injected-miner rule reads the block's miner data of
coinbases below the coinbase injection fix (mainnet 121,452), on that block's chain only.
Rows from events and from an exec's token calls are capped per tx: each event may add at most
64 rows of its own (an event that yields no row funds no other event), and a tx's events at
most 512 (a batch tx such as a kaddex staking-migration WRAP tx credits 45 accounts in one tx);
an exec gives at most 64 (plus 512 code literals for a module the tx deploys; events are
taken first). Amount params (`{"decimal": ..}`,
`{"int": ..}`, plain number strings) are never candidates. Then per pass a budget of distinct rows per tracked token (2,000,000,
`KDX_D3_MAX_EVENT_CANDIDATES` for the CLI; a repeated row costs nothing), one shared bucket for
all untracked emitters (2,000,000) and a global ceiling (20,000,000). Rows from an `exec`'s token
calls are charged to the tx's sender (100,000 per sender, 2,000,000 per pass), never to the
called token, so junk calls cannot spend a token's budget; the tail keys its per-block cap the
same way. Over a budget the excess is
dropped and counted for that token or bucket only, and the pass completes and advances for
everyone: `--status` shows `seed_token_receivers_dropped` (`tokens`: drops per token,
`untracked`, `ceiling`, `exec_sender`, `exec_ceiling`, `discovered`, `discovered_namespace`). A genuine token with drops needs a rerun with a raised
budget (delete the flag first). The budget counters persist with the cursor, so a resumed pass
does not grant a token its budget twice.

`reconcile-balances --seed` runs the receivers pass and then the token receivers pass. `--seed --dry-run` opens the store read-only
and prints both reports, `receivers` and `token_receivers`; `dirty_inserted` is the number of
node reads the pass would cause. `--status` shows `seed_token_receivers_height`,
`seed_token_receivers_in_progress`, `seed_token_receivers_errors`, `d3_discover_queued`,
`d3_discover_pending` and `d3_rewalk_pending`. To force a rerun, delete `Meta balances_seed_token_receivers`.

The service runs the first pass by itself in its receivers task (about 2.4 h on mainnet),
beside the reconcile loop, which does not wait for it. Running it by hand with the service
stopped (`reconcile-balances --seed`) is still possible.
After the repair, the verify scan must show 0 missing rows, including indirect token credits
with no event of the token after the events fork (another module crediting it).

#### Key listing of tracked tokens (rows no tx names)

Some funded token rows are named in no transaction, so no receivers-pass rule can find them: a row a
token writes in its own `init` code under a name that is only a literal of the module (for
example a `ROOT` treasury account), or a row written under a name built at run time with no
event (a fee account built from a user guard, a pool account with a hashed name). The node
lists them: `/local` allows `(keys <module>.<table>)` on any module's table, at a flat 40,000
gas whatever the table size (measured on mainnet01).

**Node impact.** A `keys` read runs on the node, not in the indexer, and the node does not stop
it when the client gives up. While it runs it can block that chain's cut: on mainnet01 one
`keys` of `free.crankk01.crankk01-token-table` stood the node's chain 0 still for about 14
minutes (the node logged `Timeout while processing cut`), and every wallet using that node
saw a frozen chain. Run the listing against a node that is not serving wallets, or keep
`balances.keylist_skip` current with every module whose table is known to be huge. After an
upgrade from a build before the park (a010087), the stored per-chain failure does not say
whether it was a timeout (it keeps only the failure count and the retry time), so such a chain
is read once more at its retry and parked if that times out; list its module in
`balances.keylist_skip` to stop that read.

With the reconciler in seed mode, a task of its own (beside the reconcile loop, so a slow read
never holds up dirty rows, NFTs or history slices) lists every tracked token other than `coin`,
skipping not-fungible verdicts and tokens at their row cap. One step is one (token, chain): a
`describe-module` read for the code, then one `keys` read per ledger table (a `deftable` whose
`defschema` has a top-level `balance` field, at most 4). Each read is sent once, with a 90 s
timeout (no retry inside the node client). At most one step per second, inside the shared
`/local` limits (`balances.local_rps`, `balances.local_concurrency`: a hung read holds one
slot). With `balances.local_concurrency = 1` the listing is off (WARN at start): a read would hold the only slot and the reconcile would wait for it. A token never listed comes first, so a newly tracked token (token discovery or a first
posting) is listed within about 10 minutes plus the queue ahead of it; after that each token
is listed again every 7 days. A first sweep takes about 20 steps per token, so about 20 s per
token (about 6 h for 1,000 tokens, estimate) when every read is quick.

Skip list: `balances.keylist_skip` (default `["free.crankk01"]`) names modules the listing never
reads: no `describe-module` and no `keys`, on any chain, so a skipped module costs no budget and
leaves no stored state. Why: the node itself blocks its cut while it answers a `keys` of a huge
table. `free.crankk01.crankk01-token-table` held chain 0 for about 14 minutes per read on
mainnet01 (Nov 2026), and the node cannot be told to stop. Parking a (token, chain) after the
first timeout does not help a production node, because that first read already freezes its
chain, so a module known to be huge is skipped up front. Setting `keylist_skip` replaces the
default (keep `free.crankk01` in it). `reconcile-balances --status` shows `keylist_skipped`
(`count`, `modules`). A skipped token's keys that no tx names are not found by the listing; the
rest of the balance work (postings, token history walk, reconcile) covers it as before.

Only keys we hold nothing for (no `Balances` row, no dirty or seed mark) are marked, through
the postings' mark path, at the height the node read; the reconcile then reads them like any
dirty row. Names are interned only for keys that will be marked, and new keys of a module stop
at the room left under its row cap (`fungible_module_rows` for confirmed `fungible-v2`
modules, `module_rows` otherwise), counting its rows and the marks of the sweep's earlier
chains that the reconcile has not read yet. A chain where the module is not deployed, where its
table was never created, or whose module code has no ledger table (for example a ledger field
not named `balance`, a known gap), lists nothing and is looked at again at the next sweep.

Fail-closed, per (token, chain): a listing over 150,000 keys, an unusable answer or a refused
`keys` read marks nothing for that chain. It
is logged (`balances: key listing failed`, with module, chain, reason and the retry pause),
and only that chain is listed again: after 1 hour, doubling with each failure in a row, at
most every 7 days; the token goes to the back of the queue meanwhile. A `keys` read timeout
also marks nothing, but parks that (token, chain) for good (logged with `parked for good`;
`--status` `keylist_tokens.parked`): it is never listed again, by a retry, the weekly sweep
or the unlistable period's fresh try. The node does not stop a `keys` read when the client
gives up: on mainnet01 one `keys` read of a large table held that chain's pact service for
about 14 minutes after each 90 s timeout (Nov 2026). Meanwhile the node logged `Timeout
while processing cut`, its cut stood still, and so did the tail and every reconcile read on
that chain. A parked chain costs the token's failure budget once. A connection or HTTP
error, or a timeout of the small `describe-module` read (the node stalls, not the token), pauses the whole listing (30 s, doubling to 10 min) and counts against the chain after 3
in a row. A chain already at the 7-day pause costs the budget nothing more (one table that never lists does not make its token unlistable). A token that runs up 32 chain failures with no clean round between is marked
unlistable (logged at WARN, `--status` `keylist_tokens.unlistable`) and left alone for 30
days, then tried once more with a fresh budget. A panic in the listing task is logged at ERROR (`balances: key listing task panicked`) and the task is restarted after 60 s; its progress is in the store. The listing waits, like the receivers pass,
until the store has a tail and its backfill is complete.

Effective limit: the 150,000-key cap and the 90 s timeout, whichever comes first. The node
listed 9,480 keys in 4.4 s (about 2,000 keys/s, mainnet01, Nov 2026), so 150,000 keys take
about 75 s; on a loaded node the timeout can bind below the cap, and such a table is parked as
above. The answer also has to fit `node.max_body_bytes` (64 MB by default).

State: `Meta balances_keylist/<ModuleId>` (last complete listing, next chain, failures, the
failed chains with their retry times; a restart resumes) and `Meta balances_keylist_stats`
(totals). `--status` shows `keylist_tokens` (`listed`: last round clean, `in_progress`,
`failed`: a chain waits for its retry, `unlistable`, `parked`: a chain is parked) and `keylist_stats` (`tokens_listed`,
`chain_failures`, `node_errors`, `unlistable`, `listed`, `known`, `marked`, `skipped`,
`last_failure`). No command relists a token at once yet: a token is listed again when its
sweep, a chain retry or its unlistable period comes due (a token whose
`balances_keylist/<ModuleId>` entry is gone counts as never listed, but no tool deletes one).

### Node read on a lookup miss (`[graphql.account_miss]`)

`fungibleAccount` and its kin read `(<module>.details)` from the node for each asked chain
the store has no row for ([graphql.md](graphql.md#accounts)). A typical lookup misses on 18
or 19 of the 20 chains, so the node's absent answers decide the load:

- Absent answers are cached as one 32-bit chain mask per (account, module) (chains 32 and
  above are not cached absent) for
  `ttl_absent_secs` (default 21,600 = 6 h, at most 86,400). At the default `node_rps` 20 and
  19 reads per new account, the reader can keep about 22,700 accounts' negatives fresh (600 s
  kept about 630), and `cache_entries` (100,000) holds about that many accounts, not the
  ~5,000 a per-chain entry allowed. Found rows (30 s) and node errors (30 s) stay per chain.
- The trade-off: a row created without an event (inside another module's code) on a chain
  already cached absent stays hidden from these lookups for up to `ttl_absent_secs` after the
  lookup that cached it. A row with an event is indexed, and the store serves it regardless
  of the cache. Lower `ttl_absent_secs` if that window matters more than node load.
- Only the node's absent answer sets a bit. A timeout, a refusal by our limits or a node
  error marks nothing, so that chain is read again on the next lookup.
- `node_burst` is 20..=64: at least one account's chains, at most about three accounts'
  worth of reads at once on top of the reconciler's `balances.local_rps`.
- Per client: 2 reads/s, burst 20 (`per_ip_rps`, `per_ip_burst`), a tenth of `node_rps`, so
  one client at its maximum rate leaves the rest of the node budget to other clients'
  lookups. The same limit bounds the cache churn one client causes (each cache insert is one
  of its reads): `cache_entries / 2 / per_ip_rps` must be at least `ttl_absent_secs` (at the
  defaults 25,000 s against 21,600 s), so one client cannot turn a cache generation over and
  flush everyone else's absent answers; `validate` refuses a config that breaks it. Many
  clients together (an IPv6 /48 has its own overflow tier) are bounded only by `node_rps`.
- An absent answer that arrives while a found row is cached for the chain is ignored (coin
  rows are never deleted, so it is stale); a found answer clears its chain's bit in each
  cache generation separately.
- In `run`, a found row is also marked dirty for the reconciler, in batches of up to 256 per
  write txn, interning the account name through the tail's dictionary. A failed write reloads
  the dictionary and tries the batch once more. A batch that fails twice is dropped with a
  WARN; its rows come back only when the same lookup misses again.
  `serve` does not mark.

### Combined node load (miss read, Pact passthrough, reconciler)

Each budget is separate, so the node sees their sum. At the defaults with
`[graphql.pact] enabled = true`:

| Source | Rate | Burst / in flight | Over the limit |
|---|---|---|---|
| Miss read (`[graphql.account_miss]`) | `node_rps` 20/s | burst 40, 16 in flight | refused at once (store-only, flagged) |
| Pact passthrough (`[graphql.pact]`) | `node_rps` 16/s (at most 64) | 8 in flight, 16 requests inside | waits within the item's 10 s timeout; past 16 requests `BUSY` |
| Reconciler (`balances.local_rps`) | its own setting, per read node (`local_urls`) | its own | waits |

Worst case: about 36 `/local` calls/s plus the reconciler's rate, with bursts of 40 miss reads
and 8 Pact calls in flight at once. Pact calls can be slow (each up to `timeout_ms`), so size
the node for 8 concurrent slow `/local` calls on top of the miss reads. Fairness: one Pact
client may burst 20 items (`per_ip_burst`) against 16/s and 8 slots, which queues other
clients' items for 1 to 2 s (within their timeout); a few clients sending 1-item requests
against a node slower than about 1 s can fill the 16 request places, and the rest get `BUSY`.
Lower `[graphql.pact] per_ip_rps` (for example to 2) if that matters more than one client's
throughput.

### NFTs

The same stage keeps `NftBalances`. Once per store (`Meta nft_filled`), before the
balance seed, it walks the `evt` postings of every event name of a trusted ledger (`[nft] ledgers`, default `marmalade.ledger` and `marmalade-v2.ledger`;
hot tail first, then the segments) and applies each tx's events: a v2-shaped `RECONCILE` sets
both parties' balance, other ledger events mark `NftDirty`. The fill makes no node calls and
takes seconds. After that the tail applies the same rules to every block, a reorg's undo marks
the rows of the unwound txs dirty, and the reconciler reads `NftDirty` rows with
`({ledger}.get-balance (read-msg "t") (read-msg "a"))` (same `/local` budget and safety rules
as balances) between its balance batches. `kda-indexer inspect nft-check --count 20
--compare-node` samples stored rows and compares them with the node.

For GraphQL the reconciler also fills `NftDetails`: each loop walks up to 4,096
`NftBalances` rows from a cursor that wraps, and makes at most 32 calls in the same `/local`
budget. The calls are `({ledger}.details (read-msg "t") (read-msg "a"))` for a holding's
guard (every row, zero balances included, as GraphQL lists them) and
`({ledger}.get-token-info (read-msg "t"))` for its token's info; marmalade v1
(`marmalade.ledger`), which has no `get-token-info`, is read with
`(marmalade.ledger.get-policy-info (read-msg "t"))`. A row is read again
once its balance row moves. An unusable answer is stored as failed until then, with no back-off.

Upgrading a store from a binary that skipped zero balances and stored v1 info as undefined
needs nothing: no resync, no command, no config change. After the restart the same walk finds
the zero-balance rows without a guard row and the v1 tokens stored undefined, and reads them
at the `local_rps` budget (at most 32 calls per loop, shared with the balance reconciler)
until every row is covered. GraphQL lists a zero balance only once its guard is read and
found and its token info answers with no error (`docs/graphql.md`), so zero-balance holdings
appear progressively as the walk reads them, never with a `NOT_AVAILABLE` error. A row whose
read hit a node error is read again when the walk next reaches it: during the fill that is
the next lap, after the first one ends (up to the fill's 1 to 3 hours); afterwards a lap
takes about one loop per 4,096 `NftBalances` rows. A zero balance whose guard read failed or
found no row stays unlisted until its balance row moves. On a positive v1 holding, until its
token is read again, `info` stays `null` with no error, as on the older binary. Expect, per
host, one-off extra node reads of roughly 50,000 to 120,000 (one per zero-balance row plus
one per v1 token and chain) and about 1 to 3 hours until the walk is done; balance
reconcile throughput drops by the share these calls take meanwhile. If several hosts read
the same node, stagger their restarts. During the fill, load-balanced hosts
can list different zero-balance rows (and a different tail order) for the same account for a
few hours, until every host's walk is done; never with an error. The walk's progress shows in
`nft_details_rows` (`reconcile-balances --status`), which grows until the walk is done.
A node error stores nothing and, when it is the majority of a step's calls, the cursor stays.
`reconcile-balances --status` prints `nft_details_rows`. On a store from before the GraphQL tables the first `run` creates the
table, and the first laps fill it; until then `guard`/`info` answer `NOT_AVAILABLE`. A `serve`
opened before that `run` sees the table only after a restart, as with the other additive tables.

- The fill records the ledger set it walked (`Meta nft_filled_ledgers`). A ledger added to
  `[nft] ledgers` later is walked on the next `run` start: only that ledger's events, from its
  postings (hot tail and segments), with no node calls. `reconcile-balances --nft-fill` walks
  every trusted ledger again.
- A failed fill (for example one undecodable record) is logged (`nft: history fill failed`)
  and retried an hour later; the balance seed and reconciler run meanwhile.
- `n_4e470a97222514a8662dd1219000a0431451b0ee.ledger` (a v2-shaped ledger in a principal
  namespace, seen on chain 1) is not trusted by default: it is not the `marmalade-v2`
  deployment. Add it to `[nft] ledgers` to index it; its rows keep its own ledger id.
- Metrics: `kdx_balance_dirty_rows`, `kdx_balance_receivers_pass{rules="d1|d3"}` (1 while a
  receivers pass walks), `kdx_balance_receivers_pass_failed{rules="d1|d3"}` (1 while the last
  attempt of that pass failed and retries, like `kdx_fill_failed`), `kdx_balance_reconcile_total{result="ok|other_branch|absent|error|invalid|skipped|parked|capped|not_fungible"}`
  and `kdx_balance_reconcile_seconds`. A dirty count that only grows while the rate is zero
  means the node is refusing `/local` calls (see the log line `balances: node errors`).

### Token swaps

`TokenSwaps` holds the newest DEX swap per chain and token, for GraphQL `lastTokenPriceInKda`
([graphql.md](graphql.md#token-price)). The tail updates it with every block and undoes its
rows on a reorg. History comes from a one-off fill that `run` starts in the background when
`Meta price_filled` is missing, on the first start of a binary with this table:

- It walks the `evt` postings of the trusted DEX swap events (`kaddex.exchange.SWAP`,
  `kdlaunch.kdswap-exchange.SWAP`, and Sushi's
  `n_bd19ba92f0449d4422e620740759c9e94cacdb37.sushi-exchange.SWAP`) (hot tail first, then the segments,
  oldest first) and reads only stored records: no node calls and no resync.
- It writes in batches of 500 txs, one write txn each, and stores its segment position
  (`Meta price_fill_txnum`) with every batch. A stop (shutdown, crash) loses at most one batch.
  The next `run` redoes the small hot pass and resumes the segments after that position.
- Replaying a swap writes nothing (a row only moves to a newer swap), so a resumed or repeated
  fill is safe.
- Logs: `prices: swap history fill` at start; `prices: fill pass ended` with a JSON report
  (`event_names`, `hot_txs`, `frozen_txs`, `resumed_after`, `swaps`, `rows`, `filled_height`,
  `stopped`, `secs`); `prices: fill failed; restart resumes it` on an error. Ingest and the
  APIs run meanwhile.
- Until the fill ends, `lastTokenPriceInKda` answers from the swaps stored so far: the newest
  ones (from the tail) appear first, and a token whose last swap is old answers `null` until
  the segment pass reaches it.
- A reorg of a block that a binary without this table applied keeps that block's swap row
  until a newer swap replaces it (the fill writes no undo log).
- To run the fill again, stop the service, delete `Meta price_filled` and
  `price_fill_txnum` and start it.
- A `serve` process opened before the first `run` that created the table sees it only after a
  restart, as with the other additive tables.

## Rebuilding a range or step

`kda-indexer rebuild-range --step S` (or `--range S` for a 100k range) refetches the heights of
the manifest entry that starts at `S` from the node and swaps the rebuilt files in. Use it to
repair a file that `segments check` reports (blake3 or size), and for deep-reorg recovery.
Stop the service first: it takes the data dir lock.

- The rebuild is built in `segments/rebuild.<S>/` with the backfill writer. A payload Merkle
  mismatch aborts it (legacy-era mismatches are stored unverified, as in a backfill).
- The tx and block counts and the first TxNum must equal the manifest entry, or nothing is
  swapped. The content digest (decoded records, names resolved) of the stored and rebuilt
  files is compared, and the blake3 of every stored and rebuilt file is logged. A store
  rebuilt with its own dictionary gives equal bytes; across stores only the content is
  comparable (`segments digest --content`).
- The rebuilt range must link to its neighbours: the first block of each chain must name the
  stored last block before the range as its parent, and the stored first block after it (the
  next entry, or the hot store) must name the rebuilt last block. Otherwise nothing is
  swapped; a reorg that spans two steps needs both rebuilt, starting with the later one only
  after the earlier one links.
- When the content differs (or the stored range was unreadable), the rebuild marks dirty the
  balance rows of every account and module in the transfers of both the old and the new
  content, and marks the search index stale from `S` (`stale_from_height` in
  `search/manifest.json`). Until a search rebuild runs, native `/search/code` answers
  `partial: true` and compat `/txs/search` scans instead of trusting the index; the periodic
  rebuild treats the mark as due, or run `kda-indexer search rebuild`. The report's
  `dirty_marks` and `search_marked_stale` say what was done.
- `--dry-run` builds and compares, prints the report and removes the rebuild. It writes
  nothing to the hot store, but like every writer start it first finishes or drops other
  ranges' interrupted swaps.
- The swap is crash-safe at every point: before the journal `rebuild.<S>/rebuild.json`
  exists the old files stay; after it, readers use the rebuilt set, and the next writer start
  (`run`, `backfill`, `rebuild-range`) finishes the swap. `segments check` passes in between.
- Restart `serve` after every `rebuild-range` that swapped (`"swapped": true`) and after every
  `segments add-index`. A running `serve` keeps the files and indexes it opened before the
  swap and opens others lazily, so it can pair an old index with a new file of the swapped
  range (wrong rows or decode errors). It does not reopen a range by itself, even when the
  manifest is unchanged. A missed restart shows in the log: once a minute `serve` compares
  each range's `range.toml` with the one it opened and logs an ERROR
  `serve: range swapped on disk after serve opened it (rebuild-range or segments add-index);
  restart serve` with the range, once per range. Alert on it, or restart `serve` as part of
  every `rebuild-range`. `run` needs no restart: it holds the data dir lock, so neither
  command can run beside it.
- A reader that opens a range at the moment its swap renames the files can, rarely, fail the
  open or read a mix of old and new files of that range. The restart above covers it too: open
  no new `serve` during a swap, and restart running ones after it. (A per-open side choice and
  retry would close this; it is not built while the restart rule stands.)
- `snapshot` and the swap exclude each other through `segments.swap.lock` in the data dir: a
  snapshot waits for a swap in progress, and a swap waits for a snapshot to place its
  segment files.
- A `search rebuild` started by hand holds `segments.swap.lock` shared from start to end. A
  `rebuild-range` started meanwhile blocks at its start, before it fetches anything, until
  that search rebuild finishes, which can take hours on mainnet: run the two one after the
  other. If a search rebuild starts while the range is being fetched and built, the
  `rebuild-range` waits again before its dirty and stale marks and the swap. Each wait logs
  an info line `rebuild: waiting for segments.swap.lock ...` when it begins and
  `rebuild: got segments.swap.lock after N s` when it ends. The background search rebuild of
  `run` does not take this lock (it cannot overlap a `rebuild-range`, which needs the data
  dir lock).
- `--step S` works only where the manifest still lists that 10k step. Once its steps are
  merged into a 100k range, `rebuild-range` matches an entry by its exact start and kind, so
  `--step` inside the range fails and `--range S` (the whole range) is the only option for
  those heights. A range rebuild refetches 100,000 heights of 20 chains (2M blocks): at the
  backfill rates of "Measured mainnet backfill" below, about 6 minutes in the sparse eras and
  about 11 minutes in the dense 3.7M to 5.3M era, plus the digest compare. Until the swap, the
  rebuilt files sit next to the old ones in `segments/rebuild.<S>/`: the largest mainnet
  range has a 4.8 GB `txs.seg` (the next is 4.3 GB), so check free space first.

Compare stores with `segments digest --content` (per entry, plus a total that does not depend
on the range/step split) and `hot stats --digest` (name-resolved: records, postings by name,
dictionaries as name sets). Between two stores built separately, only these `hot stats
--digest` lines must match: `records`, `TailPostings`, `TailRk`, `HeaderByHash`,
`StageCheckpoint` and `Counters`. The `Undo` line hashes raw bytes that hold entity ids, which
differ whenever the stores assigned ids in another order, and the `Dict*` name sets differ when
one store interned names from blocks that were later orphaned.

## Backfill speed (November 2026)

Measured in November 2026 on three VMs, called hosts A, B and C below. Each has 8 vCPUs, 23 to
24 GiB RAM and virtual block storage, and each also runs a chainweb-node and a stock
chainweb-data that share its CPU and storage, so these are times on a busy host, not a dedicated
one. Storage IOPS and latency were not measured. Every range logs one `backfill: range committed` line with `fetch_s`,
`decode_index_s`, `finish_s`, `blocks_per_s` and `peak_rss_mb`; the figures below come from
those lines. Three hosts:

- **Host C** runs the indexer at normal priority and the default settings
  (`backfill.ranges_in_flight = 2`, `ingest.node_concurrency = 8`, `ingest.max_rps = 200`) with
  `backfill.mem_cap_mb = 10240`.
- **Hosts A and B** each run the indexer beside a chainweb-node and a stock chainweb-data, all
  on the same shared storage, with `backfill.mem_cap_mb = 8192`. The indexer runs at low
  priority there: `Nice=10`, idle IO class, `CPUWeight=20` and `MemoryHigh=10G` (the
  `examples/backfill.conf` drop-in plus a CPU weight and a memory limit).

### Whole runs

Three full backfills of mainnet01 on host C, from an empty store to the tip. The two most recent
ran to about 7.43M (139.5M blocks, 369.4M txs); the 11 November run is described under
"Measured mainnet backfill" below.

| Run | Start to end | Wall time | Peak RSS |
|---|---|---|---|
| 23 November 2026 | 11:09 to 18:46Z | 7 h 37 min | 8,166 MiB |
| 26 to 27 November 2026 | 21:01 to 05:32Z | 8 h 31 min | 8,454 MiB |
| 11 November 2026 (one range in flight) | not recorded | 8 h 44 min | 10,037 MiB |

The start times are estimated from the first range commit minus that range's stage seconds.

Hosts A and B were still running when this was written:

- **Host A:** at `node_concurrency` / `max_rps` 4 / 100 from 22:04Z on 28 November, it reached
  5.4M at 06:59Z (8 h 55 min), then paused while the shared storage was full. At 8 / 200
  from 16:48Z on 29 November, it went from 5.4M to 6.7M by 18:32Z (1 h 44 min).
- **Host B:** at 2 / 50 it covered heights 0.1M to 1.8M from 12:29Z to 16:46Z on 29 November
  (4 h 17 min, peak 1,183 MiB). At 8 / 200 it covered 1.8M to 3.6M from 16:48Z to 18:30Z
  (1 h 42 min, peak 4,276 MiB).

Their start times are estimated the same way.

### Speed per stage

The 26 to 27 November run, by height band. The stage times are the average per 100,000-height
range (2M blocks once all 20 chains exist). Two ranges are in flight, so the stages of
neighbouring ranges overlap; blocks/s is the band's blocks over its wall time.

| Heights | Blocks/s | fetch s | decode_index s | finish s | Longest stage |
|---|---:|---:|---:|---:|---|
| 0 to 0.8M (10 chains) | 6,180 | 158 | 13 | 13 | fetch |
| 0.8M to 2.0M | 6,380 | 300 | 34 | 26 | fetch |
| 2.0M to 3.7M | 5,780 | 334 | 102 | 69 | fetch |
| 3.7M to 5.4M (dense) | 2,930 | 407 | 462 | 211 | decode_index |
| 5.4M to 6.3M (dense) | 3,510 | 317 | 379 | 186 | decode_index |
| 6.3M to 7.2M | 8,650 | 246 | 72 | 51 | fetch |
| 7.2M to 7.3M (13.5M txs in one range) | 2,390 | 305 | 457 | 157 | decode_index |

### Which stage is longest

- **Early on, the node fetch.** Up to height 3.7M the fetch takes two thirds (from 2.0M) to
  more than 80% (below 2.0M) of a range's stage time; decoding, indexing and writing the
  segment files are the smaller part.
- **In the dense range, decode_index was the longest stage in some runs.** On host C
  (26 November), decode_index exceeded fetch from 4.0M to 6.3M. On host C (23 November), fetch
  was longer in every range except 7.2M. On host A at 4 / 100 (3.7M to 5.4M), fetch was longer
  (717 s against 455 s). Host A at 8 / 200 ran the range from 5.4M to 6.3M at 3,350 blocks/s
  (fetch 309 s, decode_index 379 s, finish 184 s per range), close to host C's 3,510, and sped
  up again to about 9,150 blocks/s from 6.3M on. No CPU use was measured, so these figures show
  which stage took longest, not what limited the run.

### What the fetch settings change

`ingest.node_concurrency` and `ingest.max_rps` (the backfill takes `ingest.max_rps` unless
`backfill.max_rps` is set) cap how hard the backfill pulls payloads from the node. On the shared
hosts:

| Host and setting | Heights | Blocks/s | fetch s | decode_index s | finish s |
|---|---|---:|---:|---:|---:|
| B, 2 / 50 | 0.1M to 0.8M | 1,580 | 623 | 13 | 34 |
| B, 2 / 50 | 0.8M to 1.8M | 1,770 | 1,099 | 27 | 20 |
| B, 8 / 200 | 1.8M to 2.0M | 5,690 | 298 | 65 | 35 |
| B, 8 / 200 | 2.0M to 3.6M | 5,920 | 331 | 104 | 67 |
| A, 4 / 100 | 0 to 2.0M | 3,500 | 302 to 537 | 13 to 32 | 11 to 22 |
| A, 4 / 100 | 2.0M to 3.7M | 3,330 | 589 | 98 | 58 |
| A, 4 / 100 | 3.7M to 5.4M | 2,620 | 717 | 455 | 239 |
| A, 8 / 200 | 5.4M to 6.3M | 3,350 | 309 | 379 | 184 |
| A, 8 / 200 | 6.3M to 6.7M | 9,150 | 253 | 93 | 76 |

- At 2 / 50 the fetch was about 96% of a range's time (1,097 to 1,115 s for a 2M-block range,
  against 26 to 30 s of decode_index and 19 to 22 s of finish), with node payload batches
  taking 49 ms on average. Raising host B to 8 / 200 at height 1.8M raised the rate from about
  1,800 to about 6,000 blocks/s, host C's rate for those heights.
- At 8 / 200 the co-located services were not starved: over the two hours sampled every five
  minutes, the node kept up with the chain (its cut never fell behind host C's
  node), used at most 2.8 cores (median 1.8), and stock's `/txs/recent` answered within 27 ms.
  IO pressure on the shared storage rose to about 55% (`avg10`).
- Storage matters more than the fetch settings on shared hosts: host A's first run (at
  4 / 100) stalled at 5.4M while the shared storage was near full, and resumed once
  space was freed. Check the storage first ("Before any big write" below).

### Memory

Peak resident memory follows the dense ranges: about 1 GiB in the early ranges, 2 to 3 GiB up
to 3.4M, still 5.5 to 5.9 GiB at 3.7M, and 8,166 to 8,454 MiB (7.97 to 8.26 GiB) in the dense
range after that with two ranges in flight (host C, `mem_cap_mb = 10240`; 8,432 MiB on host A
with `mem_cap_mb = 8192` under `MemoryHigh=10G`; the 11 November run on host C, with one range
in flight, reached 10,037 MiB). The shipped unit's `MemoryHigh=12G` and `MemoryMax=16G`
cover it on a 23 GiB host; below that, lower `ranges_in_flight` or `etl_mem_mb` (see "Measured
mainnet backfill" below for a run with one range in flight).

### Full-sync time on mainnet

- **Host C, default settings (8 / 200):** 7 h 37 min and 8 h 31 min from an empty store to the
  tip, in two runs (see "Whole runs"). An earlier run with one range in flight and a smaller
  memory cap took 8 h 44 min (see "Measured mainnet backfill"). The tail then reaches lag 0 within seconds; `/readyz`
  answers 200 once every chain is within `api.ready_max_lag` blocks. The first balance pass
  (about 6 to 12 hours at `balances.local_rps = 50`, see "Balances") runs afterwards while the
  service serves.
- **Hosts A and B:** no end-to-end run had finished when this was written. Their measured bands
  are in the tables above and under "Whole runs".
- **Fetch settings 2 / 50:** host B covered heights 0.1M to 1.8M in 4 h 17 min at 2 / 50, and
  1.8M to 3.6M in 1 h 42 min at 8 / 200 (different heights, so a rough comparison only).

## Measured mainnet backfill

An earlier full format-v2 backfill of mainnet01, with one range in flight (20 chains, heights 0 to 7,390,000: 139,279,460
blocks and 369,200,367 transactions), from an empty store. Setup: one range in flight, the
`examples/backfill.conf` drop-in (idle IO, nice 10), `etl_mem_mb = 512`, `mem_cap_mb = 8192`,
`MemoryHigh=10G`, on a 24 GiB host that also ran the chainweb-node it read from (local service
API, 8 cores) and virtual block storage. Use these numbers to size a host, not as a promise.

| Measure | Value |
|---|---|
| Wall time | 31,419 s (8 h 44 min) |
| Overall rate | about 4,430 blocks/s, 11,750 txs/s |
| Peak process memory (VmHWM) | 9.8 GiB (10,037 MiB; peak sampled RssAnon 9.45 GiB) |
| Peak cgroup memory (page cache included) | 10.0 GiB |
| Spool (`etl/`) peak | 19.7 GB |
| Volume used at the peak | 129.0 GB (`etl/` included) |
| Store when done | 125.6 GB of segments, 0.5 GB hot store, empty `etl/` |
| Node container CPU, sampled every 5 min | up to 361% (more than 300% in 11 of 105 samples) |
| Time to tail lag 0 after the post-backfill restart | under 10 s |

Rate by density band (blocks/s and txs/s are the band's blocks and txs over the summed wall time
of its ranges; decode_index is the longest stage in the dense eras, fetch in the sparse ones):

| Heights | Blocks | Txs | Blocks/s | Txs/s |
|---|---|---|---|---|
| 0 to 0.85M (10 chains) | 8.0M | 8.1M | 5,770 | 5,870 |
| 0.85M to 2.0M | 22.0M | 22.7M | 6,210 | 6,420 |
| 2.0M to 3.4M | 28.0M | 37.9M | 5,360 | 7,260 |
| 3.4M to 3.7M | 6.0M | 11.2M | 4,700 | 8,760 |
| 3.7M to 5.3M (dense) | 32.0M | 166.1M | 3,000 | 15,570 |
| 5.3M to 7.39M | 41.8M | 121.6M | 4,610 | 13,410 |

Stage time, summed over the 82 ranges (the stages overlap, so the sum is more than the wall
time): fetch 26,429 s, decode and index 13,545 s, finish 8,344 s, commit 70 s.

Size per component of the finished store:

| Component | Files | Bytes |
|---|---|---|
| `txs.seg` | 82 | 95.96 GB |
| `blocks.seg` | 82 | 21.66 GB |
| `rk.idx` | 82 | 1.93 GB |
| `code.pst` | 82 | 2.55 GB |
| `bh.idx` | 82 | 1.17 GB |
| `xfer.pst` | 82 | 0.81 GB |
| `acct.pst` | 82 | 0.75 GB |
| `pk.pst` | 82 | 0.40 GB |
| `evt.pst` | 82 | 0.18 GB |
| `keys.ef`, `pact.pst`, `txs.off`, `blocks.conf`, `blocks.off`, `txs.conf`, `range.toml` | 82 each | 0.19 GB together |

The largest single `txs.seg` is 4.79 GB (a 100k-height range in the densest era); two ranges
are above 4 GB. Memory for a backfill peaks in the dense eras: `ranges_in_flight = 1` and a
`MemoryHigh` of at least peak plus 2 GB (`MemoryMax` plus 4 GB) is the setting this host needed.
Every block of the backfill was Merkle-verified as it was written (139,423,890 verified, none
unverified), and a later `verify merkle --all` over the whole store, one process per 250k-height
era and four at a time next to the running service, rechecked 139,427,260 blocks (139,279,460
frozen, 147,800 hot) in 84 minutes (run of 12 November 2026; build not recorded): every one `ok`, none `ok_unflagged`, `bad_flagged`,
`bad_legacy`, `bad_other` or errored, in every era. Peak process memory of one run was about
2 GB.

Size and memory notes: the two 100k ranges whose `txs.seg` is above 4 GB are heights 4.4M to 4.5M
(4.79 GB) and 4.5M to 4.6M (4.30 GB); they verify and read normally, and the range size stays
100k. In that run the 24 GiB host swapped in the dense eras; the shared hosts of the November
2026 runs above (23 to 24 GiB) kept 16 GiB or more available throughout.

## Before any big write

Before a backfill, a merge of many ranges, a rebuild or a replica copy on a host with shared
storage, check the free space of the volume and, on Ceph-backed volumes, `ceph osd df`: do
not start if any OSD of the pool is above 75%.

## Fuzzing

`fuzz/` holds cargo-fuzz targets for everything that parses bytes it does not control: `payload_decode` (node payload and output JSON), `record_decode`, `value_decode`, `postings_list`, `ef_keys`, `phf_open`, `filter_from_bytes` (the key-filter file), `manifest_parse` (`manifest.json`, `range.toml`, the search `manifest.json`), `api_tokens` (cursors and Relay ids), `like_match`, `xff_parse` and `graphql_request` (a POST body against an empty store). The crate has its own workspace and a nightly toolchain, so the default build does not see it. Build with `cd fuzz && cargo +nightly fuzz build`; `cargo run --bin gen_seeds -- DIR` writes seed corpora to `DIR/<target>/` from our own writers (nothing is fetched); then run `cargo +nightly fuzz run TARGET DIR/TARGET -- -max_len=4096 -timeout=2`. Corpora and artifacts stay out of the repository. A minimised crash input becomes a regression test in the crate it hit.
