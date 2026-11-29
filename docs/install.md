# Installing kda-indexer

kda-indexer is built on the host that runs it and installed as a Debian package. It runs as a
systemd service, one unit per network (`kda-indexer-mainnet01`), next to a chainweb-node
whose service API it reads. The layout follows Blockbook's:

| What | Where |
|---|---|
| binary | `/opt/coins/kda-indexer/<network>/bin/kda-indexer` |
| config | `/opt/coins/kda-indexer/<network>/config/<network>.toml` |
| data | `/opt/coins/data/kadena/kda-indexer/<network>/` |
| unit | `kda-indexer-<network>.service` |
| user | `kda-indexer` |

A fresh install **enables the service at boot but does not start it**: check the config, then
start it.

## Requirements

- Debian or Ubuntu with systemd; x86-64 (a package built on one host installs on others of
  the same architecture, the build uses a generic target CPU).
- A chainweb-node with its service API reachable from the host (default
  `http://127.0.0.1:31351`).
- A data volume with room for the store. The mainnet store is about 140 GB (November 2026) and
  grows with the chain; a backfill also needs room for its spool (`etl/`, about 20 GB at the
  peak). The indexer refuses to start a backfill with less than `backfill.min_free_gb`
  (default 60) free.
- For a first sync, 8 vCPUs and 24 GiB RAM worked in November 2026: decode_index is the longest stage in the dense
  eras of mainnet, and resident memory peaks at about 8.3 GiB (see "Backfill speed" in
  [operations.md](operations.md#backfill-speed-november-2026)).
- Build tools (below). They are not needed at run time.

## Build the package

```sh
sudo apt install build-essential clang libclang-dev pkg-config git curl   # libmdbx C build and bindgen
curl https://sh.rustup.rs -sSf | sh                                      # then open a new shell
cargo install cargo-deb --locked
git clone https://github.com/ZelCore-io/kda-indexer.git
cd kda-indexer
nice -n 19 ionice -c3 make deb
```

- `rustup` installs the toolchain pinned in `rust-toolchain.toml` on the first build.
- `nice -n 19 ionice -c3` keeps the build from disturbing a chainweb-node on the same host.
  The build uses thin LTO and one codegen unit, so expect a while; a first build is the long one.
- The package is `target/debian/kda-indexer_<version>_amd64.deb`.

## Install

```sh
sudo dpkg -i target/debian/kda-indexer_<version>_amd64.deb
```

The package:

- installs `/opt/coins/kda-indexer/mainnet01/bin/kda-indexer` and `/usr/bin/kda-compare`
  (the comparison harness);
- creates the system user and group `kda-indexer` (no shell, no home) if they are missing;
- installs the units `kda-indexer-mainnet01.service` and `kda-compare@.service`;
- installs the config `/opt/coins/kda-indexer/mainnet01/config/mainnet01.toml` (mode 0640,
  group `kda-indexer`);
- creates `/opt/coins/data/kadena/kda-indexer` (if absent) and the empty data dir
  `/opt/coins/data/kadena/kda-indexer/mainnet01` (owner `kda-indexer`);
- enables `kda-indexer-mainnet01.service` at boot (fresh install only), without starting it;
- puts the documentation, licences, notices and example configs in
  `/usr/share/doc/kda-indexer/`.

It never changes ownership of an existing `/opt/coins/data/kadena/kda-indexer` tree, so a
dedicated volume can be mounted there before or after the install (with the service
stopped).

**The volume root must be traversable by the service user.** A freshly formatted or
copied-over volume often has its root at `0700` or `0750` `root:root`; the service user
(`kda-indexer`) then cannot reach `<volume>/mainnet01` even though that directory is its own,
and the unit fails to open the store. Set the mode of the mounted volume root to `0755`
(`chmod 0755 /opt/coins/data/kadena/kda-indexer`) before the first start. The package never
changes the mode of an existing directory; instead the postinst checks, as the service user,
that every directory down to the data dir can be entered and that the data dir is writable,
and stops with a message naming the directory and the fix if not. Re-run
`dpkg --configure kda-indexer` after fixing it.

## Configure

Edit `/opt/coins/kda-indexer/mainnet01/config/mainnet01.toml`. As shipped it passes `config check` and every listener
binds `127.0.0.1`:

| Key | Shipped | Notes |
|---|---|---|
| `network` | `mainnet01` | |
| `data_dir` | `/opt/coins/data/kadena/kda-indexer/mainnet01` | must be writable by the unit (see the sandbox note below) |
| `node.url` | `http://127.0.0.1:31351` | the chainweb-node service API |
| `api.native` | `127.0.0.1:31361` | loopback or a private address only; the server refuses anything else |
| `api.compat` | `127.0.0.1:31362` | chainweb-data compatible routes |
| `api.graphql` | `127.0.0.1:31363` | GraphQL (`/graphql`, Kadena graph schema); limits in `[graphql]`, see `graphql.md` |
| `api.admin` | `127.0.0.1:31369` | `/healthz`, `/readyz`, `/status`, `/metrics`; loopback or private only |

Each `api.*` listener takes one address or an array of addresses, and binds every one of
them (all or nothing: if one address cannot be bound, the service does not start). Behind a
load balancer, keep loopback and add the host's private LAN address, so local tools keep
working and the balancer reaches the host over the LAN only:

```toml
[api]
compat = ["127.0.0.1:31362", "<private-lan-ip>:31362"]
admin = ["127.0.0.1:31369", "<private-lan-ip>:31369"]      # the balancer's /readyz check
trusted_proxies = ["<balancer-private-ip>/32"]
```

`config check` refuses an empty list, an address listed twice, a public address on `native`
or `admin`, and `0.0.0.0` (or `[::]`) next to another address on the same port. See
[load-balancer.md](load-balancer.md) for the balancer side.

All keys, with their defaults, are in `/usr/share/doc/kda-indexer/examples/mainnet01.toml.example`.
The ones most often changed:

| Key | Default | Notes |
|---|---|---|
| `api.trusted_proxies` | `[]` | IPs or CIDRs whose `X-Forwarded-For` is read; set it to the balancer's address ([load-balancer.md](load-balancer.md#client-ips-x-forwarded-for)) |
| `api.rate_per_ip`, `api.rate_burst` | 20, 40 | requests/s per client and the burst on top (429 past it); clients that page in bursts may need a larger burst |
| `api.deadline_ms` | 5000 | per request (504 past it); `/v1/txs` reads get `api.v1txs_deadline_ms` (30000) |
| `api.max_in_flight` | 512 | requests over all listeners (503 past it) |
| `api.heavy_waiting_per_client` | 32 | heavy reads (event scans, account lists, `/v1/txs`) one client may have waiting behind its running one, 1 to 256; one more answers 503 at once |
| `api.read_threads` | 4 | concurrent store reads: half for heavy lists, a quarter for `/v1/txs` |
| `api.ready_max_lag` | 20 | blocks a chain may lag the node before `/readyz` answers 503 |
| `search.concurrency`, `search.per_client` | 4, 1 | searches at once (503 past it) and per client (up to 3 more wait, 429 past that) |
| `ingest.node_concurrency`, `ingest.max_rps` | 8, 200 | how hard ingest and backfill pull from the node ([operations.md](operations.md#what-the-fetch-settings-change)) |
| `backfill.ranges_in_flight`, `backfill.mem_cap_mb` | 2, 6144 | ranges fetched and decoded at once, and the byte budget that warns above it |
| `api.request_log.enabled` | `false` | one JSON line per compat and GraphQL request, for the hourly check ([operations.md](operations.md#request-log)) |
| `graphql.pact.enabled` | `false` | the `pactQuery` / `gasLimitEstimate` node passthrough ([graphql.md](graphql.md#pact-passthrough)) |

The config is a conffile: `dpkg` keeps your edits on upgrade.

Check it before the first start:

```sh
sudo -u kda-indexer kda-indexer --config /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml config check
```

The `kda-indexer` user can read the config because the file is group-readable by it. An error
names the key; `<placeholder>` values (as in the examples) are refused on purpose.

## First start

```sh
sudo systemctl start kda-indexer-mainnet01
journalctl -u kda-indexer-mainnet01 -f
systemctl status kda-indexer-mainnet01        # STATUS shows "backfill r/n" or "tail lag N"
curl -s http://127.0.0.1:31369/status
```

On an empty data dir the service backfills the whole history and then follows the tip. On
mainnet a full backfill measured 7 h 37 min and 8 h 31 min (two runs) on host C, an 8 vCPU VM that
shares CPU and storage with a node and a stock indexer, at fetch settings 8 / 200 (November 2026;
[operations.md](operations.md#backfill-speed-november-2026)). The unit reports `READY` as soon as the API is bound, so the start does not
time out during a long backfill; `/readyz` answers 503 until the indexer has caught up.

The package has already enabled the unit, so it comes back after a reboot.

### Another network

The package ships the `mainnet01` unit and config. For another network (for example
testnet), copy both and replace `mainnet01` in them:

```sh
sudo install -d -m 0755 /opt/coins/kda-indexer/testnet/bin
sudo install -d -m 0750 -g kda-indexer /opt/coins/kda-indexer/testnet/config
sudo install -m 0755 /opt/coins/kda-indexer/mainnet01/bin/kda-indexer /opt/coins/kda-indexer/testnet/bin/
sudo install -m 0640 -g kda-indexer /usr/share/doc/kda-indexer/examples/testnet.toml.example \
    /opt/coins/kda-indexer/testnet/config/testnet.toml
sudo install -d -m 0750 -o kda-indexer -g kda-indexer /opt/coins/data/kadena/kda-indexer/testnet
sed 's/mainnet01/testnet/g' /lib/systemd/system/kda-indexer-mainnet01.service \
    | sudo tee /etc/systemd/system/kda-indexer-testnet.service >/dev/null
sudo systemctl daemon-reload && sudo systemctl enable kda-indexer-testnet
```

A package upgrade replaces only the mainnet01 binary; copy it again for other networks.

### Backfill on a busy host

The unit's seccomp filter stops the process from changing its own priority. For a first sync
on a host that also serves other things, lower the priority from outside with a drop-in:

```sh
sudo systemctl edit kda-indexer-mainnet01     # paste examples/backfill.conf, save
sudo systemctl restart kda-indexer-mainnet01
```

Remove the drop-in when the backfill has finished.

On a host that shares CPU and storage with a node and a stock indexer, `CPUWeight=20` and a
`MemoryHigh` (for example `10G`) in the same drop-in keep the backfill behind them. Keep the
default fetch settings (`[ingest] node_concurrency = 8`, `max_rps = 200`) unless the node is
already overloaded: in November 2026 host B at 8 / 200 backfilled at host C's rate for the
same heights while its node kept up and stock answered within 30 ms, and at 2 / 50 the early
ranges ran about 3.5 times slower, almost all of it waiting on the node.

### Memory limits

The unit ships `MemoryHigh=12G` and `MemoryMax=16G`, sized for a 23 GiB host. Memory-mapped
segment pages are reclaimable page cache and do not count against the hard limit like heap.
The unit also sets `MemorySwapMax=0`: the process's heap never swaps, and reclaim under
`MemoryHigh` takes page cache only. A runaway heap therefore ends in an OOM kill at
`MemoryMax` instead of slow swap. Set your own limits in a drop-in (`examples/memory.conf`).

The binary uses jemalloc as its allocator, tuned to hand freed memory back to the OS within
about 5 seconds. `/metrics` shows its counters as `kdx_alloc_allocated_bytes` (live data),
`kdx_alloc_active_bytes`, `kdx_alloc_resident_bytes` (what the allocator keeps in RAM),
`kdx_alloc_retained_bytes` and `kdx_alloc_mapped_bytes`, refreshed every 10 seconds. Resident
bytes well above allocated bytes for a long time means retention; allocated bytes that only
climb means a leak.

### The sandbox and the data dir

The unit is sandboxed (`ProtectSystem=strict`). It may write only to
`/opt/coins/data/kadena/kda-indexer/<network>` and, if it exists, the node_exporter textfile
directory. `data_dir` must therefore be inside that directory. If your store sits
somewhere else, either move it (see "Moving an existing data dir into an instance dir" in
[operations.md](operations.md)) or keep it where it is with a drop-in that opens that path:
`examples/datadir-volume-root.conf` shows the case of a store at the root of a volume mounted
at `/opt/coins/data/kadena/kda-indexer`.

## Metrics

Prometheus text is served on the admin port: `http://127.0.0.1:31369/metrics`. To also write
the file node_exporter's textfile collector reads, set in the config

```toml
[metrics]
textfile = "/var/lib/node_exporter/textfile_collector/kda_indexer.prom"
```

and give the service write access to that directory (it writes a temporary file and renames
it, so node_exporter never sees a partial file):

```sh
sudo chgrp kda-indexer /var/lib/node_exporter/textfile_collector
sudo chmod g+w,+t /var/lib/node_exporter/textfile_collector
```

The file is written `0644` whatever the service's `UMask=0027`, so node_exporter reads it
without joining group `kda-indexer`. The temporary file (`kda_indexer.prom.tmp`, which the
collector ignores) is created fresh each time and a symlink at its name is never followed.
The sticky bit (`+t`) keeps other members of the group from replacing the service's files.

If the directory is not writable the indexer logs once and keeps serving `/metrics` on the
admin port. See [operations.md](operations.md) for the metric list and suggested alerts.

## Comparison harness (optional)

`kda-compare@<name>` replays requests against the indexer and a reference and reports
differences. It is not enabled by the package, and keeps its own paths under
`/etc/kda-indexer` and `/var/lib/kda-indexer`.

```sh
sudo install -d -m 0750 -g kda-indexer /etc/kda-indexer
sudo install -d -o kda-indexer -g kda-indexer -m 0750 /var/lib/kda-indexer/compare-mainnet01
sudo install -m 0640 -g kda-indexer /usr/share/doc/kda-indexer/examples/compare.toml.example \
    /etc/kda-indexer/compare-mainnet01.toml
sudoedit /etc/kda-indexer/compare-mainnet01.toml
sudo systemctl start kda-compare@mainnet01
```

## A second host from a snapshot

A second host (a read replica, or a standby) starts from a snapshot of a running one
instead of a full backfill. On the source host (the unit keeps running), snapshot onto the
**same volume** as the data dir, without `--copy`: the segment files are hard-linked, so the
snapshot takes almost no space there and `rsync` reads from it. Do not use `--copy` on the
same volume; it writes a second full copy of every segment file to the source volume (on
shared storage that is the allocation risk "Before any big write" in
[operations.md](operations.md) warns about). Use `--copy` only to write the snapshot to
another local filesystem.

```sh
sudo install -d -o kda-indexer -g kda-indexer -m 0750 /opt/coins/data/kadena/kda-indexer/snapshot-copy
sudo -u kda-indexer kda-indexer -c /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml \
    snapshot --out /opt/coins/data/kadena/kda-indexer/snapshot-copy
```

The snapshot runs as the service user, the data dir's owner; it refuses to run as root. The
volume root is root-owned, so root only creates the empty directory for it first (the
`install -d` line). Run it as root only on a data dir whose whole tree root owns: as root it
refuses a data dir, a `segments/` or an existing `--out` that root does not own.

On the new host, install the package as above, but leave the data dir empty, stop the unit,
and copy the snapshot in (the directory must end up owned by `kda-indexer`):

```sh
rsync -aH --delete source-host:/opt/coins/data/kadena/kda-indexer/snapshot-copy/ \
    /opt/coins/data/kadena/kda-indexer/mainnet01/
sudo chown -R kda-indexer:kda-indexer /opt/coins/data/kadena/kda-indexer/mainnet01
sudo -u kda-indexer kda-indexer -c /opt/coins/kda-indexer/mainnet01/config/mainnet01.toml \
    segments check
sudo systemctl start kda-indexer-mainnet01
```

Start the unit only when `segments check` passes: it verifies the size and blake3 of every
segment file the copy lists, so a file damaged or missed in transit is found before the
service answers from it.

The service resumes the tail from the checkpoints in the snapshot and reaches lag 0 in
minutes to hours depending on the snapshot's age. Use `serve` instead of `run` for a replica
that must not ingest. Delete `snapshot-copy` on the source host when the copy is done. The
node, config and ports of the new host are its own. See "Snapshots and replicas" in
[operations.md](operations.md).

## Upgrade

Build the new package and `dpkg -i` it. The config and your drop-ins stay. Instances that were
running are restarted (`try-restart`) and resume where they stopped; a stopped service stays
stopped. A new data-format version is never migrated in place; see [format.md](format.md) and
[operations.md](operations.md).

## Uninstall

```sh
sudo systemctl stop kda-indexer-mainnet01 'kda-compare@*'   # the package also does this on removal
sudo apt remove kda-indexer        # keeps the config
sudo apt purge kda-indexer         # also removes the config
```

Neither command deletes `/opt/coins/data/kadena/kda-indexer` (the store takes hours to rebuild) or the
`kda-indexer` user. To remove them as well, after you have checked that you want to:

```sh
sudo rm -rf /opt/coins/data/kadena/kda-indexer
sudo deluser --system kda-indexer
```
