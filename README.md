# kda-indexer

An indexer for the [Kadena](https://github.com/kda-community) chainweb blockchain, written in
Rust. It follows a chainweb-node and serves the full history of all 20 chains through a native
API, a chainweb-data compatible REST API (`/txs/*`, `/stats`, `/coins`, plus the kda-txs route
`/v1/txs`) and Kadena's GraphQL schema.

**Status:** in production on mainnet since November 2026. It serves the compat routes
behind a load balancer, with chainweb-data and kda-txs as the fallback, and production GraphQL
traffic. Before that it was validated against chainweb-data, the GraphQL indexer and the node.

## In short

- One binary, installed as a Debian package with a systemd unit next to the node it reads. No
  Postgres, no Docker.
- Mainnet history in <!--m:disk-total-vs-cwd-->234.4 GB<!--/m--> with the full code search index that
  production runs, <!--m:disk-total-vs-cwd-->6.7× smaller (−85%)<!--/m--> than chainweb-data
  (<!--m:disk-total-vs-cwd-->1,571.9 GB<!--/m-->) on the same host (30 November 2026). With the smaller
  fallback search index it would take about <!--m:disk-total-fallback-vs-cwd-->140.9 GB<!--/m--> (an
  estimate), <!--m:disk-total-fallback-vs-cwd-->11.2× smaller (−91%)<!--/m-->.
- `/txs/account` typical response <!--m:lat-rest-account-p50-->−89 ms (about 16× faster, −94%)<!--/m-->
  (interim) and slowest 1% <!--m:lat-rest-account-p99-->−46 s (about 95× faster, −99%)<!--/m--> (interim)
  against chainweb-data. chainweb-data failed or timed out on 338 more request pairs, which are excluded
  from its latency.
- <!--m:corr-unexplained-final-->0<!--/m--> unexplained differences (interim) from chainweb-data, the
  GraphQL indexer and the node at the end of the last comparison window before release
  (15 November 2026; the last record was accepted on node evidence).
- In the 24-hour replay of real production traffic (28 to 29 November 2026), every difference from the
  stock services was explained, and none was wrong data from kda-indexer.
- A full mainnet backfill measured 7 h 37 min and 8 h 31 min (two runs, 23 and 26 November 2026) on an 8 vCPU VM
  that shares CPU and storage with a node and a stock indexer, at fetch settings 8 / 200
  ([docs/operations.md](docs/operations.md#backfill-speed-november-2026)).
- Where it is slower: `/txs/search` slowest 1% is
  <!--m:lat-rest-search-p99-->+1.8 s (about 3.6× slower, +260%)<!--/m--> (interim), which users can
  notice, because patterns that cannot use the code index run a bounded scan. That was measured
  on 17 November with the fallback search index and has not been re-measured with the full one.
  On GraphQL, the account Transactions and Transfers tabs of an explorer took about
  <!--m:exp-count-active-ms-->2,500 ms<!--/m--> (interim) in the measured build because of
  kda-indexer's own `totalCount` walk. The current build answers those plain account lists from
  stored per-key counts; see [docs/explorer.md](docs/explorer.md#speed).

Numbers marked interim come from the comparison runs of 10 to 17 November 2026 on the validation
host, with build 0b5cb03 for the response times; they have not been re-measured on the current
build. The disk figures were measured on 30 November 2026. Sources, hardware and caveats are in
[docs/comparison.md](docs/comparison.md).

![Disk use on mainnet: kda-indexer against chainweb-data, the GraphQL indexer and the chainweb-node database](docs/img/disk.svg)

## Documentation

Start at [docs/README.md](docs/README.md). The main pages:

- [Overview](docs/overview.md): what it indexes and serves, who it is for, what it does not do.
- [Architecture](docs/architecture.md): from the node to the APIs, reorgs, the data directory.
- [Comparison](docs/comparison.md): disk, response time, correctness, sync and memory, as change rates.
- [Methodology](docs/methodology.md): how it was built and checked.
- [Explorer](docs/explorer.md): powering a Kadena explorer with the GraphQL API.
- [Install](docs/install.md), [operations](docs/operations.md) and [load balancer](docs/load-balancer.md): running it.
- [Native API](docs/api.md), [GraphQL](docs/graphql.md), [on-disk format](docs/format.md): reference.

## Building

```sh
cargo build --release
./target/release/kda-indexer --config packaging/config/mainnet01.toml.example config check
```

The pinned toolchain in `rust-toolchain.toml` is installed automatically by `rustup`. Copy `packaging/config/mainnet01.toml.example` and adjust the node URL and listen addresses for your host.

## Installing

Build a Debian package on the host and install it: [docs/install.md](docs/install.md). The package ships a hardened systemd unit (`kda-indexer-<network>`, binary and config under `/opt/coins/kda-indexer/<network>/`, data under `/opt/coins/data/kadena/kda-indexer/<network>/`), a config with loopback listeners and the licence notices.

Operating notes (systemd, the data-dir lock, moving a data dir, read-only `serve`, metrics and alerts, recovering a halted chain, backfill speed and sizing): [docs/operations.md](docs/operations.md).

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
