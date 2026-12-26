# Comparison with chainweb-data and the GraphQL indexer

kda-indexer stores the mainnet history in about a seventh of chainweb-data's disk with the full
code search index (about a tenth with the smaller fallback index), answers most
REST routes several times faster, and matches the node where chainweb-data does not. It is
slower on the slowest `/txs/search` requests. On GraphQL, the account Transactions and Transfers
tabs of an explorer took about 2.5 s on kda-indexer, because of its own `totalCount` walk;
`totalCount` is now exact, as stock's, and its new times are not measured yet. The stock
GraphQL indexer's times are not measured yet. See [explorer.md](explorer.md#speed). Every slower row is listed below with what is known about the reason.

Status: kda-indexer has served the production REST routes since 2026-11-28 09:29:57Z and the
public GraphQL endpoint since 2026-11-29. An hourly replay compares a sample of its live
answers with the stock services ([replay-comparison.md](replay-comparison.md)). **The
performance numbers on this page are interim:** they come from the validation runs of
2026-11-10 to 2026-11-17, before the cutover, and a same-host benchmark will replace them.
The disk figures are newer: they were measured on 2026-11-30 on the validation host running the production configuration.

## Headline

| What | kda-indexer | Baseline | Change |
|---|---:|---:|---|
| Disk, full mainnet, full search index (2026-11-30) | <!--m:disk-total-vs-cwd-->234.4 GB<!--/m--> | <!--m:disk-total-vs-cwd-->1,571.9 GB<!--/m--> chainweb-data | ▲ <!--m:disk-total-vs-cwd-->6.7× smaller (−85%)<!--/m--> |
| `/txs/account` median response (interim) | <!--m:lat-rest-account-p50-->6 ms<!--/m--> | <!--m:lat-rest-account-p50-->95 ms<!--/m--> chainweb-data | ▲ <!--m:lat-rest-account-p50-->−89 ms (about 16× faster, −94%)<!--/m--> |
| `/txs/account` slowest 1% (interim) | <!--m:lat-rest-account-p99-->492 ms<!--/m--> | <!--m:lat-rest-account-p99-->46,956 ms<!--/m--> chainweb-data | ▲ <!--m:lat-rest-account-p99-->−46 s (about 95× faster, −99%)<!--/m--> |
| Unexplained differences after the 2026-11-15 comparison and its re-checks (interim) | <!--m:corr-unexplained-final-->0 records<!--/m--> (last record accepted on node evidence) | – | – |
| `/txs/search` slowest 1% (interim) | <!--m:lat-rest-search-p99-->2,540 ms<!--/m--> | <!--m:lat-rest-search-p99-->709 ms<!--/m--> chainweb-data | ▼ <!--m:lat-rest-search-p99-->+1.8 s (about 3.6× slower, +260%)<!--/m-->, <!--m:lat-rest-search-p99-->user-visible<!--/m--> |
| GraphQL response times (interim) | measured with at least 100 samples per operation: [explorer.md](explorer.md#speed) | stock side pending | – |

> **How to read these numbers**
>
> - **Change** compares kda-indexer with the baseline in the same row. "12× faster" is a
>   ratio of the two values; the percent is the change from the baseline (−90% means
>   kda-indexer takes a tenth of the baseline's time or space). ▲ is better than the
>   baseline, ▼ is worse, = is within 2%.
> - **Response times lead with the absolute time** added (+) or saved (−) per request, because
>   a ratio alone misleads: 1 ms against 10 ms is "10× slower" but adds 9 ms to a request
>   that, we assume, already spends about 200 ms crossing the internet.
> - **Added time** classes a slower response against an assumed client round trip of about
>   200 ms: *negligible* under 20 ms added; *noticeable* 20–200 ms added; *user-visible* over
>   200 ms added, or a slowest-1% (p99) time over 1.5 s.
> - **p50** is the median request; **p99** is the slowest 1%.
> - Values marked "about" come from latency histograms whose bucket edges are about ±20%
>   apart; their factors and times are rounded to two significant digits.
> - "not measured" means nobody measured it. One value on this page is an estimate, and is
>   labelled so: the disk size with the fallback search index.

Every value comes from [data/benchmarks.json](data/benchmarks.json), where each one has its
source line (what, how, when, hardware, version). The charts are generated from the same file.

## Disk

![Disk used on mainnet on 2026-11-30: kda-indexer 234.4 GB with the full search index (about 141.1 GB with the fallback index, an estimate) against chainweb-data 1,571.9 GB, the GraphQL indexer 2,038.1 GB per copy and the chainweb-node database 1,000.8 GB](img/disk.svg)

kda-indexer's size depends on the code search index mode (`[search] mode`, see
[operations.md](operations.md#code-search-index)). Production runs `full`, which indexes every
distinct exec code body; `fallback` leaves short bodies out of the index and saves about
<!--m:disk-part-search-->105.3 GB<!--/m--> − <!--m:disk-part-search-fallback-->11.97 GB<!--/m--> ≈ 93 GB on mainnet.

| Compared with | kda-indexer | Baseline | Change |
|---|---:|---:|---|
| chainweb-data (Postgres), full search index | <!--m:disk-total-vs-cwd-->234.4 GB<!--/m--> | <!--m:disk-total-vs-cwd-->1,571.9 GB<!--/m--> | ▲ <!--m:disk-total-vs-cwd-->6.7× smaller (−85%)<!--/m--> |
| chainweb-data (Postgres), fallback search index (estimate) | <!--m:disk-total-fallback-vs-cwd-->141.1 GB<!--/m--> | <!--m:disk-total-fallback-vs-cwd-->1,571.9 GB<!--/m--> | ▲ <!--m:disk-total-fallback-vs-cwd-->11.1× smaller (−91%)<!--/m--> |
| GraphQL indexer, per copy, full search index | <!--m:disk-total-vs-graphql-->234.4 GB<!--/m--> | <!--m:disk-total-vs-graphql-->2,038.1 GB<!--/m--> (measured, one copy, see below) | ▲ <!--m:disk-total-vs-graphql-->8.7× smaller (−88%)<!--/m--> |
| chainweb-node database (context only), full search index | <!--m:disk-total-vs-node-->234.4 GB<!--/m--> | <!--m:disk-total-vs-node-->1,000.8 GB<!--/m--> | ▲ <!--m:disk-total-vs-node-->4.3× smaller (−77%)<!--/m--> |

With the full search index, kda-indexer's total splits into compressed segments
(<!--m:disk-part-segments-->126.85 GB<!--/m-->: transactions <!--m:disk-part-txs-seg-->96.22 GB<!--/m-->, blocks
<!--m:disk-part-blocks-seg-->21.82 GB<!--/m-->, posting lists <!--m:disk-part-postings-->5.13 GB<!--/m-->, request-key and
block-hash indexes <!--m:disk-part-indexes-->3.11 GB<!--/m-->, key filters, offsets and the rest
<!--m:disk-part-seg-other-->0.58 GB<!--/m-->), the search index (<!--m:disk-part-search-->105.3 GB<!--/m-->) and the hot
store (<!--m:disk-part-hot-->2.1 GB<!--/m-->) and other files in the data directory (<!--m:disk-part-other-files-->0.15 GB<!--/m-->). [architecture.md](architecture.md#data-directory) explains
each part.

- **How measured:** `du -sb` (decimal GB) of the data directory on 2026-11-30, with
  `[search] mode = "full"` as in production since 2026-11-26; kda-indexer build 99b9f2b (the
  on-disk format is unchanged through c7812c9); full mainnet store at the tip; on the
  validation host (8 vCPU AMD EPYC, 24 GiB RAM, virtual block storage) shared with
  chainweb-node and chainweb-data. chainweb-data: `du -sb` of its Postgres data directory on
  the same host, same day (`base/` alone is 1,571.7 GB). chainweb-node: `du -sb` of its
  database directory, same host, same day. GraphQL indexer: `du -sb` of its Postgres data
  directory on its own host, 2026-11-30, one copy (2,038,145,127,628 bytes).
- **Fallback estimate:** segments (126.85 GB), hot store (2.1 GB) and other files (0.15 GB) as
  measured on 2026-11-30, plus the fallback-mode search index of
  <!--m:disk-part-search-fallback-->11.97 GB<!--/m--> measured on 2026-11-17: 126.85 + 2.1 + 0.15 + 11.97 =
  141.07, about 141.1 GB. The fallback index has grown with the chain since then, so the
  estimate is somewhat low.
- **Earlier figure:** on 2026-11-17 (build 0b5cb03) these pages gave 140.2 GB against
  1,568.6 GB for chainweb-data (11.2× smaller). That store ran the fallback search index
  (11.97 GB), and chainweb-data was measured with Postgres `pg_database_size`, not `du`. The
  node database figure then was 999.7 GB (931 GiB), from 2026-11-10.
- **GraphQL indexer:** the figure is measured, as above. Its deployment spec had listed about
  1.87 TB per copy.
- **Caveats:** the node database is there for scale only: kda-indexer reads
  from a chainweb-node and does not replace it.

## Response time: REST routes

The chainweb-data compatible routes (`/txs/*`, `/stats`, `/coins`) are compared with
chainweb-data; `/v1/txs` is compared with the existing kda-txs service it replaces.

![REST median response time per route, log scale: kda-indexer against chainweb-data and the kda-txs service](img/latency-rest-p50.svg)

![REST slowest-1% response time per route, log scale: kda-indexer against chainweb-data and the kda-txs service](img/latency-rest-p99.svg)

All values in these tables are interim.

### Median (p50)

| Route | kda-indexer | Baseline | Change |
|---|---:|---:|---|
| `/txs/account` | <!--m:lat-rest-account-p50-->6 ms<!--/m--> | <!--m:lat-rest-account-p50-->95 ms<!--/m--> | ▲ <!--m:lat-rest-account-p50-->−89 ms (about 16× faster, −94%)<!--/m--> |
| `/txs/events` | <!--m:lat-rest-events-p50-->4 ms<!--/m--> | <!--m:lat-rest-events-p50-->38 ms<!--/m--> | ▲ <!--m:lat-rest-events-p50-->−34 ms (about 9.5× faster, −89%)<!--/m--> |
| `/txs/recent` | <!--m:lat-rest-recent-p50-->1 ms<!--/m--> | <!--m:lat-rest-recent-p50-->5 ms<!--/m--> | ▲ <!--m:lat-rest-recent-p50-->−4 ms (about 5× faster, −80%)<!--/m--> |
| `/txs/search` | <!--m:lat-rest-search-p50-->38 ms<!--/m--> | <!--m:lat-rest-search-p50-->38 ms<!--/m--> | = <!--m:lat-rest-search-p50-->about the same<!--/m--> |
| `/stats` | <!--m:lat-rest-stats-p50-->1 ms<!--/m--> | <!--m:lat-rest-stats-p50-->11 ms<!--/m--> | ▲ <!--m:lat-rest-stats-p50-->−10 ms (about 11× faster, −91%)<!--/m--> |
| `/txs/txs` | <!--m:lat-rest-txs-p50-->1 ms<!--/m--> | <!--m:lat-rest-txs-p50-->6 ms<!--/m--> | ▲ <!--m:lat-rest-txs-p50-->−5 ms (about 6× faster, −83%)<!--/m--> |
| `/txs/tx` | <!--m:lat-rest-tx-p50-->4 ms<!--/m--> | <!--m:lat-rest-tx-p50-->22 ms<!--/m--> | ▲ <!--m:lat-rest-tx-p50-->−18 ms (about 5.5× faster, −82%)<!--/m--> |
| `/coins` | <!--m:lat-rest-coins-p50-->1 ms<!--/m--> | <!--m:lat-rest-coins-p50-->4 ms<!--/m--> | ▲ <!--m:lat-rest-coins-p50-->−3 ms (about 4× faster, −75%)<!--/m--> |
| `/v1/txs` (vs kda-txs) | <!--m:lat-rest-v1txs-p50-->38 ms<!--/m--> | <!--m:lat-rest-v1txs-p50-->137 ms<!--/m--> | ▲ <!--m:lat-rest-v1txs-p50-->−99 ms (about 3.6× faster, −72%)<!--/m--> |

### Slowest 1% (p99)

| Route | kda-indexer | Baseline | Change |
|---|---:|---:|---|
| `/txs/account` | <!--m:lat-rest-account-p99-->492 ms<!--/m--> | <!--m:lat-rest-account-p99-->46,956 ms<!--/m--> | ▲ <!--m:lat-rest-account-p99-->−46 s (about 95× faster, −99%)<!--/m--> |
| `/txs/events` | <!--m:lat-rest-events-p99-->22 ms<!--/m--> | <!--m:lat-rest-events-p99-->5,266 ms<!--/m--> | ▲ <!--m:lat-rest-events-p99-->−5.2 s (about 240× faster, −99%)<!--/m--> |
| `/txs/recent` | <!--m:lat-rest-recent-p99-->22 ms<!--/m--> | <!--m:lat-rest-recent-p99-->38 ms<!--/m--> | ▲ <!--m:lat-rest-recent-p99-->−16 ms (about 1.7× faster, −42%)<!--/m--> |
| `/stats` | <!--m:lat-rest-stats-p99-->2 ms<!--/m--> | <!--m:lat-rest-stats-p99-->66 ms<!--/m--> | ▲ <!--m:lat-rest-stats-p99-->−64 ms (about 33× faster, −97%)<!--/m--> |
| `/txs/txs` | <!--m:lat-rest-txs-p99-->4 ms<!--/m--> | <!--m:lat-rest-txs-p99-->66 ms<!--/m--> | ▲ <!--m:lat-rest-txs-p99-->−62 ms (about 16× faster, −94%)<!--/m--> |
| `/txs/tx` | <!--m:lat-rest-tx-p99-->79 ms<!--/m--> | <!--m:lat-rest-tx-p99-->79 ms<!--/m--> | = <!--m:lat-rest-tx-p99-->about the same<!--/m--> |
| `/coins` | <!--m:lat-rest-coins-p99-->4 ms<!--/m--> | <!--m:lat-rest-coins-p99-->22 ms<!--/m--> | ▲ <!--m:lat-rest-coins-p99-->−18 ms (about 5.5× faster, −82%)<!--/m--> |
| `/v1/txs` (vs kda-txs) | <!--m:lat-rest-v1txs-p99-->2,540 ms<!--/m--> | <!--m:lat-rest-v1txs-p99-->32,609 ms<!--/m--> | ▲ <!--m:lat-rest-v1txs-p99-->−30 s (about 13× faster, −92%)<!--/m--> |

### Where REST is slower

| Route | kda-indexer | Baseline | Change | Added time |
|---|---:|---:|---|---|
| `/txs/search` p99 | <!--m:lat-rest-search-p99-->2,540 ms<!--/m--> | <!--m:lat-rest-search-p99-->709 ms<!--/m--> | ▼ <!--m:lat-rest-search-p99-->+1.8 s (about 3.6× slower, +260%)<!--/m--> | <!--m:lat-rest-search-p99-->user-visible<!--/m--> |

- **Why:** search patterns that cannot use the code index run a bounded newest-first scan
  (about 2 s), while chainweb-data answers them from Postgres. The median search is the same
  on both sides.
- **Search index at the time:** these times were measured with build 0b5cb03 and the fallback
  search index. Production has run the full index since 2026-11-26 (see [Disk](#disk)); search
  times with it have not been measured yet.

### How the REST times were measured

- **How measured:** the first 24 hours of the 72-hour final validation (window opened
  2026-11-16 17:05Z, read 2026-11-17 16:55Z). The comparison harness sends the same request
  to kda-indexer and to the baseline and records both latencies. Both run on the validation
  host described under Disk; kda-indexer build 0b5cb03.
- **Caveats:**
  - Values are histogram bucket upper edges (about ±20%).
  - The baseline is read at a paced rate.
  - Requests the baseline failed or timed out on are not in its latency. On `/txs/account`
    that is 338 requests beyond the 2,084 compared pairs; across all REST routes it is 1,071.
    Counting them would make the baseline slower, not faster.
  - `/v1/txs` has a slow tail of its own: accounts with thousands of entries at large page
    limits cost about 0.25–1.2 ms per entry.

## Response time: GraphQL

kda-indexer serves Kadena's GraphQL schema; the baseline is the existing GraphQL indexer.

The earlier GraphQL rows here rested on 7 to 11 samples per query class, too few to decide
anything on, and have been removed. kda-indexer's own times, with at least 100 samples per
operation, are in the table in [explorer.md](explorer.md#speed). The stock GraphQL indexer's side
is pending, so there is no comparison to show yet.

> **The stock GraphQL indexer was out of date for these runs.** At the time of the response-time
> runs (to 2026-11-17), the instances we compared against had stopped ingesting in June 2026
> at height about 6.95M (a gap above their own backfill limit), so they served a database about
> five months smaller than kda-indexer's. Their times are not like-for-like with kda-indexer's
> until the stock side is measured at the chain tip with the same operations and variables.

## Correctness

Where kda-indexer and chainweb-data disagree, the node decides. The counts below come from
`count(*)` queries after the first full backfill, except the missing-block figure, which is
approximate (about 423).

![Rows from orphaned blocks, heights 7.37–7.38M: kda-indexer 0, chainweb-data 784](img/correctness-orphan-rows.svg)

![Canonical blocks missing, heights 7.37–7.38M: kda-indexer 0, chainweb-data 423](img/correctness-missing-blocks.svg)

All values in this table are interim.

| What | kda-indexer | Baseline | Change |
|---|---:|---:|---|
| User transactions, heights 0–7.39M | <!--m:corr-user-txs-->229,926,073 txs<!--/m--> | <!--m:corr-user-txs-->233,094,876 txs<!--/m--> | = <!--m:corr-user-txs-->about the same (1.4% fewer)<!--/m--> |
| Rows from orphaned blocks, heights 7.37–7.38M | <!--m:corr-orphan-rows-->0 rows<!--/m--> | <!--m:corr-orphan-rows-->784 rows<!--/m--> | ▲ <!--m:corr-orphan-rows-->100% fewer<!--/m--> |
| Canonical blocks missing, heights 7.37–7.38M | <!--m:corr-missing-blocks-->0 blocks<!--/m--> | about <!--m:corr-missing-blocks-->423 blocks<!--/m--> | ▲ <!--m:corr-missing-blocks-->100% fewer<!--/m--> |
| `coinsInCirculation`: digits that differ at the same height | <!--m:corr-coins-digits-->0 digits<!--/m--> | <!--m:corr-coins-digits-->0 digits<!--/m--> | = <!--m:corr-coins-digits-->same<!--/m--> |

- **User transactions:** equal below height 4.4M. Above it chainweb-data holds 0.4–3% more
  rows, and those rows come from orphaned blocks. kda-indexer's count is the canonical one;
  the row is marked "about the same" because the two should be equal.
- **Orphan rows and missing blocks:** in heights 7.37–7.38M chainweb-data holds 200,361 block
  rows for 199,577 chain-heights, and about 423 canonical blocks are absent from it. The node
  confirms kda-indexer's blocks.
- **Unexplained differences:** after the 3-hour comparison of 2026-11-15 and its re-checks there were
  <!--m:corr-unexplained-final-->0 records<!--/m--> unexplained differences between kda-indexer and chainweb-data,
  the GraphQL indexer and the node. The count fell <!--m:proc-final-unexplained-round-1-->228<!--/m--> → <!--m:proc-final-unexplained-round-2-->90<!--/m--> → <!--m:proc-final-unexplained-round-3-->60<!--/m--> → <!--m:proc-final-unexplained-round-4-->8<!--/m--> → <!--m:proc-final-unexplained-round-5-->1<!--/m--> → <!--m:corr-unexplained-final-->0<!--/m--> over the
  re-check rounds, and none of the 228 was caused by kda-indexer. The last record was accepted
  on node evidence (the node's data agreed with kda-indexer), not by a harness rule.
  [methodology.md](methodology.md) explains the rounds.
- **Real-traffic replays:** the differences the replays of production traffic found, and how
  each was settled, are in [replay-comparison.md](replay-comparison.md).
- **How measured:** exact counts after the first full backfill on 2026-11-10, chainweb-data
  counted with `count(*)` on the same host; `coinsInCirculation` from `/stats` on both sides
  at the same height. The 2026-11-15 comparison: a 3-hour window (2 h 58 m, counted as full),
  then re-checks of the stored records after each harness fix.

## Sync

![Full backfill throughput by height range, blocks per second](img/sync-throughput.svg)

All values in this table are interim.

| Height range | kda-indexer | Baseline | Change |
|---|---:|---:|---|
| Full mainnet backfill, wall time | <!--m:sync-backfill-wall-->8.73 h<!--/m--> | <!--m:sync-backfill-wall-->not measured<!--/m--> | – |
| Overall, blocks/s | <!--m:sync-overall-blocks-->4,433 blocks/s<!--/m--> | <!--m:sync-overall-blocks-->not measured<!--/m--> | – |
| Overall, transactions/s | <!--m:sync-overall-txs-->11,751 txs/s<!--/m--> | <!--m:sync-overall-txs-->not measured<!--/m--> | – |
| 0–0.85M, blocks/s | <!--m:sync-band-0-0.85M-blocks-->5,768 blocks/s<!--/m--> | <!--m:sync-band-0-0.85M-blocks-->not measured<!--/m--> | – |
| 0–0.85M, transactions/s | <!--m:sync-band-0-0.85M-txs-->5,870 txs/s<!--/m--> | <!--m:sync-band-0-0.85M-txs-->not measured<!--/m--> | – |
| 0.85–2.0M, blocks/s | <!--m:sync-band-0.85-2.0M-blocks-->6,208 blocks/s<!--/m--> | <!--m:sync-band-0.85-2.0M-blocks-->not measured<!--/m--> | – |
| 0.85–2.0M, transactions/s | <!--m:sync-band-0.85-2.0M-txs-->6,418 txs/s<!--/m--> | <!--m:sync-band-0.85-2.0M-txs-->not measured<!--/m--> | – |
| 2.0–3.4M, blocks/s | <!--m:sync-band-2.0-3.4M-blocks-->5,359 blocks/s<!--/m--> | <!--m:sync-band-2.0-3.4M-blocks-->not measured<!--/m--> | – |
| 2.0–3.4M, transactions/s | <!--m:sync-band-2.0-3.4M-txs-->7,261 txs/s<!--/m--> | <!--m:sync-band-2.0-3.4M-txs-->not measured<!--/m--> | – |
| 3.4–3.7M, blocks/s | <!--m:sync-band-3.4-3.7M-blocks-->4,703 blocks/s<!--/m--> | <!--m:sync-band-3.4-3.7M-blocks-->not measured<!--/m--> | – |
| 3.4–3.7M, transactions/s | <!--m:sync-band-3.4-3.7M-txs-->8,758 txs/s<!--/m--> | <!--m:sync-band-3.4-3.7M-txs-->not measured<!--/m--> | – |
| 3.7–5.3M, blocks/s | <!--m:sync-band-3.7-5.3M-blocks-->3,000 blocks/s<!--/m--> | <!--m:sync-band-3.7-5.3M-blocks-->not measured<!--/m--> | – |
| 3.7–5.3M, transactions/s | <!--m:sync-band-3.7-5.3M-txs-->15,570 txs/s<!--/m--> | <!--m:sync-band-3.7-5.3M-txs-->not measured<!--/m--> | – |
| 5.3–7.39M, blocks/s | <!--m:sync-band-5.3-7.39M-blocks-->4,609 blocks/s<!--/m--> | <!--m:sync-band-5.3-7.39M-blocks-->not measured<!--/m--> | – |
| 5.3–7.39M, transactions/s | <!--m:sync-band-5.3-7.39M-txs-->13,409 txs/s<!--/m--> | <!--m:sync-band-5.3-7.39M-txs-->not measured<!--/m--> | – |

- **How measured:** a full mainnet backfill from an empty store (139,279,460 blocks,
  369,200,367 transactions, heights 0–7.39M) on 2026-11-11 to 2026-11-12, on the validation
  host, reading from the local node with one height range in flight at idle IO priority.
  Build 8813750.
- **Later runs:** two later full backfills at the default settings
  (two ranges in flight) took 7 h 37 min (2026-11-23) and 8 h 31 min (2026-11-26 to 27); see
  [operations.md](operations.md#backfill-speed-november-2026). Their per-band rates are not in
  this table.
- **Caveats:** the 3.7–5.3M range holds most user transactions, so blocks/s drops there while
  transactions/s peaks. chainweb-data's backfill was not measured, so there is no baseline
  and no change column.

## Resources

All values in this table are interim.

| What | kda-indexer | Baseline | Change |
|---|---:|---:|---|
| Memory while serving and tailing | <!--m:res-tail-mem-->1.17 GB<!--/m--> | <!--m:res-tail-mem-->0.8 GB<!--/m--> | ▼ <!--m:res-tail-mem-->1.5× larger (+46%)<!--/m--> |
| Memory while serving, window peak | <!--m:res-tail-mem-peak-->1.38 GB<!--/m--> | <!--m:res-tail-mem-peak-->not measured<!--/m--> | – |
| Memory peak during the full backfill | <!--m:res-backfill-peak-->9.8 GiB<!--/m--> | <!--m:res-backfill-peak-->not measured<!--/m--> | – |

- **Memory while serving is a regression, and not like for like.** kda-indexer's figure is its
  process heap (`RssAnon`, sampled once a minute during the final validation, build 0b5cb03,
  fallback search index, read 2026-11-17); chainweb-data's
  is its container (the Haskell service and Postgres) as `docker stats` reports it at the same
  moment. kda-indexer held flat at about 1.16 GB for 20 hours while serving the harness and
  GraphQL. It also maps about 8 GB of segment files as page cache, which the kernel can reclaim.
- **Backfill needs more memory than serving.** The peak (`VmHWM`) came in the dense 3.7–5.3M
  range, at <!--m:res-backfill-peak-->9.8 GiB<!--/m--> on a 24 GiB host; the tail needs far less.
  chainweb-data's backfill memory was not measured.

## Differences from the stock indexers

The comparison accepts a difference only when it is listed here (or in [api.md](api.md) and
[graphql.md](graphql.md)), or when it is a stock fault of a class listed below and the node
shows it for that record. Every other difference is reported. Each entry of
[compare/allowlist.toml](../compare/allowlist.toml) carries the id named in brackets here.
The replays of real traffic met most of these classes again; their
[difference catalogue](replay-comparison.md#difference-catalogue) links each kind found to
its doc.

### Intended differences

- `networkInfo.countersOfEachChain.totalGasUsedInKda`: ours is the exact Σ `gas × gasPrice`
  of each chain's user txs, reduced when a reorg unwinds a block, rounded once to 10
  decimals. Stock adds float64 (backfill) and `Decimal.toNumber()` (live) terms into a
  `DECIMAL(20,10)` column, rounding each addition, and never subtracts an orphaned block's
  gas, so it drifts up. The comparison accepts a relative difference of at most 1e-6 per
  chain (stock's chain 0 total is about 126,268 KDA: 0.13 KDA). `transactionCount` is
  compared exactly, less the blocks in flight between the two reads.
- Field errors keep their `path` (and `locations`). Stock's `securitySanitizationPlugin`
  strips both from every error that carries `extensions`; the spec requires `path` on a field
  error, and a client ignores an extra key, so ours is kept.
- `NOT_AVAILABLE` texts name the operator command that builds the missing data
  (`kda-indexer reconcile-counts`, `reconcile-holders`); stock has no such state.
- Event text search covers a bounded recent window; chainweb-data scans further back
  (`event-search-window`). Only whole rows stock lists and kda-indexer does not are explained,
  and only when kda-indexer's answer carries `X-Search-Truncated`; a row only kda-indexer
  lists, a field that differs on a row both sides list, and any answer without the header
  are reported.
- A `search=` or `pactid=` answer cut by its scan window or the 1,000-tx pact cap carries
  `X-Search-Truncated` (`search-page-cut`, `pactid-cap`). A cut `search=` answer stops at a
  whole height with a `Chainweb-Next` (a partial index aside, see [api.md](api.md)): it lists
  every match from its first row's height down to where it stops (no hole inside that range,
  whatever the candidate cap kept), so it is a prefix of stock's list. The harness compares
  only the heights both sides hold, ours' last height included (unless stock's page ends
  partly inside it), and reports `/~search-page-cut`; a row missing, extra or different
  inside that range is a diff, and a cut answer has no other explanation. Two replicas' cut
  answers are compared the same way on the heights both cover, with no hit: a shorter cut is
  no difference, a different row inside the common range is. When ours' last page ends with a
  height-done token, its height is ours' floor, so a hole of ours between that height and
  ours' last row still shows against stock's rows there. The cut drops rows by height only
  when both sides are height-descending, every row has a height and no row of ours lies
  below its floor; otherwise the answers are compared in full, so a stray row shows. On a
  whole cut, ours' rows are not trimmed to stock's count after stock's `cont` rows leave
  (`search-cont-history`): both sides are already cut by height.
  Known gaps: with `search-window` gone, a stock answer that is empty or short inside its own
  range (stock holes) is now an unexplained diff unless the node check of stock's missing
  `search=` rows (up to the per-run node gap-check budget) proves ours' rows on chain. A replica pair's `search=` answers
  are not trimmed to a common tip (no `drop_above` for search), so tip drift between replicas
  can still show as a diff.
- `/txs/search?search=` matches a tx's own code, not the code of a continuation's first step
  (`search-cont-history`). Stock's continuation rows leave the compare; ours' page is cut to
  stock's remaining count only when stock's page was full (its limit, or a pending page),
  else ours stays whole and any extra row of ours is reported.
- Rows of one height have no defined order in `/txs/search` (`search-tie-order`,
  `pactid-tie-order`) or in GraphQL lists (`graphql-r57-height-ties`); a page cut inside one block
  lists the node's order (`graphql-r75-single-block-cut`). On the first page of a block larger
  than the page, stock held other rows than ours in 51 records (#7 in the
  [replay catalogue](replay-comparison.md#difference-catalogue), see
  [graphql.md](graphql.md#schema), Row order); the rest of those lists was not compared.
- Lists over several blocks, the root `transactions` list across chains included, are ordered
  by block on ours (height, then chain, newest first; within a block reverse node order) and
  by each transaction's own creation time on stock, so the same rows can come in another
  order and a page can cut at other rows ([graphql.md](graphql.md#schema), Row order).
- GraphQL `totalCount` is exact, as stock's, with no cap (the `graphql-totalcount-cap` and
  `graphql-r58-count-lower-bound` rules are retired). A count the 5 s deadline cuts answers
  `COUNT_TIMEOUT` at the field where stock answers a number; that happens only on decoding
  lists with tens of thousands of rows or more that the stored per-key counts do not hold
  (height, depth and row filters; [graphql.md](graphql.md#transactions-events-and-transfers), `totalCount`).
- `transactions` and `transfers` with no selective argument and no height or depth filter
  count all history from stored counters, as stock does, although the list itself pages
  only the newest 20,000 heights. `transactions` equals stock's `Counters` sum (user txs,
  plus one coinbase per block with `isCoinbase: true`). For `transfers` stock answers the
  last value of its `Transfers` id sequence (NFT rows and rows deleted by reorgs included),
  ours the sum of the per-token `transfers(fungibleName)` counts, so the two numbers differ
  by those rows. Before this (the cycle of 2026-11-27) ours cut the unfiltered `transfers` count with
  `COUNT_TIMEOUT` at 4.9 s and counted `transactions` over the last 20,000 heights only
  (50,948). While our counters are not ready, both counts are `COUNT_TIMEOUT` on mainnet,
  never the 20,000-height number.
- An account's transfer lists (`transfers(accountName)`, `FungibleAccount.transfers`,
  `FungibleChainAccount.transfers`) list a transfer to oneself once and count it once.
  Stock's `UNION ALL` of the sender and receiver halves lists it twice, under one cursor,
  and its `totalCount` adds both halves, so it counts it twice.
- Every field of a stock type we serve is in our schema, so no stock selection is refused
  by validation. Differences in the fields closed last:
  - `NetworkInfo` node fields (`genesisHeights`, `nodeBlockDelay`, `nodeChains`,
    `nodeLatestBehaviorHeight`, `nodePackageVersion`, `nodeServiceDate`, `numberOfChains`):
    the same `/info` values, read every 5 minutes instead of stock's 30 s. Before the first
    good `/info` answer ours are `null` in place with `NOT_AVAILABLE` (the types are stock's,
    the non-null ones included) and the rest of `networkInfo` answers; stock's whole
    `networkInfo` errors then. `apiVersion` is `/info`'s `nodeApiVersion` as stock, and
    `"0.0"` before the first answer.
  - `Block.totalGasUsedInKda`: the exact Σ `gas × gasPrice` of the block's user txs, rounded
    half-up to 10 decimals. Stock adds each tx's product as a JavaScript float, so a value
    can differ in the 10th decimal. Stock serves `"0"` for blocks it wrote before it added
    the column; ours serves the real sum for every block.
  - `NonFungibleAccount.transfers` / `NonFungibleChainAccount.transfers`: our NFT transfers
    (the four-parameter `TRANSFER` events of the NFT ledgers) where stock lists its
    `hasTokenId` transfers. A transfer to oneself is listed and counted once (stock: twice),
    and cursors are ours, as on every list.
- `Transfer.orderIndex` is the TRANSFER event's index in the transaction
  (`graphql-h8-transfer-order-index`).
- GraphQL `creationTime` keeps the command's fraction in milliseconds, as stock; an older
  build sent whole seconds (`graphql-h9-creation-time-fraction`, no longer hit).
- JSON texts that hold objects (`payload.data`, results) may order keys differently
  (`graphql-r57-json-object`).
- Balances: stock serves `FungibleChainAccount.balance` as a JSON float and sums
  `FungibleAccount.totalBalance` as floats, so its balances can be a few ulps off. A balance
  difference is never accepted at f64 precision alone: KDA has 12 decimals, and a relative
  tolerance of 1e-14 would let ours off by a unit of 1e-12 pass from about 100 KDA up. It is
  accepted only when the node shows ours exact (`graphql-balance-node-exact`, PROPOSED; see
  [operations.md](operations.md#hourly-validation)). The other float fields (`gasPrice`, the
  `networkInfo` floats) and numbers above 2^53 still compare at f64 precision
  (`graphql-r57-float`).
- Row order: `transfers` lists the same rows newest block first, where stock sorts by
  `creationTime` and so lists rows of one `creationTime` at different heights the other way
  round; `nonFungibleTokenBalances` lists holdings in our key order (ledger, blake2b-128 of the
  token id, chain). Accepted only when both lists hold the same rows, every selected field
  equal, and ours is in that order (`graphql-oracle-row-order`, field rule `oracle_row_order`);
  a `first`/`last` page over other rows, or a row missing, extra or changed, is reported. The
  check reads `transfers` by height only: rows of one height are not ordered by it (as
  everywhere in GraphQL lists, `graphql-r57-height-ties`). NFT holdings with `version`
  selected must be one ascending run per version; without it the ledger boundary is invisible
  and ours may be at most two ascending runs (one per ledger). A rotated list of one ledger
  also passes as two runs: accepted, because ours' order is not client-visible and stock's own
  order is its ingestion id. Three runs or more are reported.
- NFT holdings (`nonFungibleTokenBalances`, also under `chainAccounts[i]`) compare as unordered
  lists matched by `(chainId, tokenId)` (`tokenId` alone when `chainId` is not selected): stock
  orders them by its own ingestion id (`ORDER BY b.id DESC`), which chain data does not tell
  (`graphql-oracle-nft-balance-order`, shown only when stock's order differs from ours, and
  only when ours is itself in its documented order, the rule above; ours out of that order is
  compared by position and reported). Matched rows still compare field by field. A row on one
  side only does not stop the rest aligning: it is reported at ours' index, past the end of
  ours' list, or as the chain-rows marker (`/~known-gap-missing-chain-rows`), which matches no
  entry on the non-fungible operations and so counts as unexplained, not as an accepted gap.
  A list is compared by position when `tokenId` is not selected, when either side repeats a
  key (never merged) or when either side is empty.
- `transactions(isCoinbase: true)` pinned to one chain and one height (`chainId`,
  `minHeight` = `maxHeight`, no other filter): stock counts 1, ours counts the block's
  transactions plus its coinbase (an exact count, see `docs/graphql.md`). Accepted only when
  stock's count is 1 and ours equals the node's canonical block there (the cut branch's
  header and its payload): its transactions + 1 (`graphql-oracle-coinbase-count-one`, field
  rule `oracle_coinbase_count_one` on `transactions.totalCount`). Ours off by any amount, a
  height range, a failed node read or a spent read budget is reported; the rows still compare
  one by one.
- `transactions(isCoinbase: true)` page edges (kadscan's one-block `first: 25` page of a
  busy block): stock orders by `creationTime`, ours by block order, so a user row can sit on
  ours' page and past stock's page edge. The window referee models the flag as stock reads it
  ([graphql.md](graphql.md#zelcore-extensions): stock drops its `sender !=
  'coinbase'` filter and nothing else, so the list is the user txs the other filters keep
  plus the coinbase rows, the node's count being the block's txs + 1). A literal `true` or a
  variable set to `true` is then no unchecked filter for a `transactions` row, and the
  ours-only row is node-proven as any other (canonical block, `/poll`, the payload's
  command). Only a row whose order puts it outside stock's cut page settles
  (`outside-oracle-window`); an ours-only row inside stock's page stays a diff, never an
  `oracle-gap`. `isCoinbase: false`, a variable left to a default, and every other rule
  (the node checks, the count rules) still treat `isCoinbase` as unchecked.
- `transactions(isCoinbase: true)` pinned to one chain and one height, with the two pages
  showing other user rows (a block of more than a page, each side in its own same-height
  order; seen 2026-12-01, 12-04 and 12-06): the ours-only rows inside stock's page settle
  (`coinbase-block-order`, visible hit `graphql-iscoinbase-block-order`) only when the node's
  canonical block there (the cut branch's header and its payload, charged to the compare's
  node reads) proves all of: ours' `totalCount` is its transactions + 1; ours' complete list
  (read to its end, at most 500 rows) is exactly the block's transactions and its coinbase,
  each once; every row of both pages is in that block (a payload request key or the coinbase
  key, stock's coinbase key also in one of its forms) on that chain, height and block where
  selected; every stock row is in ours' complete list. The ours-only rows have also passed the
  window referee's node checks, and rows on both pages still compare field by field. A count
  off by any amount, a row outside the block, a stock row ours lacks, a capped list, a height
  range, another filter, a failed read or a spent read budget is reported.
- All-history `transactions { totalCount }` (no argument with a value but paging, or
  `chainId` alone): stock's indexer lacks whole canonical blocks in three windows on all 20
  chains (2025-10-01 09:31-09:50 UTC, heights about 6227288 to 6227328; 2025-10-13
  13:42-13:56 UTC, about 6262327 to 6262355; 2026-02-05 06:00-06:30 UTC, about 6591938 to
  6591998). Checked by hand on 2026-12-04: for sampled heights in each window the node's
  canonical block and its payload transaction count equal ours, and stock answers that it has
  no such block. Over all history ours counted 3,795 more transactions, measured per chain
  twice on 2026-12-04 and stable (chain 0 +2,894, 1 +105, 2 +140, 3 +6, 4 +12, 5 +5, 6 +2,
  7 to 10 +1 each, 11 +3, 12 +1, 13 +2, 14 +3, 15 +1, 16 +2, 17 +3, 18 +2, 19 +610); the
  windows explain 3,602, exactly on 16 chains, and about 193 on chains 0, 2, 1 and 14 are not
  attributed yet. Both sides index new blocks, so the gap does not grow. These deltas are the
  pins (`[graphql] stock_missing_blocks_pin` 3,795 for all chains,
  `stock_missing_blocks_pin_by_chain` for each of the 20 chains). Accepted only when ours is
  above stock by an excess inside the band around the pin: at least the pin less 5 (ours may
  lose at most 5) and at most the pin plus the margin (`stock_missing_blocks_margin` 50 for
  all chains, `stock_missing_blocks_chain_margin` 10 for one chain); a chain pinned at 0 or
  with no pin is reported. Stock's count must also not be below the highest one it answered
  earlier in the same run (kept in memory only: a new run starts fresh)
  (`graphql-oracle-missing-blocks`, field rule `oracle_missing_blocks` on
  `transactions.totalCount`). Ours at or below stock, an excess below or above the band, a
  filtered count (`chainId` with heights, an account, `isCoinbase` or any other argument), a
  variable left to a default or an aliased root is reported. The pins must be re-measured if
  stock is ever reindexed; the rule goes away when the stock pair is removed. `networkInfo`
  (`transactionCount`, `countersOfEachChain`) is a tip root and never sent to stock, so no
  rule covers it.
- A `/txs/tx` or `/txs/txs` request key that is not one (clients send `requestkey=<coinbase>`)
  is not asked of the node; ours and chainweb-data both answer 404, compared in the
  chainweb-data pair. The node pair accepts it only when ours answers a 4xx with no row and
  the value does not percent-decode to a request key (`not-a-request-key`).
- Stock answers a server fault with no data (GraphQL 5xx or `INTERNAL_SERVER_ERROR` with
  `data` absent, null, or null at every root, seen on `blocksFromHeight` with an `after`
  cursor; chainweb-data 5xx, or 400 whose body contains "Invalid next token" (case ignored;
  any other 400 and every other 4xx stay a compare), on
  `/txs/account/{account}`, `/txs/events` or `/txs/search` with a `next` cursor in our
  format, which it cannot read): class `oracle-fault`, counted with
  stock's errors and as `stock-unavailable` in the hourly check (not compared, never equal).
  The one exception: a chainweb-data 500 whose body is exactly "Invalid next token" (one pair
  of JSON quotes and surrounding whitespace ignored) on such a request is class
  `cursor-unreadable`, a structural cursor incompatibility (seen every hour on `/txs/events`,
  25-100 an hour on 2026-12-04), not an outage: not compared, not counted with stock's errors,
  and `not-compared` in the hourly check. The coverage floors count compared items only, so
  they do not change; the hour's `stock-unavailable` count drops by these items and
  `not-compared` rises by the same number. Any other 500 text, a 400, or a request without our
  cursor keeps the rules above. A stock answer with
  any data beside the error is compared as usual. Only where ours answered well: on GraphQL
  a 2xx with a `data` object holding every requested root (by alias or name) non-null and
  no `errors`, on `/txs/account`, `/txs/events` and `/txs/search` a 2xx JSON list, and for
  chainweb-data only with our cursor and a 5xx body that holds no data (a plain-text fault or
  an empty body; a 5xx carrying JSON data is compared as usual). `/txs/recent` takes no `next`,
  so the gate does not apply to it. Ours failing too is the unexplained diff
  `/~oracle-fault-ours-unchecked` (GraphQL) or a normal compare (REST). The same GraphQL gate applies where stock did not answer at
  all (transport error, timeout, or a 5xx that is not JSON, class `b-error`), `pactQuery`
  included.
  Two exceptions on `block(hash:)` and `transaction(requestKey:)` roots whose argument is
  not 43 characters of base64url: ours refusing with `BAD_USER_INPUT` and null data is the
  allowlisted hit `/~graphql-malformed-input` (`graphql-malformed-input-both-refuse`), and
  ours answering non-null data at any such root, whatever the other roots, is the unchecked
  diff, never `oracle-fault`
  ([operations.md](operations.md#hourly-validation)). A third on a lone `block(hash:)` root
  whose argument is a well-formed hash: ours answering `block: null` with no error, against
  stock's error with no data, is the allowlisted hit `/~graphql-unknown-block-hash`
  (`graphql-unknown-block-hash`) only when the node is at or above ours' tip on every chain,
  its header-by-hash route answers its own cut header, and that route answers 404 on every
  chain; else it stays the unchecked diff. `transaction(requestKey:)` has no such rule.
- An account or `/v1/txs` answer at its row limit ends at a different height
  (`ours-limit-edge`).
- A genesis request key stored on several chains answers 404 on `/txs/tx`, as chainweb-data
  does; `/txs/txs` lists every copy (`genesis-multi-chain-tx`).
- A stock-issued cursor or `next` token is refused once at the cutover; the client restarts
  from the first page ([graphql.md](graphql.md#ids-and-cursors),
  [load-balancer.md](load-balancer.md#4-apply-check-roll-back)).
- Stock root fields outside Kadena's schema (`pools`, `dexMetrics`, `tokenPrices` and the
  other DEX fields) are served from the Sushi ledger ([graphql.md](graphql.md#sushi-dex)), so
  introspection lists them beside Kadena's schema and the ZelCore extensions
  ([graphql.md](graphql.md#schema)).
- Holders (`balance(module:)`): stock stringifies a non-string account of a marmalade
  `MINT`/`TRANSFER`/`RECONCILE` row in its SQL insert; ours keeps only string accounts (no
  such event is known on mainnet). Token ids follow stock (any truthy value).
- `balance(...)` lists fungible balances only; stock also lists marmalade ledger rows at 0
  ([graphql.md](graphql.md#schema)).
- Zero rows follow stock's two rules: `fungibleAccount` (and the chain account lists, the
  `…ByPublicKey` lists and the native balance routes) lists every row that exists on chain,
  at any balance; `balance(...)` lists rows above 0, plus zero rows a TRANSFER event touched
  ([graphql.md](graphql.md#accounts)). A chain the store has no row for is read from the
  node once, as stock reads every chain, within our limits; a failed read leaves the
  chain out, as stock does, and sets `extensions.nodeReadIncomplete`.
- GraphQL `last`/`before` pages of `transactions(isCoinbase: true)` and of lists with no
  account, public key, event name or `fungibleName` argument (the height walk, `events(moduleName)` alone too) reach at most
  200,000 txs back from the newest row; past that ours answers `LIMIT` (the message names
  `first/after`), where stock answers. Account, transfer, event-name and public-key lists
  page `last` from their oldest row and have no such limit
  ([graphql.md](graphql.md#transactions-events-and-transfers)).
- A list of accounts that selects `transfers { totalCount }` (as
  `nonFungibleAccount { chainAccounts { transfers { totalCount } } }`, one count per chain) or
  `transactions { totalCount }` needs more than 2 list totalCounts in one operation, so ours
  refuses the whole request with `LIMIT` (`counts`), where stock answers. Select `totalCount`
  on one account's list per request ([graphql.md](graphql.md#transactions-events-and-transfers)).
- `events(parametersFilter:)`: stock never reads the argument and answers the unfiltered
  events for every value; ours applies the Prisma JSON filter forms it documents
  (`array_starts_with`, `array_ends_with`, `array_contains`, `equals`, `not`, the
  `string_*` forms, `path`, `mode: "insensitive"`) and ignores any other value as stock
  does, flagged
  `parametersFilterIgnored` ([graphql.md](graphql.md#transactions-events-and-transfers)).
  Two readings of ours may differ from Prisma's: an array operand of `array_starts_with` or
  `array_ends_with` is a prefix or suffix of that many elements (Prisma may compare it with
  one element as a nested array; unverified), and the `string_*` forms match JSON strings
  only, not the text of a number.
- `Block.minerAccount`: stock reads the miner's row from the node for every block, so its
  balance is the node's at the time of the read; ours serves the stored row, which can lag
  the node by the reconciler's delay, and reads the node only on a miss. Both answer balance 0 with a `raw: "null"` `RawGuard` when the chain
  has no row ([graphql.md](graphql.md#blocks-and-network)).
- chainweb-data answered the `fluxteam` account list (`limit=200000`, no `minheight`) with
  recent rows only, 27 to 32 against ours' 237; ours answers the whole history. The
  general cause is inferred from this one account ([api.md](api.md#compat-notes)).
- Input validation: ours answers `BAD_USER_INPUT` for an empty `chainId: ""`, chain ids that
  are not plain decimal (`chainIds: ["1e1"]`, `["0x1"]`, `[""]`), an empty
  `accountName: ""`, and bad block or depth arguments. Stock answers `[]`, a value, or
  `INTERNAL_SERVER_ERROR` for the same requests (final cycle 2026-11-27: 119 rows in 9
  groups; run 2 met them too).
- Malformed `/v1/txs` paths: `..%2F..%2Fx` answers 200 `[]` on ours and 404 on kda-txs.
  (`//coin/0` and a request with no account answer 404 with an empty body on both sides
  since PR #93. The 8 rows in 2 groups of the final cycle counted both paths.)
- A coinbase's request key: GraphQL `transaction(requestKey:)` answers the coinbase, as stock
  does (since PR #81), and REST `/txs/txs?requestkey=` answers 404 `Tx not found` on both
  sides. One key is a stock quirk: the first blocks of chains 10 to 19 (height 852054) share
  the coinbase `reqKey` `DldRwCblQ7Loqy6wYJnaodHl30d3j3eH-qtFzfEv46g`; stock answers one of
  the ten (chain 12's) and ours answers `null`
  ([graphql.md](graphql.md#transactions-events-and-transfers), `transaction(requestKey)`).

### Stock faults the node disproves

Accepted only where the harness reads the node for that record and the node's data shows stock
wrong. Each entry names the function and the read in `node_read`:

- orphan rows: stock lists rows or counts from non-canonical blocks; the node's canonical header
  at the row's chain and height says another block (`orphan-rows-txs`, `oracle-orphan`,
  `oracle-orphan-rows`, `graphql-r58-oracle-orphan-dupes`, `graphql-r97-oracle-chain-dupes`,
  `graphql-orphan-page-shift`, `cwd-recent-orphan-block`). Canonicity is read on the branch of
  a node cut read fresh for the rule's compare (`header/branch` with that cut's hash as
  `upper`), never the plain `header` range by height, which lists forks too, and never the
  cut the run read at startup or last refreshed: a reorg since then can leave that cut naming
  the orphan, which would hide ours serving it or missing a row of the new canonical block.
  Heights at least 20 below the run's cut are cached across compares. A row the node cannot
  settle (a failed read, a spent cap, a height above the cut) is never an orphan: it stays in
  the compare and fails the record. Ours' rows are never removed on ours' block alone: where
  stock's only copy of ours' row was an orphan (`oracle-orphan-rows`, `oracle-gap`), ours'
  row is paired with that copy and proven on the node field by field (block, height, time,
  a transfer's accounts and exact amount, an event's name and params, a search row's result
  and continuation; a kda-txs `/v1/txs` row, one per request key on each side, by the
  canonical header at its chain and height being ours' block and not stock's, ours'
  `blockTime` its `creationTime`, then ours' whole row proven on the node as
  `kdatxs-missing-node` proves one: payload output, `/poll`, signed command, events in
  order; stock's copy only needs the same request key, chain and height), else both stay.
  Where ours lists no row of a stock row's request key on an account or `/v1/txs` page
  (whether or not ours lists other rows at that chain and height), the stock row stays unless the canonical block's payload has no tx of its request key
  naming the page's account. No other rule then takes ours' row out on its block
  alone when a page edge cuts stock's copy: `cwd-missing-node` proves an account row field
  by field on the node's `/poll`, and `kdatxs-missing-node` / `kdatxs-gap` refuse a `/v1/txs`
  row whose request key kda-txs lists at all, so the record fails
  ([operations.md](operations.md#hourly-validation)). Two of these settle more than the orphan row:
  - `graphql-orphan-page-shift`: on a one-height `blocksFromHeight` page, stock's orphan
    pushes a canonical block of another chain to its next page. Accepted only when ours'
    blocks are exactly the node's canonical set for the requested chains at that height,
    every stock row ours lacks is off the branch, and every field of a block stock's page
    lacks is proven by the node's header or, for a block selecting `transactions`,
    `coinbase` or other data the header cannot prove, compared with stock's own copy of that
    block, read live for that one chain (its header fields still checked against the
    node's header, except `parent`, which is compared with stock's copy, whose hash the node
    proved; at most 200 such copies a run). The blocks both sides list still compare
    on every field
    ([operations.md](operations.md#hourly-validation));
  - `cwd-recent-orphan-block`: on `/txs/recent`, stock's copy of a tx in another block is
    accepted only when ours lists the tx exactly once, the node's `/poll` puts it in ours'
    block at ours' height, that block is the canonical header there, and stock's block is
    not the canonical header at its own height (the copy may sit at another height: seen
    one lower). A single stock copy takes ours' `blockHash`, `height` and `blockTime` and its
    other fields still compare; when stock lists the tx twice, once in ours' block, the
    orphan copy leaves and the copy in ours' block compares on every field. Three or more
    stock copies, ours listing the tx twice, another chain or no node stay diffs.
    `/txs/events` orphan copies (a changed `blockHash` and `blockTime` at one height, or a
    duplicate at another) are `oracle-orphan-rows`', which proves ours' event row against
    the canonical block's payload.
  - `cwd-recent-orphan-short`: stock's `/txs/recent` shorter than ours (seen live
    2026-12-05: 8 rows against 10) because its limit slots went to orphan copies of txs
    already on its page. Accepted only when stock's rows are, by request key, ours' first
    rows; stock's own `/txs/txs` lists each of them once or twice and the keys listed twice
    number exactly the shortfall, each with one copy in ours' block and the other in a block
    not canonical at its height on the cut's branch (an unknown block counts as not
    canonical), at or above ours' surplus heights; and ours' row of each such key and each
    surplus row of ours is proven whole on the node, all on one cut: the
    `cwd-recent-orphan-block` block proof, then every field against the node's `/poll`
    entry, the canonical header and the signed command in that block's payload (the
    node-row `TxSummary` proof: result, which must be present, code, sender, creationTime,
    continuation, blockTime; a field the proof does not cover refuses). Only then are the
    surplus rows added to stock's list. Anything else, or no node, stays a diff.
  - `cwd-tx-gap-node`: chainweb-data 404 on `/txs/tx`, or an empty `/txs/txs`, where ours
    lists rows (seen live 2026-12-04/05: blocks a host never ingested). A stock gap only when,
    for every row of ours (at most 10), the canonical block at its chain and height on the
    cut's branch is ours' `blockHash` and ours' whole row is proven on the node as a
    `/v1/txs` row only ours lists is (the node-row `TxDetail` proof): events (order and
    contents), gas, logs, continuation, txid, metadata, success and result against the
    `/poll` entry and the block payload's output (outputs recomputed up to its payloadHash);
    code, data, nonce, sender, gasLimit, gasPrice, ttl, creationTime, signers and sigs
    against the signed command; blockHash, height, chain and blockTime against the canonical
    header. A field outside that set refuses. The continuation fields (`pactId`, `step`,
    `rollback`, `proof`, `initialCode`, `previousSteps`) cannot be derived from the block's
    own payload, so a continuation stays a difference. Any failed read or mismatch keeps the
    difference; the per-key `cwd-hole-*-au4cjml8` entries still apply.
  - `graphql-orphan-transfer-count`: a GraphQL `transfers(accountName)` `totalCount` higher
    on stock where the count walk is capped (seen live 2026-12-05: chain 1 of one account
    walked by hand, stock's 7 extra rows all in non-canonical blocks). Run by the count walk
    only, live only, once it is capped, on a record whose one raw difference is the root
    `totalCount` with stock's above ours', and an operation whose only root is `transfers`
    with a string `accountName` and no argument but `chainId`, `fungibleName`, `first` and
    `after` (`run/orphan_counts.rs`). What is checked, exactly:
    - both sides' counts per chain (the requested chain, or every chain of the graph), with
      the record's account and `fungibleName`; they must sum to the record's two counts;
    - every chain whose counts differ has stock's count above ours' (ours above on any chain
      refuses) and at most 5,000 (a larger chain is "too large to walk");
    - the class's run budget, 20,000 rows a run (both sides; a per-chain count read counts
      one), covers the walks of every differing chain, taken before they start ("budget
      exhausted" otherwise). Stock's reads have their own cap: 200 a run, count reads (one per
      chain, so 20 for an account without `chainId`) and walk pages together, each taken as it
      is made ("stock read cap" otherwise). At the oracle's pace of about one read a second
      that is the class's worst case on stock in a run, about three and a half minutes;
    - on each such chain ours lists exactly its count and both counts hold on every page; a
      page that is empty but says a next page, or a cursor given twice, refuses; every stock
      row in a block ours lists is one of ours' rows there (by block and request key, as
      often as ours lists it);
    - neither side lists one row twice (a row is its block hash, request key and
      `orderIndex`), and stock's list leaves out none of ours' rows, so stock lists exactly
      its count. Stock's list was seen to omit rows its count holds (2026-12-05: a whole
      canonical block); a list that does not cover its own count does not explain it, and
      refuses. Without this, stock skipping a row ours lacks and listing an orphan row twice
      would balance the counts;
    - the stock rows in blocks ours does not list are exactly stock's count less ours' on that
      chain, so stock's count less ours' is exactly the number of those rows;
    - each such block (at most 50 a compare) is known to the node by its hash on that chain
      (the header-by-hash route), at the height stock gives it, and is not the node's
      canonical header at that chain and height, on the branch of the node's cut (one cut for
      the proof, started over once; each lookup takes a step of the orphan classes' run cap
      and counts against the compare's node read cap). Stock's word is used for neither the
      block's height nor its canonicity: a block the node does not know, or knows at another
      height, refuses.
    Anything else (a canonical stock-only block, a gap the orphan rows do not match, a row
    listed twice, a stock list short of its count, a walk without progress, a large chain, a
    spent budget or read cap, a failed read) stays the count walk's capped
    difference, with the class's reason in the note. Ours above stock is never this class.
  The corpus replay met them in `blocksFromHeight` ([graphql.md](graphql.md#blocks-and-network)),
  where `oracle_orphan_dupes` also drops stock's repeated block at one chain and height that
  ours lists once (block roots only: `blocksFromHeight`, `blocksFromDepth`,
  `completedBlockHeights`; the rule is refused on roots other than those and the transaction
  connections): by hash when selected (the node's canonical block there must be ours'),
  else only copies equal on every selected field, with the node holding a canonical block
  there (two blocks at one chain and height cannot both be canonical);
- shifted offset pages: chainweb-data's `/txs/events` offset pages repeat and skip rows at
  page boundaries (its order is height only) and list orphans, so its page at an offset
  starts at another row than ours (`cwd-offset-shift`,
  [operations.md](operations.md#hourly-validation)). The pages around the offset are
  refetched on both sides, and the edge comes from chainweb-data's last fetched page, full
  or short. What is checked, exactly:
  - a row of ours that chainweb-data lacks (above the edge, or on ours' page but not on
    chainweb-data's) is read on the node: block, height, the event's name, params and module
    hash, and the canonical header with its time;
  - a chainweb-data row ours does not list must be in a block the node's canonical header
    does not name;
  - a row that leaves the compare while both sides list it (on another page of the other
    side) must equal the other side's copy on every field. Its other side's copy is matched
    by request key, block and `idx` and is not read on the node;
  - rows both sides list on the compared page, orphans included, stay in the compare as
    usual and are not read on the node;
- missing rows: stock lacks rows the node's `/poll` puts in a canonical block
  (`cwd-missing-node`, `cwd-missing-node-coinbase`, `cwd-events-missing-node`,
  `kdatxs-missing-node`, `kdatxs-events-node`, `oracle-gap`, `graphql-r75-h7-unindexed`,
  `graphql-r75-h7-off-chain`, `graphql-h7-window-referee`). The corpus replay met them in `/v1/txs`
  ([api.md](api.md#compat-notes)) and as funded balance rows stock lacks
  ([graphql.md](graphql.md#accounts)). A row only ours lists leaves only when it is proven
  correct on the node and on the requested page; a third side's word (chainweb-data's
  `/txs/tx` for `cwd-transfers-gap` and `kdatxs-gap`) only names the class. What each proves,
  and what refuses (the record then fails):
  - an account row (`cwd-missing-node`, `cwd-transfers-gap`): the `/poll` entry puts it in its
    block at its height with its `blockTime`, and the event at its `idx` is its
    `<token>.TRANSFER` with its accounts and exact amount; a coinbase row
    (`cwd-missing-node-coinbase`) is proven on the canonical block's coinbase output. Both
    must meet every filter of the request: the account as sender or receiver, `token`
    (default `coin`), `chain`, and `minheight` / `maxheight`; any other parameter refuses;
  - a `/v1/txs` row (`kdatxs-missing-node`, `kdatxs-gap`): every field of the `TxDetail`,
    strictly: `blockHash`, `height`, `gas`, `logs`, `txid` and `continuation` from `/poll`;
    `blockTime` from the canonical header at its chain and height; `code`, `data`, `nonce`,
    `sender`, `gasLimit`, `gasPrice`, `ttl`, `creationTime`, `signers` and `sigs` from the
    signed command in that block's `payloadWithOutputs` (it must hash to the request key),
    and `success`, `result`, `events` (qualified name and exact params) and `metadata` from
    the payload's output, its bytes recomputed up to the header's `payloadHash`. `/poll` does
    not prove `result` or `events`: for older txs it re-renders the result lossily, and it
    re-renders module-reference params (a modref's `refSpec` comes back sorted, where the
    payload output keeps the committed order). A payload output that does not read leaves
    the row unproven (`node-unprovable` on the node pair), never a match. The tx must carry a `<namespace>.TRANSFER` or
    `coin.TRANSFER` naming the account. A continuation refuses (its `initialCode` and
    `previousSteps` come from the defpact's other transactions, which no read proves), as
    does a field missing or not in `TxDetail`, and a fractional or text `creationTime`,
    `gasLimit` or `ttl`;
  - a `/txs/search` row (`oracle-gap`): block, height, result, continuation and `blockTime` as
    above, and `code`, `sender` and `creationTime` from the signed command. The query must
    select it under stock's `LIKE '%term%'`: exactly one `search` term without `%`, `_` or
    `\` that the node's code holds (case-sensitive), `minheight` / `maxheight`, paging. A
    `pactid` query, a `+` in the query, a row with `initialCode` or `previousSteps`, and any
    other parameter refuse;
  - an event row (`cwd-events-missing-node`, `cwd-offset-shift`): `/poll` places it in its
    block; the event at its `idx` in that canonical block's payload output (never `/poll`'s
    re-rendering of the params), its module hash and the canonical header's time. The query must select it:
    `requestkey`, `chain`, `modulename` and `blockhash` exactly, the height bounds, `name` a
    term without `%`, `_` or `\` that the name holds, `param` a term of letters, digits,
    `:`, `.` and `-` that a string param holds, `search` either of those. Any other
    parameter, one given twice, or a `+` in the query refuses;
- wrong counts: stock's `totalCount` disagrees with the rows the node holds
  (`graphql-oracle-count-short`, `graphql-r97-oracle-list-over-count`,
  `graphql-r75-oracle-counts-heights`, `graphql-r58-by-key-extra-row`), stock's
  `transfers(accountName)` count holding each self-transfer twice, settled on both walked
  lists within the count walk's budget (`graphql-stock-self-transfer-count`), and a complete page
  whose count stock gives below its own rows, ours' count equal to its rows and the rows the
  same by identity (`graphql-r60-count-self-consistent`; seen on `isCoinbase: true` pages of
  one block, stock's count 1);
- wrong values: stock's field differs from the node's command or output for that request key
  (`graphql-r62-payload-data`, `graphql-r75-exec-payload-data`, `graphql-cont-payload-data`,
  `graphql-r75-payload-rollback`,
  `graphql-r75-signer-address`, `graphql-r75-nested-order-index`,
  `graphql-oracle-decimal-zeros`), an account guard that references a keyset, which ours
  resolves to a `KeysetGuard` and stock keeps as a `RawGuard` (so stock's guard is `{}` under
  a `... on KeysetGuard` fragment): settled per `fungibleAccount` row only when the node's
  `details` guard there is a keyset reference and its `describe-keyset` has exactly ours'
  keys (compared exactly, duplicates counted) and predicate, rows paired by `chainId` and the
  reads charged to the run's node budget (`graphql-keysetref-guard`), and signer order (`cmd.signers`: stock lists one
  transaction's signers in another order; the node's command order and ours agree, 1 record,
  read on the node; no allowlist rule covers it, so a repeat shows as unexplained in a compare
  run). The fields are listed in
  [graphql.md](graphql.md#transaction-fields-where-stock-differs-from-the-node); in `/v1/txs`,
  kda-txs also pairs a request key with another transaction's details
  ([api.md](api.md#compat-notes));
- failed transactions: stock keeps the Pact error as produced at execution time (a `callStack`,
  a source position in `info`), while the node serves the stored output. Accepted by a
  ruling of 2026-11-19, with the node as the reference; the harness does not read the node per
  record for these (`failed-tx-callstack`, `failed-tx-error-info`). Only a `callStack` stock has
  and ours lacks, and an `info` where ours answers the node's `<toplevel>:0`, are accepted;
  ours having a `callStack`, or any other `info` of ours, is reported. Narrowed on
  2026-12-04 (`not_on_bound_node`): neither entry applies to ours against the node on
  `/txs/tx` and `/txs/txs` when the node side is the bound payload output, which holds the
  full failure, so a cut-down failure from ours is a diff there;
- stale supply: stock's `networkInfo.coinsInCirculation` is lower while the node's tip is above
  stock's own `lastBlockHeight` (suite rule `networkInfo-coins-stale`).

Accepted on node samples taken when the rule was made, not on a per-record read: the signer
`scheme` stock answers as `""` (`graphql-r58-oracle-empty`) and the nonce whose inner quotes
stock strips (`graphql-r60-oracle-strips-quotes`); see
[graphql.md](graphql.md#transaction-fields-where-stock-differs-from-the-node).

Stock crashes where ours answers (final cycle 2026-11-27: 61 rows in 7 groups; run 2 met
them too), classified by hand, with no allowlist rule:

- `node` / `nodes` with a `Transaction` id that pairs a block with a transaction from another
  block: stock fails with `Abstract type "Node" must resolve to an Object type`, ours answers
  `null`. On the node, the transaction of the case checked is in another block than the one
  its id names, so `null` is right;
- `completedBlockHeights` requests where stock answers `INTERNAL_SERVER_ERROR` and ours
  answers.

Not accepted: entries without a node read are open and their differences are reported
(`cwd-hole-tx-au4cjml8`, `cwd-hole-txs-au4cjml8`, `cwd-hole-events-7392263`,
`kdatxs-gap-cont-d7bf62`, `oracle-event-order`). Open entries, our own defects and known gaps
match nothing.

## Real-traffic replay

Real production requests were replayed against kda-indexer and the stock service of each
route, and the full answers compared. [replay-comparison.md](replay-comparison.md) has the
conditions (what was replayed, the window, the sampling, the stock reference and how
differences were classified), the results and what was not covered. In short:

- **24-hour live replay at the cutover** (2026-11-28 09:29:57Z to 2026-11-29 10:00Z): 5,195
  sampled requests in 25 hourly checks; 7 unexplained differences, all explained, none wrong
  data from kda-indexer. Our indexer followed all 20 chains every hour with no hash mismatch.
- **Corpus replay** of the November traffic corpus (results as of 2026-11-25): 43 kinds of
  difference, 4 fixed in ours, 2 open on our side at the time, 4 not settled; the rest are the
  documented differences above, where ours follows the node or both answers are acceptable.
- **Not covered by either:** pages after the first (each side's cursors are private), the
  pages of a large block list after the first, routes and argument shapes no client called in
  the window, and subscriptions.
- **Client documents stock refuses too.** Ours' first GraphQL page answered with a 4xx is
  the unexplained `/~graphql-first-page-fault`, with one exception: every error is coded
  `GRAPHQL_VALIDATION_FAILED` and the checker proves the document invalid against the
  vendored stock schema (`crates/kdx-graphql/schema/kadena-graph.graphql`), e.g.
  `{ networkInfo { version } }`, where stock has only `apiVersion`, and against our own
  schema by the same rules. That is `allowlisted`
  (`graphql-stock-invalid-query`). On a replica pair the peer must refuse the document the
  same way. A refused document of one of our extensions, e.g. `transactions(isCoinbase: true)`,
  is valid on our schema and stays unexplained: stock refuses it, but ours should not. The checker only proves rules it can settle from the
  schema's types (unknown field, argument, type or fragment, a leaf or composite selection
  mismatch, a missing root type). Any other 4xx, mixed or missing codes, or a document valid
  against either schema stays unexplained.
- **A document over stock's complexity limit.** Stock refuses a document that costs more than
  4000 with HTTP 500, `INTERNAL_SERVER_ERROR` and a fixed message, and ours does the same on
  purpose ([graphql.md](graphql.md)). A 5xx of ours is `a-error`, with one exception: the
  answer is exactly that refusal (its only error, no data), and the checker's own cost of the
  document with the request's variables is over the limit. That is `allowlisted`
  (`graphql-stock-complexity-refusal`, `/~graphql-stock-complexity-refusal`). On a replica
  pair the peer must refuse it the same way; on a stock pair stock must not have answered
  anything else (stock down says nothing); the node pair has only the cost. A cost of 4000 or
  less, or one that is not stock's own (a document that breaks the stock schema, or that ours
  prices differently on purpose, such as `last: 0` beside a `first`), stays `a-error`. No data
  is compared, so the hourly check counts it as `refused-as-stock`, not as compared. The cost
  code is the server's (`crates/kdx-graphql/src/stock_limits.rs`), so an error in the port
  itself would show in neither; its cases are checked against stock's own libraries
  (`scripts/stock-schema/oracle.js`).

## Replica pairs

A replica pair compares ours with a peer host of our own build. When the two answer
differently, the node referee checks each side's rows on the node and names the host that
is wrong (`host-divergence:a` or `host-divergence:peer`), or says it cannot
(`node-undecided`). Every one of these classes is an unexplained difference: the referee
can name a host, never clear a difference.

- **Balances get a few seconds.** Two hosts on one tip can count a block's reward some
  seconds apart. When the two answers differ in balances alone (`balance`, `totalBalance`) at
  one stable tip, they are read and compared again up to 3 times, 3 seconds apart. Equal then
  is `replica-settled` (timing, with the first difference on the record); a difference that is
  still there goes to the referee and stays unexplained. So does the first difference when no
  re-check completes: a side fails, times out or throttles, a node read stays incomplete, or
  the tips keep moving. The record then holds that first difference and how the re-check ended.
- **Row-level proof does not prove the list is complete.** For a GraphQL list the referee
  proves that each listed row is the node's, with the same checks as the window referee. It
  does not prove that the list holds every row, is in order or keeps its `first:`/`last:`
  limit. A host named because it lacks a row the other lists is an attribution, not a proof.
- **`peer-lagging` is coverage loss.** A balance-bearing operation is not compared while the
  peer lags the node by more than 20 blocks. The gate looks at lag only; the gates on dirty
  balance rows, the drain and not ready are still to come. The hourly check's v2 verdict
  counts `peer-lagging` and `peer-error` items separately and is INCONCLUSIVE when they reach
  10% of the items with a replica pair (docs/operations.md, "v2 verdict (shadow)").
  v2 is written to `hourly-v2-<hour>.json` beside the hourly report, and the summary compares
  v1 with v2 per hour over the last 24 hours (docs/operations.md, "v2 verdict (shadow)").
- **The REST referee is capped** at 200 refereed differences per run (each at most seven node
  reads). Past the cap a difference stays `node-undecided`.
- **Node read budgets.** The REST row checks have their own budget
  (`node_rows_reads_per_hour`). The GraphQL node checks are capped at 300 node reads per check
  and share the GraphQL run's node budget with the window referee. When a budget runs out, a
  later item is not compared (`node-unprovable`), never a difference.
- **The hourly check clears a re-checked difference only when the pair that differed now
  compares equal** (or allowlisted). A re-check where that pair fails, lags or is not compared
  leaves the difference unexplained.

## Node checks of REST lists

On the node pair (`["compat", "node"]`), the rows of ours' `/txs/account`, `/txs/events`,
`/v1/txs`, `/txs/search` and `/txs/recent` answers are checked on the node itself
(docs/operations.md, "Node row checks"). Classes, shared with the GraphQL node pairs:
`node-diff` (ours provably differs from the node: unexplained), `node-unreachable` (the
node is down or errors: not compared) and `node-unprovable` (cannot be proven, or the read
budget is spent: not compared). A row the query provably does not select, or one that breaks
ours' contract, is `node-diff`; a row whose selection cannot be told here is never counted
as proven.

- **`/txs/tx` and `/txs/txs`.** The same pair compares the request key's row against the
  node's projection: `/poll` places it, the canonical header gives the block fields, the
  signed command in that block's `payloadWithOutputs` the command fields, and `result`,
  `events`, `continuation`, `gas`, `logs` and `txid` come from the payload's output, its
  bytes recomputed up to the header's `payloadHash`. `/poll` serves them only when that
  output does not read or does not hash to the header. Ours' events and continuation are
  compared exactly there, a module reference's `refSpec` order included, and the allowlist
  entries marked `not_on_bound_node` (`failed-tx-callstack`, `failed-tx-error-info`) do not
  apply. When these fields are `/poll`'s, a difference only its re-rendering can make is
  `node-unprovable`, never a match and never a diff: a failure's `callStack` or `info`, a
  `refInfo` missing on the node side, or a `refSpec` order in the events or the
  continuation. Any other difference, inside `result` too, stays a diff. Every other pair
  compares a `refSpec` as a set (`normalize`):
  the stock pairs (chainweb-data, kda-txs and stock against the node), whose order is a
  stock-compat matter, and the referees whose other side is `/poll` or a stock row (offset
  shift, events gap, orphan pair, the kda-txs tie-break).

- **Read budget.** `node_rows_reads_per_hour` (compare config, default 3,000) bounds the
  node reads of the REST row checks only: `kda-compare run` refills it each hour, and one
  `replay-batch` (one hourly check) has it once. It is their own budget: the GraphQL window
  referee never draws on it and keeps its behaviour from before these checks (bounded by its
  per-compare cap only, no run-wide cap), so a spent row budget never turns a window
  difference the referee explains into an unexplained one. `node_rows_item_reads` (default
  60) bounds one item's row check; fewer rows are sampled where each needs its block.
  Hitting either is `node-unprovable`, never equal, also when some of the item's rows were
  checked before the budget ran out.
- **Ours not 2xx.** A 5xx from ours (or a failed fetch) is `a-error`, ours' error, before
  any row check, on every pair. Two exceptions. A `/txs/account`, `/txs/events` or
  `/txs/search` request whose single `limit` is a negative integer, answered 500 with the
  body exactly `Something went wrong`, is chainweb-data's own answer, which ours copies on
  purpose; it is `allowlisted` (`stock-negative-limit-500`). A `/txs/search` answer over
  ours' 8 MB response cap, refused `503 response larger than 8 MB: narrow the query`, is
  `allowlisted` (`search-response-cap-refusal`, `/~search-response-cap-refusal`) when it is
  that exact refusal and all of this holds: ours serves the same rows in pages of 25, each
  row once and none the query provably does not select, and together they are over the cap;
  on a replica pair the peer refuses the request the same way; on the node pair a sampled
  part of those rows (evenly spaced, at most 19 with the default `node_rows_item_reads`)
  passes the row checks above, every sampled row proven. A sampled row the node contradicts is
  `node-diff`, a failed node read `node-unreachable`, a spent read budget or a row the node
  cannot prove `node-unprovable`: never accepted. Rows outside the sample are not checked
  against the node. The size proofs of one run (one `replay-batch`; each hour of `kda-compare
  run`) read at most 200 pages over all requests and pairs, and a refusal past that stays
  `a-error`. A small answer refused, a request for 25 rows
  or fewer, a peer that serves it or fails in another way, and a stock pair stay `a-error`.
  When ours' search gate refuses a page the item is `a-search-busy`. No answer is compared, so
  the hourly check counts it as `refused-over-cap`. Any other 5xx, body or `limit`
  stays `a-error`. A 1xx, 3xx or 4xx is `node-unprovable`, counted as `ours_not_2xx`. A 4xx
  from ours on a request the access log recorded as 2xx is therefore only counted as
  `ours_not_2xx`, not failed; comparing the replay's status against the access-log status
  (2xx then, 4xx now: ours' error) is a follow-up.
- **`/txs/recent` completeness is opportunistic** in the replay: the window above ours'
  lowest listed height is skipped within 5 heights of the node's tip, which is where live
  answers nearly always are. Each item's window outcome is counted in the hourly row stats;
  completeness itself is carried by the E1 probes.

## Golden corpus

Once the stock services are gone, a fixed set of answers that can no longer change on the
chain keeps their evidence: the golden corpus (checker-after-oracles design, D). Any change in
ours' answer to one of them is a regression, or a deliberate fix that a reviewed manifest entry
names. The corpus holds captured client requests and answers: it lives on the hosts only,
never in this repository. The repository keeps the golden-update manifest
(`compare/golden/manifest.toml`), which holds ids and hashes only.

**What qualifies.** `kda-compare golden classify` keeps a captured item only when all of
these hold; every rejection is counted by reason in `classify.json`:

- **Immutable.** The capture's filter still accepts the request (REST `/txs/tx` and `/txs/txs`
  by one request key; GraphQL `transaction` by request key, `block` by hash, short
  `blocksFromHeight` ranges with an end height), the bound was at least 1,000 heights below the
  tip, and no height in either answer is above it. Anything tip-relative or account-state is
  rejected, whatever its pins: balances, `lastBlockHeight`, `networkInfo`,
  `completedBlockHeights`, `/txs/recent`, `/stats`, `/coins`, latest-N lists, an answer with a
  balance or confirmations key. Every GraphQL document that selects `crossChainTransfer` is
  rejected (`caveat`, set by the capture's own filter): the field is `null` until the
  continuation lands, at any later height on another chain, and a complete transfer cannot be
  told from one a later block still changes, so cross-chain transfers stay out of the corpus.
  (REST `/txs/tx` answers carry only the transaction's own continuation state, which does not
  change.) An empty 2xx answer and a 404 are rejected: a later block can fill them in.
- **Stock-confirmed.** Ours and stock answered the same status and the same body (keys
  sorted, numbers as written) when captured.
- **Node-verified.** A 2xx answer goes through the compare config's node pairs
  (`[<ours>, "node"]`, the same checks as the hourly replay) and must be `match` on at least
  one and on every node pair. Ours' answer at classify time must still be the captured one, so
  the node judged the answer that becomes golden. A 4xx edge answer (a malformed key, a short
  search string) has no fact for the node to prove; it is kept on stock confirmation and the
  live check.

**Build or update the corpus** (an operator, on one host, then copy the directory unchanged to
every host so that all hosts replay the same corpus):

1. Capture while stock still runs (docs/operations.md, "Golden capture").
2. Write a compare config whose pairs are only ours against the node, for example
   `pairs = [["compat", "node"], ["gql", "node"]]`, with ours' compat and GraphQL targets.
3. Run `kda-compare --config <that config> golden classify --capture <capture dir> --out <corpus dir>`.
   It writes `corpus.jsonl` (one entry per line, sorted by id), `shapes.json` (the E6 shape
   catalogue), `manifest.json` (the sha256 of both files and of every entry's answer) and
   `classify.json`. Keep the directory private (it is created 0750, files 0640) and outside
   the repository.
4. Pin it: set `golden_manifest_sha256` in the compare config to the sha256 of
   `manifest.json` (`sha256sum manifest.json`). `golden replay` refuses an unpinned corpus or
   one whose manifest hashes otherwise (`golden-config`, a config FAIL), so a consistent but
   different corpus (smaller, or another host's) is caught too.
5. Set `golden_dir` in the hourly check's config to the directory. It has no default: unset,
   the golden family is off and the v2 verdict stays INCONCLUSIVE (`floor-golden`).

Size caps: a load reads at most 64 MiB of `corpus.jsonl` (`MAX_CORPUS_BYTES`), 16 MiB of
`manifest.json` and of `shapes.json` (`MAX_SIDE_FILE_BYTES`) and 100,000 entries
(`MAX_CORPUS_ENTRIES`); over a cap is a corpus error (config FAIL), and classify and update
refuse to write such a corpus.

Never edit `corpus.jsonl` or `manifest.json` by hand: a changed entry, a changed file or a
manifest that does not list exactly the entries is a corpus error, and every hour's v2 verdict
FAILs (`config-error`) until the directory is rebuilt or restored. Rebuild from a capture with
step 3 into a new directory, then swap it in on every host together with its new pin
(`golden_manifest_sha256`).

**Hourly replay.** The hourly check runs `kda-compare golden replay` on a slice of
`golden_slice` entries (default 100). The slot is the hour since the epoch, so consecutive
hours walk the whole corpus; a corpus of N entries is replayed once every `ceil(N / 100)`
hours. `golden_slice` must be an integer of at least the floor of 50 (checked at config load).
Ours is the A side of the compare config's `[<ours>, "node"]` pairs (loopback), passed by
name, so a replica peer of the same kind is never replayed as ours; without such a pair, or
with two for one API, the replay does not run. A replay that does not run or exits nonzero
with no lines is INCONCLUSIVE with the code `golden-replay-error` and its reason (any diff it
did print still FAILs). Classes, pair `<ours>/golden`:

| Class | Meaning | v2 |
|---|---|---|
| `match` | Same answer hash as the corpus | equal |
| `golden-diff` | The answer changed, or ours gives back an answer the running build's golden-update manifest replaces ("superseded answer returned": a revert of a reviewed change) | unexplained (FAIL) |
| `shape-diff` | The answer changed and breaks the E6 shape catalogue (a status, key or type stock never answered, or a key stock always had is missing) | unexplained (FAIL) |
| `allowlisted` | The change is a golden-update manifest entry of the running build | allowlisted |
| `a-error` | Ours failed (transport, 5xx, a GraphQL error) | ours-error (FAIL) |
| `golden-shed` | Ours' designed load shedding (429, the busy 503s, the GraphQL limit) | not compared |
| `golden-config` | A corpus or manifest error, or an update that cannot apply to this build | config-error (FAIL) |

The golden family counts only outcomes whose A is one of ours' targets. Its floor is 50
compared entries per hour (below: INCONCLUSIVE, `floor-golden`), and compared entries top up
the total floor in quiet hours.

**A deliberate change to old answers** (PR #87, `creationTime`, is the example) needs an entry
in `compare/golden/manifest.toml` in the same pull request: the entry id, the corpus hash, the
new hash (both are in the hour's `golden-diff` record), the reason and the pull request number.
The manifest is compiled into kda-compare, and an entry applies only when ours' `/metrics`
reports the same git sha (`kdx_build_info`) as kda-compare's own build, from a clean tree. On a
build mismatch the change is `golden-config`, never `allowlisted`. With the build matching,
ours answering the entry's old hash is a `golden-diff` (the reviewed change was reverted),
never a `match`. With ours' build unknown (`/metrics` unreadable, or kda-compare not built
from a clean tree) that old hash is `golden-config`; only a known other build (a deploy not
restarted yet) keeps it a `match`. Updates chained on one id (A to B, then B to C) while the
corpus still holds A are a config error naming the id, until `golden update` has run.

**Carry the change into the corpus** once the build is deployed (stock is no longer needed):

```
kda-compare --config <compare config> golden update --corpus <corpus dir> --out <new dir> \
  --ours-metrics http://127.0.0.1:<admin port>/metrics [--rest-ours <name>] [--gql-ours <name>]
```

It needs the source corpus to verify and to match the config's `golden_manifest_sha256`, and
ours to run this kda-compare's clean build. Each ours target (named, or the one of its kind)
must be the A side of a `[<ours>, "node"]` pair, or the command refuses to run. For every
entry the build's manifest replaces (same id, the corpus hash as `old_sha256`; a chain of
updates is followed to its last `new_sha256`, the only answer read and verified) it re-reads
ours and keeps the entry with the new answer only when ours answers that `new_sha256`
exactly (before and after the node check),
the answer still passes the immutability rules (filter at the entry's bound, no caveat,
nothing tip-relative, no height above the bound, a non-empty 2xx JSON answer without GraphQL
errors) and the config's node pairs verify it as classify does. Otherwise the entry is dropped,
with its reason, in the printed report. Every other entry is copied as is. The new corpus is
written to a staging directory beside `--out`, synced, verified and renamed to `--out` in one
step (`--out` must not exist; nothing is left behind on an error), and the report prints its
`manifest_sha256`. Copy the new directory to every host, then set `golden_dir` and
`golden_manifest_sha256` to it together.

**Shape catalogue (E6).** `shapes.json` holds, per captured shape, the statuses stock
answered and, per JSON path, the value types stock used and the keys it always sent. It is
learnt from every whole stock answer of the capture, kept or not. Today it is checked on the
golden slice's changed answers only (to tell `shape-diff` from `golden-diff`). Checking every
sampled answer of the hour against it (the full E6 catalogue check) is a follow-up: it needs
ours' bodies from `replay-batch`.

## What is not compared

- **chainweb-data backfill time, CPU and disk IO:** not measured.
- **GraphQL indexer memory:** not measured. Its disk was measured (`du -sb` of its Postgres data
  directory, one copy, 2026-11-30).
- **Same hardware for the GraphQL baseline:** the GraphQL indexer runs on different, remote
  hardware; only kda-indexer and chainweb-data share a host.
- **Cold cache:** the harness reads a warm, running system. The first read of a heavy account
  after a restart is slower than the numbers above.
- **Load:** these are paced reads. A one-hour load test ran inside the final validation; its
  hour is excluded from the latency above, and its results will be published with the final
  summary.
- **A purpose-built benchmark** (same queries, same host, same concurrency against kda-indexer and
  chainweb-data) runs after the final validation and will replace the harness numbers in the
  headline.
