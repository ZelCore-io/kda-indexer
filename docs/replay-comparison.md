# Replay comparison with the stock indexers

kda-indexer replaces three stock services: the Kadena GraphQL indexer
(hack-a-chain-software/indexer-kadena), chainweb-data (the REST `/txs/*`, `/stats` and `/coins`
routes) and the kda-txs service (`/v1/txs`). To check that it answers as they do, real
production requests were replayed against kda-indexer and against the stock service of each
route, and the two answers were compared. The rule is to match stock, except where stock is
plainly wrong; where the two differ, the chainweb node decides.

This page covers two replays:

1. **The 24-hour live replay** at the production cutover, 2026-11-28 09:29:57Z to
   2026-11-29 10:00Z. These are the newest results.
2. **The corpus replay** of the November traffic corpus (captured 14 to 21 November; results
   as of 2026-11-25), followed by a reduced endpoint-suite cycle on 2026-11-27. It found the
   43 kinds of difference catalogued below.

[comparison.md](comparison.md#differences-from-the-stock-indexers) lists every accepted
difference; [graphql.md](graphql.md) and [api.md](api.md#compat-notes) describe each field.

## Conditions

| | 24-hour live replay | Corpus replay |
|---|---|---|
| What was replayed | Real production requests that kda-indexer served, read from its request log ([operations.md](operations.md)) and replayed against ours, the stock service of the route and the node. | The anonymized corpus in [tests/corpus/traffic-2026-11](../tests/corpus/traffic-2026-11/README.md): each distinct request, replayed exactly as the client sent it. |
| When | 2026-11-28 09:29:57Z to 2026-11-29 10:00Z (25 hourly checks). Each hour's sample was replayed starting a few minutes after the hour ended, within a 50-minute run, so up to about two hours after the client was served. | Captured: GraphQL 2026-11-16 13:11 to 2026-11-18 13:19 UTC, REST 2026-11-14 to 2026-11-21. Replayed in three runs up to 2026-11-25. Endpoint-suite cycle on 2026-11-27. |
| Sampling | Each hour: one request of every distinct query shape (route and query-parameter names; for GraphQL the document and its variable names), then random requests up to **300 per route**, at most **2,000 per hour**. Identical requests are replayed once. Only GET/HEAD REST requests and GraphQL documents whose every operation is a query; loopback clients (the check's own replays) are skipped. | Nothing sampled: every distinct request (93,406, standing for 371,519 real requests). The suite cycle took up to 1,000 cases per light endpoint, plus a sample of the heavy endpoints. |
| Concurrency and rate | **2 requests compared at a time.** Rate caps towards stock: chainweb-data 1 request/s, kda-txs 2/s, the GraphQL indexer 1/s. A request that differs is asked again once after 30 s. One 50-minute deadline per hour; the rest of the sample is "not run". | Paced per target; the suite cycle sent at most 2 requests/s to stock. |
| Stock reference | The production stock services. For GraphQL, the reference changed on 2026-11-29 to a second stock instance (see [After the window](#after-the-window)). The deployed commit of each stock service was not recorded; the stock source cited in these docs is indexer-kadena commit `90a4be1`. | The same production stock services, plus a chainweb-data test instance for `/txs/recent` (its cache refresh queries were hung, see #36). |
| Chain data | Both sides index Kadena mainnet (20 chains) from chainweb nodes, and the node is the referee for disputed rows. Answers near the tip can move between the original request and the replay; the timing class and the re-check absorb that. | Same. |
| Build of ours | The cutover build, then `22a864c` (deployed in the 10:00Z hour), then `2a66085` from 17:45Z on 2026-11-28. | Release candidates up to 2026-11-25; the suite cycle ran `9b96aba` (first rows `7db6e5b`). |

The live check is [scripts/hourly_check.py](../scripts/hourly_check.py), driving
`kda-compare replay-batch`; its settings are those of
[packaging/config/hourly-check.toml.example](../packaging/config/hourly-check.toml.example).

### How answers are compared

Every answer is compared as full JSON: every field, every row, the status code and the
GraphQL `errors` array. The compare fails closed: two answers are equal only when the bodies
are equal after the documented normalizations (float tolerance, decimal text, key order inside
JSON texts). A shorter list shows as missing rows, and a list in another order shows as a
difference. Comparing by position can over-report differences, but it cannot hide one.

### How differences are classified

| Class | Meaning |
|---|---|
| Equal | The two answers are equal. This includes an old transaction whose command the node re-encodes, when every compared field agrees. |
| Allowlisted (known difference) | A documented, accepted difference: an entry of [compare/allowlist.toml](../compare/allowlist.toml), each described in [comparison.md](comparison.md#differences-from-the-stock-indexers). Includes the stock faults the node disproves for that record. |
| Known gap | A documented gap on our side. |
| Timing | A tip race, a balance row read while the balance drain still had it stale, or a difference that the re-check 30 s later found equal or allowlisted. |
| Unexplained | Any other difference. It fails the hour, and each one was investigated by hand. |
| Ours error | Ours failed where stock answered. Fails the hour. |
| Stock unavailable | Stock failed or timed out. Not counted against us. |
| Not compared | No stock pair for the request, a bad request, a paused target, or the deadline was reached. |

An hour **passes** when it has no unexplained difference and no ours-error, every chain stays
within 20 blocks of the node, no chain halts or shows a hash mismatch, the service does not
restart, and no route answers more than 0.5% 5xx. An hour with no failure but fewer compared
requests than 200 (or 60% of the sample, whichever is higher) is **inconclusive**; quiet night
hours were accepted on that coverage floor only.

### What was not covered

- **Pages beyond the first.** Each request is replayed as the client sent it, so only the page
  the client asked for is compared. A later page carries a cursor issued by one side, which the
  other side cannot read: stock's cursors are refused by ours, and ours by stock (in the live
  replay a client paging with our token made stock answer 500). Paging each side to its last
  page with its own cursors was never compared.
- **Large block lists.** A nested `Block.transactions` list of a block with more transactions
  than the page was compared on its first page only (515 records in the corpus replay).
- **Routes with no traffic.** Only what clients sent is sampled. Routes and argument shapes
  nobody called in the window were not compared. GraphQL subscriptions (websocket frames),
  mutations and any POST other than GraphQL are not replayed.
- **Requests stock could not answer.** `nonFungibleAccount` (stock crashes), `/txs/search`
  (stock hangs), chainweb-data `/txs/recent` (a stale stock cache) and the chainweb-data stats
  routes had no stock pair; heavy GraphQL requests in the suite cycle mostly hit stock's 504
  at 30 s.
- **The bytes served.** The replay judges the answer to the same request at replay time, not
  the bytes the client got.
- **Lists compared by position.** `balance(...)` edges, `/v1/txs` and nested block
  transactions are compared row by row in order, so an order difference shows as a content
  difference until it is re-matched by key.

## 24-hour live replay

**Result:** 25 hourly checks: 7 passed, 12 were accepted as quiet hours (coverage floor only)
and 6 failed. All 7 unexplained differences were explained, and none was wrong data from
kda-indexer. Our indexer followed all 20 chains every hour with 0 hash mismatches and no
unplanned restart. No rollback was needed.

| | Requests |
|---|---:|
| Sampled | 5,195 |
| Equal | 2,464 |
| Allowlisted | 2,219 |
| Timing | 299 |
| Unexplained | 7 |
| Not compared | 206 |

### By hour

| Hour (UTC) | Verdict | Sampled | Equal | Allowlisted | Timing | Unexplained | Not compared | Note |
|---|---|---:|---:|---:|---:|---:|---:|---|
| 11-28 09 | fail | 106 | 54 | 50 | 0 | 2 | 0 | Checker false flag: an old transaction's re-encoded command with no field difference was counted as unexplained (checker fixed in #78). |
| 11-28 10 | fail | 179 | 93 | 75 | 10 | 1 | 0 | A stock-format paging token answered 400 on ours (fixed in #79), and a restart to deploy `22a864c`. |
| 11-28 11 | pass | 207 | 119 | 67 | 21 | 0 | 0 | |
| 11-28 12 | pass | 203 | 106 | 82 | 15 | 0 | 0 | |
| 11-28 13 | quiet hour | 177 | 82 | 87 | 8 | 0 | 0 | |
| 11-28 14 | quiet hour | 155 | 92 | 61 | 2 | 0 | 0 | |
| 11-28 15 | fail | 217 | 120 | 93 | 3 | 1 | 0 | The same checker false flag as at 09 (fixed in #78). |
| 11-28 16 | pass | 260 | 191 | 66 | 3 | 0 | 0 | |
| 11-28 17 | fail | 502 | 169 | 314 | 19 | 0 | 0 | Planned restart only: deploy of `2a66085` at 17:45Z. |
| 11-28 18 | pass | 405 | 144 | 259 | 2 | 0 | 0 | First full hour on `2a66085`. |
| 11-28 19 | quiet hour | 197 | 101 | 77 | 19 | 0 | 0 | |
| 11-28 20 | pass | 215 | 133 | 63 | 19 | 0 | 0 | |
| 11-28 21 | pass | 208 | 116 | 90 | 2 | 0 | 0 | |
| 11-28 22 | quiet hour | 184 | 104 | 67 | 13 | 0 | 0 | |
| 11-28 23 | quiet hour | 191 | 105 | 66 | 20 | 0 | 0 | |
| 11-29 00 | quiet hour | 178 | 106 | 61 | 11 | 0 | 0 | |
| 11-29 01 | fail | 188 | 94 | 77 | 15 | 2 | 0 | A client paged with our token; stock cannot read our tokens (500 on replay); ours answered 200, correctly. A checker rule for this is open. |
| 11-29 02 | pass | 209 | 124 | 66 | 19 | 0 | 0 | |
| 11-29 03 | quiet hour | 150 | 88 | 59 | 3 | 0 | 0 | |
| 11-29 04 | quiet hour | 140 | 82 | 58 | 0 | 0 | 0 | |
| 11-29 05 | quiet hour | 125 | 44 | 60 | 21 | 0 | 0 | |
| 11-29 06 | quiet hour | 119 | 30 | 68 | 21 | 0 | 0 | |
| 11-29 07 | quiet hour | 155 | 51 | 83 | 21 | 0 | 0 | |
| 11-29 08 | quiet hour | 163 | 71 | 70 | 21 | 0 | 1 | |
| 11-29 09 | fail | 362 | 45 | 100 | 11 | 1 | 205 | GraphQL `pactQuery`: the overloaded stock reference gave a bad answer on replay; asked again afterwards, ours equalled both stock GraphQL instances. 205 not compared: stock took 2.5 to 6 s per request. |

### Service during the window

- Our REST listener served 52,383 real (non-local) requests in the window. Errors: 146 × 429
  and 1 × 503, all before the 17:45Z deploy of `2a66085` (a burst pager without queueing, and
  the heavy queue of wallet `/v1/txs` calls). After 17:45Z: 0 × 429, 0 × 5xx and 0 paging-token
  400s.
- Fixes shipped during the window: #78 (the checker false flag), #79 (accept stock-format
  paging tokens), #80 (search queued per client, heavy queue depth 32), and a larger per-IP
  burst.
- From 2026-11-29 09:12Z the public GraphQL endpoint (the one the kadscan explorer reads) is
  served by kda-indexer.

### Cross-checks on the node

- **`/txs/account`:** for 13 request paths where stock looked wrong (44 disputed rows), three
  chainweb nodes agreed on every row and ours matched them every time. Each stock
  chainweb-data instance was wrong in its own way.
- **`lastTokenPriceInKda` for zUSD:** ours answered 191.496 (KDA / zUSD on the last swap of
  the result list), stock 192.713. On a two-hop swap stock divides by the first non-KDA leg
  (`kb-USDC`), which is a stock mistake ([graphql.md](graphql.md#token-price)).

### After the window

- **New stock reference.** On 2026-11-29 the GraphQL reference changed to a second stock
  instance. Against it the replay found that stock answers
  `transaction(requestKey: <coinbase reqKey>)` with that coinbase transaction, where ours
  answered `null`. PR #81 fixed this: a coinbase's request key now answers that coinbase, in
  the shape `transactions(isCoinbase: true)` lists it ([graphql.md](graphql.md#transactions-events-and-transfers),
  `transaction(requestKey)`).
- **One edge case remains, a stock quirk.** The first blocks of chains 10 to 19, at height
  852054 where those chains start, all carry the same coinbase `reqKey`
  (`DldRwCblQ7Loqy6wYJnaodHl30d3j3eH-qtFzfEv46g`). Stock answers one of the ten (chain 12's);
  ours answers `null`. Recorded as a known difference.
- **REST `/txs/txs?requestkey=<coinbase reqKey>`:** both sides answer 404 `Tx not found`.
- **Root `transactions` order.** Ours lists newest first by block (height, then chain, then
  the rows of one block in reverse node order); stock lists by the transaction's own
  creation time. Across chains the two orders interleave the rows differently
  ([graphql.md](graphql.md#schema), Row order).

### Open items

- A checker rule for stock failing on our paging tokens (the 11-29 01 hour).
- `/txs/events` with a parameter search can time out at 5 s.
- A count of websocket protocol errors (`ws_message`: 5 of the first 9 websockets) to watch.
- A per-client in-flight cap (a later PR).

## Corpus replay

Results as of 2026-11-25, from an independent audit of the replay; the endpoint-suite cycle of
2026-11-27 is [below](#endpoint-suite-cycle-2026-11-27).

| Kinds of difference | Fixed in ours | Documented | Not documented | Ours wrong, open | Not settled |
|---:|---:|---:|---:|---:|---:|
| 43 | 4 | 37 | 2 | 2 | 4 |

"Documented" means described in the public docs. It does not mean fully compared: some
documented kinds (#7, #37) are still not fully compared.

**Verdict of the audit.**

- **Detecting differences is sound.** Every response is compared as full JSON and the compare
  fails closed. Comparing by position can over-report differences, but it cannot hide one.
- **Explaining and closing them was not sound yet.** Most remaining differences were closed by
  one-off scripts that lived only on the test host and were never reviewed, and a few labels
  contradicted the harness's own rules. Two kinds of check were never done: pages after the
  first, and the sets inside paged block lists. At the audit, 24 of the 43 kinds were not in
  the public docs; the docs now cover all of them except the 2 not classified yet (#38, #39).

### Method

Each distinct request of the corpus was replayed as the client sent it to both sides,
kda-indexer and the stock service of the route, and the full answers were compared as
described under [How answers are compared](#how-answers-are-compared). The differences were
then closed in four ways: reads on the node (its canonical headers, `/poll` and `/local`),
written rulings, set re-checks with one-off scripts that are not in the repository, and, for
the 336 `/v1/txs` records of the first run, pattern matching against an earlier triage with no
per-record read. Four differences are not settled (#7, #37, #38, #39). Requests the stock side
could not answer were replayed on ours alone, and ours' rows were checked on the node.

Balances were checked separately: every account was scanned and its balance rows compared with
the node, except the 489 `lago` rows and the 23 rows with non-ASCII module names, which the
node cannot read (#40, #41). The 16 `balance` differences closed as tip races were closed
weakly: "ours now equals stock's value" does not tell a tip race from a stale row of ours that
was fixed later.

"Distinct" counts distinct requests; "7 days" counts the real requests they stand for
(GraphQL 16 to 18 November, REST 14 to 21 November).

### Coverage by family

| Family | Distinct / 7-day requests | Compared with stock | Checked on node | Not compared |
|---|---:|---|---|---|
| `blocksFromHeight` | 67,965 / 77,853 | all | every block: 63,582 ok, 0 bad | nested lists in 515 records |
| `transaction` | 16,845 / 34,399 | all | – | about 327 first-run differences not itemized |
| `transactions` | 5,207 / 45,596 | all; `isCoinbase` re-run live | – | coinbase `gasLimit` fix not replayed |
| `transfers` | 554 / 619 | all | – | 44 differences never classified |
| `balance(...)` | 350 / 371 | all, by position | all accounts, except 489 `lago` and 23 non-ASCII rows | – |
| `fungibleAccount` | 353 / 373 | all | all accounts (same exceptions) | – |
| `nonFungibleAccount` | 354 / 374 | none (stock crashes) | none | **never** |
| `lastTokenPriceInKda` | 49 / 242 | 15 (34 stock 504) | – | served version not replayed |
| `pactQuery`, `__schema`, `networkInfo` | 34 / 136 | all | tip rule | – |
| `blocksFromDepth`, `completedBlockHeights`, `events` | 7 / 26 | all | – | 5 differences never classified |
| REST `/v1/txs` | 1,598 / 28,322 | all (48 h by key; the rest by position) | one-side rows (15) | 336 differences only matched by pattern |
| chainweb-data `/txs/account` | 52 / 69,725 | the pollers that carry the traffic | `fluxteam` 10 of 10 | about 46 small accounts |
| chainweb-data `/txs/recent` | 1 / 36,720 | stale stock cache | – | **rows never compared** |
| chainweb-data `/txs/search` | 22 / 40 | stock hangs | – | **never** |
| chainweb-data stats | 3 / 20 | stock unavailable | – | not compared |
| GraphQL subscriptions | not captured | – | – | volume unknown |

### What is and isn't compared

| Pattern | Where it happens | Real requests (7 days) | Status | What it means |
|---|---|---:|---|---|
| Only page 1 compared | every paged list: `transactions`, `transfers`, `events`, `balance(...)`, account lists | all list traffic | gap | Clients ask for page 2 and later with a stock-issued cursor, which ours cannot read, so a page-2 request cannot be paired. Only 57 such requests were in the corpus, all nested inside `blocksFromHeight`, and ours answered `invalid cursor`. Ours' own paging to the end was never compared with stock's. |
| Block transactions cut at page 1 | nested `blocksFromHeight → transactions` when a block has more transactions than the page | 41,693 | gap | 515 records: 464 never completed and 51 with a different page 1 because of order. They were counted as known, but the rest of each block's list was never compared with stock. |
| List length vs content | all lists | – | compared | The whole body is compared, so a shorter list shows as missing or extra rows. Count and content are checked together. |
| `totalCount` / `hasNextPage` | wherever the query selects them (`balance`, `transactions`) | – | partly | Compared. One rule accepts stock's count when it is below its own row count. Stock's `totalCount: 1` while listing 2 or more rows (580 cases) was closed by hand, not by a rule. |
| Lists compared by position | `balance(...)` edges, `/v1/txs`, nested block transactions | 371 + 28,322 + 41,693 | harness gap | Order differences show as content differences. They were re-matched by key afterwards with scripts outside the repository: `balance` 270 records, and the 48-hour `/v1/txs` set (219 paths). The 336 `/v1/txs` corpus differences (13,196 requests) were closed by pattern, never matched by key. |
| Per-token limit window | kda-txs `/v1/txs` (25 rows per token) | 2,803 (48 h) | checked | Compared inside the window. In one case stock missed 2 new rows and filled its 25 with older ones; the node confirmed ours. |
| Big limits | chainweb-data `/txs/account?limit=200000` (`fluxteam`) | 35,594 | one account | Ours' full history (237 rows) against stock's recent window (27 to 32 rows); the node confirmed 10 of 10 sampled ours-only rows. The general cause is inferred, and other accounts were not compared this way. |
| "Incomplete" never reported | all per-family tables | – | gap | The harness flags answers that hit a page limit as incomplete, but no results table had that column, so it is unknown whether any were folded into "known". |
| Ours only, no stock pair | `nonFungibleAccount` (stock crashes), `/txs/search` (stock hangs), `/txs/recent` (stale cache on the test instance) | 374 + 40 + 36,720 | not compared | No stock answer and no node check. `nonFungibleAccount` is also missing from the node-check tool. |
| Changed after the replay | coinbase `gasLimit`, `lastTokenPriceInKda` | 45,584 + 242 | offline only | Fixed after the replay and checked against the stored answers only. |
| Values compared in full | all balances | 1.21 M accounts | full, with exceptions | Every account was scanned against the node. Not checked: the 489 `lago` rows and the 23 non-ASCII rows, which the node cannot read. Open at the audit: the 7 bridge rows (#43) and the zero-row gap (#22). The 16 tip races were closed weakly (see Method). |

Planned checks, as of 2026-11-27:

- **Page walk:** for a sample of every paged query shape, walk each side to its last page with
  its own cursors; compare the combined rows as sets, plus `totalCount`, and read rows found on
  one side only on the node.
- **Paged block transactions:** walk all 515 blocks to the end on both sides and check them
  against the node's payload.
- **Harness:** a set-based compare for `balance` and `/v1/txs`, an "incomplete" column in every
  table, and the closing scripts moved into the repository and reviewed; correct the
  mislabelled records; classify #38 and #39.
- **Live replay on the release build:** `isCoinbase` (5,193), token price (49) and a 2,000-case
  sample, at no more than 4 parallel requests to production.
- **Ours-only families:** check `nonFungibleAccount`, `/txs/recent` and `/txs/search` against
  the node.

### Difference catalogue

All 43 kinds the corpus replay found. Counts are distinct cases, with the 7-day weight in
brackets where known; "48 h" marks the REST 48-hour lists. Verdicts: **ours** (ours is right,
the node agrees), **stock** (stock was right; ours was fixed), **both** (both acceptable, a
documented difference), **unknown** (not settled yet).

| # | Difference | Count | Verdict | Documented in |
|---:|---|---|---|---|
| 1 | `transactions(isCoinbase: true)` refused by ours | 5,193 (45,584) | stock; fixed (re-run: same rows 5,090 of 5,090) | [graphql.md](graphql.md#zelcore-extensions) |
| 2 | malformed request key: ours `BAD_USER_INPUT`, stock `null` | 8,475 (17,443) | stock; fixed (100% equal) | [graphql.md](graphql.md#transactions-events-and-transfers) |
| 3 | coinbase `meta.gasLimit`: stock the number `0`, ours `"0"` | 5,193 (45,584) | both; matched (not replayed live) | [graphql.md](graphql.md#wire-formats-that-follow-stock) |
| 4 | `lastTokenPriceInKda` not served | 49 (242) | stock; fixed (offline check) | [graphql.md](graphql.md#token-price) |
| 5 | `isCoinbase`: stock `totalCount` 1 while listing 2 or more rows | 580 | ours | [graphql.md](graphql.md#zelcore-extensions) |
| 6 | order of user transactions inside a block on multi-block lists | 273 | both | [graphql.md](graphql.md#schema) (Row order) |
| 7 | nested `Block.transactions` of a paged block: another page 1 on stock; 464 records never completed | 42 + 9 + 464 (exposure 41,693) | unknown (sets not compared yet); order documented | [graphql.md](graphql.md#schema) (Row order), [Blocks and network](graphql.md#blocks-and-network) |
| 8 | stock-issued cursor in nested `transactions(after:)`: ours `invalid cursor` | 57 (70) | both (once, at the cutover) | [graphql.md](graphql.md#ids-and-cursors) |
| 9 | stock lists orphan blocks in `blocksFromHeight`: duplicate rows, a chain dropped from the page | 25 + 8 + 27 | ours | [graphql.md](graphql.md#blocks-and-network) |
| 10 | stock crash `base64url.replace is not a function` | 7 | ours | [graphql.md](graphql.md#blocks-and-network) |
| 11 | stock rounds through JS floats (difficulty, balances, gas price) | 25,621 + 705 + 75 + 8 + 17 keys | ours | [graphql.md](graphql.md#scalars) |
| 12 | key order inside JSON texts | inside 11 and 3 | both | [graphql.md](graphql.md#transactions-events-and-transfers) (Text forms) |
| 13 | stock field quirks: nonce quoting, `pactId` null, `transactionId` `"0"`, `goodResult` null, number text | part of about 4,700 + 2,540 | ours | [graphql.md](graphql.md#transaction-fields-where-stock-differs-from-the-node), [api.md](api.md#compat-notes) (decimal text) |
| 14 | `signers.scheme`: stock `""` | part of about 4,700 | ours | [graphql.md](graphql.md#transaction-fields-where-stock-differs-from-the-node) |
| 15 | `cmd.nonce`: stock strips inner quotes | part of about 4,700 | ours | [graphql.md](graphql.md#transaction-fields-where-stock-differs-from-the-node) |
| 16 | `payload.rollback` | 196 | ours | [graphql.md](graphql.md#transaction-fields-where-stock-differs-from-the-node) |
| 17 | exec `payload.data` | 71 | ours | [graphql.md](graphql.md#transaction-fields-where-stock-differs-from-the-node) |
| 18 | `signers[].address`: stock `null`; the node's `addr` equals ours | 51 | ours | [graphql.md](graphql.md#transaction-fields-where-stock-differs-from-the-node) |
| 19 | signer order: stock lists 1, 0; the node's command order is 0, 1, as ours | 1 | ours | [graphql.md](graphql.md#transaction-fields-where-stock-differs-from-the-node) |
| 20 | `crossChainTransfer.creationTime` in whole seconds | 2 | both | [graphql.md](graphql.md#wire-formats-that-follow-stock) |
| 21 | failed tx `badResult`: `callStack` and `info` | 117 | ours (equal to the node, by ruling) | [graphql.md](graphql.md#transaction-fields-where-stock-differs-from-the-node) |
| 22 | zero-balance rows and missing chain rows | 42 + 16 + 38 + 61 keys + 5 | as stock now: `fungibleAccount` lists every on-chain row at any balance; `balance(...)` lists rows above 0 plus zero rows a TRANSFER touched | [graphql.md](graphql.md#accounts) |
| 23 | `balance` edge order | 82 | both | [graphql.md](graphql.md#zelcore-extensions) |
| 24 | stock lacks funded balance rows (`kaddex.skdx`, `kdlaunch.token`, ...) | 5 + 12 | ours | [graphql.md](graphql.md#accounts) |
| 25 | ours' rows read before the queue drained, now equal to the node | 216 | both (transient) | [graphql.md](graphql.md#accounts) |
| 26 | `lastBlockHeight` +1 and balance tip races | about 30 + 16 | both | [graphql.md](graphql.md#fields-compared-with-the-node-not-with-stock) |
| 27 | `__schema` differs; stock-only DEX fields | 4 + 1 (15 + 4) | both | [graphql.md](graphql.md#schema) |
| 28 | `networkInfo` `coinsInCirculation` / `totalGasUsedInKda` (`totalGasUsedInKda` is now served exact; stock's float sum agrees within a relative 1e-6) | 2 | both | [comparison.md](comparison.md#intended-differences) |
| 29 | `pactQuery` answered `NOT_SUPPORTED` (before the Pact passthrough of 2026-11-26) | 26 (97) | both | [graphql.md](graphql.md#pact-passthrough) |
| 30 | `blocksFromHeight` with an inverted range: ours an empty list, stock an error | 1 | ours | [graphql.md](graphql.md#blocks-and-network) |
| 31 | kda-txs pairs a request key with another tx's block, time, code or chain | about 200 | ours (node 24 of 24) | [api.md](api.md#compat-notes) |
| 32 | kda-txs event order, and its `_id` | about 120 + 3 | ours (node order) | [api.md](api.md#compat-notes) |
| 33 | kda-txs answers 404 after 30 s, ours 504 | 4 | ours | [api.md](api.md#compat-notes) |
| 34 | kda-txs lacks rows the node has | 4 paths (7,242 in 48 h) | ours | [api.md](api.md#compat-notes) |
| 35 | chainweb-data `/txs/account` without `minheight`: for `fluxteam`, stock answered recent rows only (27 to 32 against ours' 237; the general cause is inferred) | 1 (35,594; 10,175 in 48 h) | ours (node 10 of 10) | [api.md](api.md#compat-notes) |
| 36 | chainweb-data `/txs/recent`: stale cache, seen on a test instance whose refresh queries were hung | 1 (36,720; 10,182 in 48 h) | ours (fresher) | [api.md](api.md#compat-notes) |
| 37 | `/txs/search`: ours `[]` in about 2 s, stock hangs | 4 to 22 (40) | unknown | latency: [comparison.md](comparison.md#where-rest-is-slower); content not checked yet |
| 38 | `transfers` differences never classified | 44 (65) | unknown | not classified yet |
| 39 | `blocksFromDepth`, `completedBlockHeights`, `events` differences never classified | 5 | unknown | not classified yet |
| 40 | non-ASCII module rows the node cannot read, and the `free.kDOGE` collision | 23 + 1 | both | [operations.md](operations.md#token-receivers-pass-d3) |
| 41 | `lago.kwUSDC`, `lago.USD2`, `lago.kwBTC` stub rows: no `get-balance` on the node | 489 rows | neither verifiable; excluded | [graphql.md](graphql.md#schema), [operations.md](operations.md#token-receivers-pass-d3) |
| 42 | stock lists marmalade ledger rows at 0 in `balance(...)`, one per token id | 11 keys | both; ours stays fungible-only | [graphql.md](graphql.md#schema) |
| 43 | Hyperlane bridge (`kb-*`) balances: 6 rows missing, 1 wrong | 7 rows | stock and node (ours was wrong); fix merged in PR #34 on 2026-11-25, recheck pending at the audit | [operations.md](operations.md#token-receivers-pass-d3) |

Totals: 43 kinds. 4 fixed in ours (1 to 4); 2 open on ours' side at the audit (22, and 43 until
its recheck passes); 4 not settled (7, 37, 38, 39); the rest are documented differences where
ours follows the node or both answers are acceptable.

### Endpoint-suite cycle (2026-11-27)

After the corpus replay, a final cycle ran the endpoint suite against the stock indexers on
2026-11-27 and compared its match rates with the previous suite run ("run 2"). It is a reduced
cycle: up to 1,000 cases per light endpoint, paired with stock, plus a sample of the heavy
endpoints, at no more than 2 requests per second to stock.

**Build under test.** `9b96aba` for most of the run (PRs #65 to #68: stock-exact
`minerAccount` and `parametersFilter` forms, the balance reconciler running beside the
receivers pass, a faster balance drain with extra read nodes, optional `networkInfo` node
fields). The first rows, before an 11:12Z swap, ran on `7db6e5b` (#65, #66). PRs #69 to #72
followed (security hardening with a 4 s count window, the reconcile refill window with a
per-batch tip share, and all-history unfiltered counts). No rows ran on `ea0c4fe` (#69, #70),
so the 4 s count window was not measured live.

**What was kept.** 46,571 rows, after dropping the swap windows, the pauses and 327 rows of
chainweb-data endpoints taken off a stock host when they timed out (as in run 2). Node checks:
3,271 of 3,271 ok. Cross-checks: 3,333 of 3,333 ok. Open harness errors: 0.

**Match rates against run 2.** The match rate is (equal + allowlisted + known gap) / (those +
differing + status differences); rows stock could not answer are left out. Sample rows are few
(13 to 61 per endpoint), because the stock GraphQL indexer answers most heavy requests with a
504 at 30 s.

| Endpoint | Coverage | n | Match | Run 2 n | Run 2 match | Note |
|---|---|---:|---:|---:|---:|---|
| `/v1/txs` (kda-txs) | stock | 1,000 | 34.0% | 3,484 | 33.0% | 407 are kda-txs 404 after 30 s (#33) |
| `fungibleAccount` | stock | 1,000 | 85.7% | 20,000 | 95.8% | JS-float rows (#11, 156) are no longer allowlisted; with them, 99.4% |
| `fungibleChainAccounts` | stock | 1,000 | 90.3% | 20,000 | 29.3% | up |
| `fungibleChainAccount` | stock | 1,000 | 99.3% | 20,000 | 93.8% | up |
| `gasLimitEstimate` | stock | 1,000 | 100% | 20,000 | 88.8% | up |
| `graphConfiguration` | stock | 1,000 | 100% | 20,000 | 100% | same |
| `pactQuery` | stock | 1,000 | 100% | 20,000 | 88.8% | up |
| `lastBlockHeight` | stock | 1,000 | 94.6% | 20,000 | 100% | ±1 tip races (#26) no longer allowlisted |
| `networkInfo` | stock | 116 | 26.7% | 20,000 | 95.0% | stock errored on 884 of 1,000 (below) |
| `node` | stock | 730 | 94.5% | 4,989 | 95.9% | |
| `nodes` | stock | 514 | 86.2% | 3,181 | 84.4% | includes the balance-drain rows |
| `block` | sample | 61 | 63.9% | 352 | 73.3% | |
| `blocksFromDepth` | sample | 26 | 65.4% | 131 | 38.9% | |
| `blocksFromHeight` | sample | 34 | 82.4% | 199 | 19.1% | |
| `completedBlockHeights` | sample | 45 | 93.3% | 262 | 59.9% | |
| `events` | sample | 20 | 80.0% | 67 | 31.3% | |
| `transaction` | sample | 22 | 81.8% | 72 | 15.3% | |
| `transactions` | sample | 17 | 88.2% | 67 | 31.3% | |
| `transactionsByPublicKey` | sample | 16 | 93.8% | 68 | 38.2% | |
| `transfers` | sample | 17 | 76.5% | 50 | 58.0% | |
| `fungibleAccountsByPublicKey` | sample | 13 | 69.2% | 34 | 29.4% | balance-drain rows |
| `fungibleChainAccountsByPublicKey` | sample | 14 | 92.9% | 38 | 28.9% | |
| `nonFungibleChainAccount` | sample | 15 | 100% | 46 | 41.3% | |
| chainweb-data `/txs/recent` | sample | 417 | 0% | 7 | 0% | compared by position against stock's cache (#36) |

**Rows that did not match.** Every row that is not a match falls in one of four groups.

| Group | Rows | Kinds | Meaning | Status |
|---|---:|---:|---|---|
| Documented | 654 | 40 | A difference the docs already describe: ours follows the node, or both answers are acceptable. | documented |
| New, on our side | 3 | 1 | Not documented and not explained by stock or by the harness. | fixed |
| Harness, timing, stock timeout | 936 | 31 | Tip races, reads before our queue drained, comparing by position, and stock timing out. | explained |
| Balance drain in progress | 41 | 5 | Our stored balance rows were not filled yet when the case ran. | pending |

- **Documented:** JS floats (#11, 162 rows across endpoints, 156 of them `fungibleAccount`);
  kda-txs pairing, event order and missing rows (#31 177, #32 29, #34 39); the nested block
  page (#7, 4); `NetworkInfo` node fields (50); the guard shape and the `"coin "` name (5,
  [graphql.md](graphql.md#accounts)); and three groups run 2 met too, which are now in
  [comparison.md](comparison.md#differences-from-the-stock-indexers): input validation (ours
  `BAD_USER_INPUT` where stock answers `[]`, a value or `INTERNAL_SERVER_ERROR`; 119),
  malformed `/v1/txs` paths (ours 400 or 200 `[]` where kda-txs answers 404; 8) and stock
  crashes where ours answers, such as `Abstract type "Node" must resolve to an Object type` on
  `node` / `nodes` (61).
- **New, on our side:** the unfiltered `transfers { totalCount }` answered `COUNT_TIMEOUT` at
  the 4.9 s deadline on ours, where stock answered. Fixed by #72, which counts unfiltered
  `transactions` and `transfers` over all history from stored counters. After the fix,
  unfiltered `transfers` answers 441,469,276 in 1.44 ms (before: `COUNT_TIMEOUT` after
  4.90 s), unfiltered `transactions` 230,519,399 in 0.50 ms, equal to the
  `countersOfEachChain` sum (before: 50,619 over the last 20,000 heights, 3.39 s), and
  `transactions(isCoinbase: true)` 370,837,002 in 0.71 ms (before: 450,589, 3.40 s). The stock
  GraphQL indexer times out (504 at 30 s) on these counts, so they were not compared with
  stock live.
- **Harness, timing, stock timeout:** kda-txs 404 after 30 s (#33, 407 rows); `/txs/recent` by
  position (#36, 417); `lastBlockHeight` and `totalCount` ±1 (#26, 55); stale
  `coinsInCirculation` (#28, 35); row order and page window (#6, #38, #39, 10); harness tags
  (8); our node-read deadline under load (2) and reads before the queue drained (#25, 2), both
  equal on a re-query.
- **Balance drain in progress:** `fungibleAccountsByPublicKey` /
  `fungibleChainAccountsByPublicKey` (5 rows) and `nodes` with a `FungibleAccount` id (36 rows,
  `null` on ours, because `node(id:)` reads the store only). To be re-run when the balance
  drain ends. The drain slowed on 2026-11-27 because of the data, not the build: the oldest
  part of the backlog has about 48% absent keys, and each absent key is re-read on its own on
  the primary node at the designed limit of 50 reads per second. The same keys drain about 10%
  slower on the previous build.

**Stock answers.** The stock GraphQL indexer's light requests (paired with stock, all cases)
took p50 9 ms and p90 58 ms, the same as in run 2. Its `networkInfo` errored on 884 of 1,000
requests: the whole field was `null` with `Cannot return null for non-nullable field
NetworkInfo.apiVersion` (and the other node fields); ours answers. Those 884 rows count as
stock unavailable, and 50 more are documented.

## Sources

The replay reports (corpus runs 1 to 3), the final checks report, the 2026-11-27 cycle report,
an independent audit of the corpus replay, and the 25 hourly reports of the live replay. Counts
are the reports' own counts.
