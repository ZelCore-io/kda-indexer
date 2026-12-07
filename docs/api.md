# Native API v1

**Internal and unstable.** The native API binds a loopback or private address only (the server refuses anything else) and may change freely until a public hostname is decided. The machine-readable form is [`openapi.json`](openapi.json); regenerate it with `kda-indexer openapi > docs/openapi.json`. The compat routes have their own document, [`openapi-compat.json`](openapi-compat.json) (`kda-indexer openapi --compat > docs/openapi-compat.json`). A test fails when either file is stale or when a served route is missing from the documents.

## Swagger UI

The indexer serves an interactive reference of both APIs. `GET /docs` on the native listener (`api.native`) and on the compat listener (`api.compat`) opens Swagger UI with a switcher between the native API (`/api/v1`, 19 routes) and the chainweb-data compatible API (`/txs/*`, `/coins`, `/stats`, `/v1/txs`, 10 documented paths). The page opens on the API of the listener it came from. The documents themselves are at `/docs/openapi.json` and `/docs/openapi-compat.json` (the same bytes as the files in `docs/`).

- Swagger UI ([swagger-ui-dist](https://www.npmjs.com/package/swagger-ui-dist) 5.34.1, Apache-2.0) is vendored and embedded in the binary. The page loads nothing from another host, its content security policy allows scripts, connections, images and fonts from its own origin only, and the "Try it out" button sends GET requests to the same origin.
- A request to the other API's route from the wrong listener answers 404: the native routes live on `api.native`, the compat routes on `api.compat`. Open `/docs` on the listener whose API you want to try. Both documents are offered on both listeners; the one that is not served here is labelled "other listener" in the switcher.
- `[api] docs_enabled` (default `true`) turns it off: `/docs` and its files then answer 404. It is read-only and touches no data. `/docs` is never served on the admin listener (the metrics port) or the GraphQL listener. Requests to `/docs` pass the same per-client rate limit and in-flight cap as data routes (a request past `api.max_in_flight` answers 503 `too many requests in flight` with `Retry-After: 1`); the `api.max_body_mb` response cap does not apply to the embedded UI files, and a `/docs` response does not hold an in-flight slot while it streams. Every `/docs` file carries an `ETag` and is revalidated (`Cache-Control: no-cache`), so an upgrade is picked up at once and an unchanged file costs a 304.
- GraphQL has no Swagger page: its schema is `kda-indexer graphql print-schema` and introspection is on (see [graphql.md](graphql.md)).

All routes are `GET` under `/api/v1`. JSON field names are snake_case. Errors are plain text with a status code: 400 (bad parameter, bad cursor), 404, 429 (per-IP rate), 503 (too many requests in flight, or a response over the 8 MB cap), 504 (the 5 s deadline). The listener on `[api] native` has no CORS headers. On every listener a connection whose response writes make no progress for 30 s (a client that stopped reading) is closed, and TCP keepalive is on.

## Conventions

- **Lists** answer `{ "items": [...], "next_cursor": string|null, "as_of": {...} }`. Single resources are objects with an extra `as_of` field.
- **`as_of`** is `{ "indexed_tip_min": <lowest indexed tip over all chains>, "frozen_frontier": <first height not yet in segments> }`.
- **Parameters** (every list): `limit` (1 to 100, default 20), `cursor`, `order` (`desc` newest first, default; `asc`), `minheight` and `maxheight` (inclusive), `chain` (0 to 19). An unknown value is a 400.
- **Cursors** are opaque. They encode the last row returned and a fingerprint of its block, so they stay valid when that block moves from the hot store into a segment. A cursor whose block was reorged away answers `400 cursor invalidated by reorg`; restart the walk without a cursor.
- **Short pages.** A filtered list (`role=sender` before the sender index is complete, `events` with `module`+`name`+`param`, `transfers`) examines at most 5,000 txs per request. When that cap is hit before `limit` rows are found, the page is shorter and `next_cursor` is set. Follow `next_cursor` until it is `null`; an empty page with a cursor is normal.
- **`order=asc`** on account, key and event lists materialises at most 200,000 postings of the window, then pages through them; a larger window answers `400` and asks for a narrower `minheight`/`maxheight`.
- **Order inside a tx.** Several rows of one tx (transfers, events) are always in event order, in both directions.
- **Genesis blocks** are served here (the compat API hides them).
- **Coinbase** txs have `request_key: null` and `kind: "coinbase"`.
- Account names are 1 to 256 bytes.
- **`X-Kdx-Instance`** is on every answer of every listener (native, compat, GraphQL, admin): 32 hex digits drawn at random once per process. It names the running process only (no host, address, time or build), changes on every restart, and lets a client tell whether two addresses reach the same process. `kda-compare` uses it to refuse a GraphQL replica pair whose peer is really the host itself.

## Routes

| Route | Returns |
|---|---|
| `GET /status` | Network, per-chain node and indexed tip, lag, halted chains, frozen frontier. |
| `GET /stats` | Exact `user_tx_count` and `block_count`; per-chain frozen counts (`per_chain_ready` turns true once the background count of the frozen ranges finished). Circulating supply is on the compat `/stats` and `/coins`. |
| `GET /blocks?minheight&maxheight&chains` | Blocks by height window, ordered by (height, chain); `chains=0,3` or `chain=`. A request walks at most 20,000 heights, then answers with a cursor. |
| `GET /blocks/{hash}` | Header, miner, `tx_count` (user txs), `confirmations` (tip block = 1), `coinbase` (a full tx object). |
| `GET /chains/{chain}/blocks/{height}` | Same, by height on the canonical chain. |
| `GET /blocks/{hash}/txs` | User txs of the block as summaries, payload order (`order=desc` reverses). |
| `GET /txs/{requestKey}?include=proof` | Full tx (below). `include=proof` adds the SPV proof of a continuation tx. |
| `GET /accounts/{account}/transfers?token&chain` | Transfers of `token` (default `coin`) with the account on either side. A transfer to oneself is one row. Cross-chain halves carry `cross_chain_account` and `cross_chain_id`, resolved from the same tx's `TRANSFER_XCHAIN` and `X_RESUME` events. |
| `GET /accounts/{account}/txs?role=any\|sender` | Tx summaries touching the account (any appearance, including coinbase rewards), or sent by it (meta sender). `role=sender` reads the account's `sndr` postings once the sender index is complete (see graphql.md "Sender lists"), so its pages are full; before that it filters the account's postings on `meta.sender` and can come back short (below). |
| `GET /keys/{pubkey}/txs` | Tx summaries signed by the key. |
| `GET /events?module&name&chain&param0..param9` | Events with exact module and name, and exact string match of parameter N. `name` needs `module`, or is written qualified (`coin.TRANSFER`). At least one of `module`, `name`, `param0..9` is required; a `param` filter alone needs `module` or `name`. |
| `GET /accounts/{account}/balances?token&chain&cursor&limit` | Current balances from `/local` reconciles: `items` of `{module, chain, balance, guard, as_of_height, stale}`. `balance` is the decimal text the node printed; `as_of_height` is the node's tip height that read saw; `stale: true` means a later block (or a reorg) touched the row and a re-read is queued. Rows that exist on chain are listed at any balance, as stock does, 0 included (one rule with GraphQL). Rows the node reports absent are left out. A key waiting for its first read is listed with `balance`, `guard` and `as_of_height` null and `stale: true`; `stale` is also true when the last re-read after a change failed. Rows of modules marked not fungible are left out. Paged by (module, chain): `limit` 1..=100 (default 100), `cursor`; rows left out are skipped before `limit`, so a page with a `next_cursor` holds `limit` items (unless it stopped after reading 10,000 keys). |
| `GET /keys/{pubkey}/accounts?cursor&limit&token` | Accounts whose guard holds the key (inline keysets, and keyset references resolved with `describe-keyset`; user, capability and module guards give none): `items` of `{account, modules: [{module, chain, balance, as_of_height, stale, trusted}]}`, paged by account. Only rows of `coin` and of modules whose `describe-module` lists `fungible-v2` on that chain count: any other module's `details` reports whatever guard its author wrote, so it cannot add an account to a key. Without `token`, only the `[balances] key_modules` (default `coin`) are listed, and an account with none of them is left out of the page. With `token=<module>`, only that module's rows. Rows that exist on chain are listed at any balance, 0 included, by the same rule as `/accounts/{account}/balances`; a row the node reports absent is left out. `trusted` is true for a `key_modules` module. A row proves only that the guard holds the key, not ownership: anyone can create an account guarded by someone else's key. |
| `GET /tokens?cursor&limit` | Fungible tokens (modules seen emitting `TRANSFER`): `items` of `{module, first_height, holders, holders_approx: true}`. `holders` counts reconciled rows above zero. Paged by module name (`limit` 1..=100, default 20). Modules whose `details` calls keep failing (not fungible) are left out until their re-check. |
| `GET /tokens/{module}` | One token, same fields; `404` for a module never seen in a `TRANSFER` or marked not fungible. |
| `GET /nft/accounts/{account}?chain&cursor&limit` | NFTs the account holds, balances above zero: `items` of `{token_id, ledger, chain, balance, as_of_height, source, stale}`, paged by token and chain. A *ledger* is a trusted marmalade ledger module (`[nft] ledgers`, default `marmalade.ledger` and `marmalade-v2.ledger`). `source` is `event` (the balance after a ledger `RECONCILE` event) or `local` (read with `get-balance`, used for rows a reorg touched and for ledgers that emit no `RECONCILE`); `stale: true` means a re-read is queued. Accounts that are not in the account dictionary (non-principal names never seen as a sender or a `TRANSFER` party) are not listed. |

A store written before the balance tables existed (served read-only) answers the balance, key and token routes with empty lists (the additive-table rule in `format.md`).

## Objects

**Tx summary** (list rows): `request_key`, `chain`, `height`, `block_hash`, `block_time`, `tx_index`, `kind` (`exec`, `cont`, `coinbase`, `unknown`), `status` (`success`, `failure`), `gas`, `sender`, `code` (first 256 bytes of the exec code) and `code_truncated`.

**Tx** (`/txs/{requestKey}`): the summary context plus `result` (the data on success, the error on failure), `pact_tx_id`, `logs`, `metadata`, `continuation`, `events` (`idx`, `name`, `qualified_name`, `module`, `module_hash`, `params`), `transfers` (`idx`, `token`, `from`, `to`, `amount` as a decimal string, `cross_chain_account`, `cross_chain_id`), `sigs`, and `command`:

- exec: `code`, `data`;
- cont: `pact_id`, `step`, `rollback`, `data`, and `proof` (only with `include=proof`; otherwise `has_proof`);
- both: `nonce`, `network_id`, `sender`, `gas_limit`, `gas_price`, `ttl`, `creation_time`, `signers` (`public_key`, `scheme`, `address`, `capabilities` as `{name, args}`).

**Transfer row** (`/accounts/{a}/transfers`): the tx context fields (`request_key`, `chain`, `height`, `block_hash`, `block_time`, `tx_index`) plus the transfer fields above.

**Event row** (`/events`): the tx context fields plus `idx`, `name`, `qualified_name`, `module`, `module_hash`, `params`.

**Block**: `hash`, `chain`, `height`, `parent`, `time` (RFC 3339), `creation_time` (microseconds), `adjacents`, `weight`, `target`, `nonce`, `epoch_start`, `feature_flags`, `payload_hash`, `transactions_hash`, `outputs_hash`, `chainweb_version`, `miner` (`account`, `data`), `tx_count`, `confirmations`, `merkle_verified`.

## Consistency

Every request reads one snapshot of the hot store and the segment set, so a tx is never listed twice nor torn across a freeze or a merge (see `docs/format.md`, "Readers"). A tx may briefly be missing while a block is being applied.

## Search, `/coins` and defpact

Every search route runs under one gate: at most `search.concurrency` (4) searches at once (`503` beyond) and `search.per_client` (1) per client, keyed like the rate limiter. A client's further searches wait their turn, up to 3 of them and at most until the request deadline (`504` with `Retry-After: 1` past it); a waiting search takes no global slot until its turn comes (a client's search that ends hands its slot to the client's next waiting one), a search whose turn comes late still answers by the request deadline (a truncated page when its budget runs out), and only a search past those 3 answers `429` at once. Patterns are SQL `LIKE` patterns matched anywhere in the text (`%`, `_`, `\` escapes), at most 256 characters and 8 `%`. Refusals and cut answers count in `kdx_search_rejected_total{reason}` (`too_short`, `busy`, `client_busy` (the client's queue was full), `wait_timeout` (the deadline passed while it waited), `timeout`, `cap`); `kdx_search_docs` and `kdx_search_built_through_height` describe the code index served.

- Compat `GET /txs/search?search=…` (chainweb-data `searchTxs`): `[TxSummary]` of txs whose own exec code contains the pattern, height desc then request key desc, `limit` 10 (max 250), `offset` up to 10,000 or `next`, `Chainweb-Next`. A pattern with a literal run of 3 characters uses the code index. When the index cannot vouch for every match (fallback mode and a pattern below its length threshold, or an index that trails the tip or is marked stale), its verified hits are still served, marked `X-Search-Truncated: true` (the list may miss txs with short bodies or in the newest blocks); only when it has no hit, or the pattern has no 3-character run, does a bounded newest-first scan run (`search.max_scan_heights`, `search.timeout_ms`). A cut answer carries `X-Search-Truncated: true` (CORS exposed, so browsers can read it) and, when there is more, `Chainweb-Next`. A cut by the deadline or a cap never leaves a hole (the partial-index case above aside): the answer lists every match from its first row's height down to a whole height where it stops, and `Chainweb-Next` resumes below it, so its rows are a prefix of chainweb-data's list (same order, same `limit`; only fewer rows when cut). When more code bodies match than `search.max_candidates`, the index serves only the heights the bodies it kept cover completely (a body left out by the cap cannot have a tx there) and ends the page there; when no height is covered, as for a query with no `maxheight` (it reaches the heights above the last periodic index rebuild, where any body can have a tx), the bounded scan answers instead, with the whole search budget (the index stops before verifying any body). So pages near the tip for patterns with many bodies (`coin.transfer`, `kaddex.exchange`) can be much shorter than `limit`, down to the rows of one height, flagged `X-Search-Truncated: true` with `Chainweb-Next`; a client that pages until no `Chainweb-Next` still gets every row. A truncated page always carries `Chainweb-Next` unless the list has ended: when the search budget is spent the scan still reads one height. Genesis txs are listed, as chainweb-data does (the other compat list routes hide them). chainweb-data also matches `cont` txs through their initial code; kda-indexer does not. On a partial index the bounded scan runs only when a page of index hits comes back empty, so a client that pages until no `Chainweb-Next` may get several empty pages in a row (each with a cursor that makes progress: no row repeats or is skipped).
- Compat `GET /txs/search?pactid=…`: the `cont` txs of the defpact, successful first, then height desc (ties request key ascending), at most 50, from the newest 1,000 txs of the pact (cap: an old successful continuation of a pact with more than 1,000 txs may not appear, while chainweb-data lists it first; such an answer carries `X-Search-Truncated: true`, an answer the cap did not cut has no such header). Neither parameter answers `404 You must specify a search string`, both `400`.
- Compat `GET /stats` (chainweb-data `statsHandler`): `{"transactionCount":N,"coinsInCirculation":X}`, the exact user-tx count. A background task recounts, each count starting 2 minutes after the previous one ended and running to completion; a request never recounts and answers the last count with `X-Count-Age: <seconds>` since that count started (every 200; browsers can read it, it is in the CORS exposed headers). Before the first count exists it waits up to the request deadline, then answers `503` with `Retry-After: 5`. A failed recount keeps the last count, and its age grows while a count runs. See [operations.md](operations.md#stats-freshness).
- Compat `GET /coins`: circulating KDA at the highest stored height, as chainweb-data prints it (`text/plain`); `404 Server database is empty` outside mainnet01.
- Native `GET /api/v1/search/code?q=…`: txs whose exec code contains `q` (needs `search.min_len` non-wildcard characters and a 3-character run), from the code index only (`503` when none is built); `{items, next_cursor, truncated, partial, as_of}`. `partial: true` means fallback mode may hold bodies too short for this pattern, or the index trails the data tip by more than 20 heights (newer bodies may be missing). Compat `/txs/search?search=` serves the same hits in that case, with `X-Search-Truncated: true`. When more bodies match than `search.max_candidates`, the native route keeps the bodies that reach the highest and still lists their txs (`truncated: true`), so unlike compat its page can skip txs of bodies left out between two rows it lists.
- Native `GET /api/v1/search/events?q=…`: events whose qualified name or parameter text contains `q`, the compat bounded scan in the native shape; `{items, next_cursor, truncated, as_of}`.
- Native `GET /api/v1/txs/{request_key}/defpact`: `{pact_id, items: [{request_key, chain, height, step, rollback, success}], truncated, as_of}`, ascending, for the pact the tx starts or continues (at most 1,000 txs, the newest).
- Native `GET /api/v1/txs/{request_key}`: a request key stored in several genesis blocks answers every copy as `{items, next_cursor: null, as_of}`.

## Compat notes

- **`/v1/txs/{account}/{namespace}/{limit}`** (the kda-txs route, on the compat listener). `limit` counts transfer rows, default 50, at most 10,000. A request without an account (`/v1/txs?chain=2`, `/v1/txs//coin/5`) answers 404 with an empty body, as kda-txs. It has its own limits, not the native ones above:
  - **Deadline.** The read gets `api.v1txs_deadline_ms` (default 30,000, the ceiling of kda-txs), not the 5 s deadline. Waiting for a read slot is still bounded by `api.deadline_ms` (5 s); past that the answer is 503 `too many /v1/txs requests running: retry later` with `Retry-After: 1`. A read past its 30 s answers 504, where kda-txs answers 404.
  - **Slots.** `/v1/txs` reads have their own slots, a quarter of `api.read_threads` (at least 1; 1 with the default 4), and do not take the heavy-read slots of the GraphQL and compat lists, so a long one never stalls those. Each client (IPv4 address or IPv6 /64) still runs one heavy read at a time, `/v1/txs` included; its others wait their turn (up to `api.heavy_waiting_per_client`, default 32) rather than being refused, so a wallet that asks for many accounts and tokens at once gets its answers as long as the queued reads finish within the 5 s wait; a read still queued then gets the 503 above, with `Retry-After: 1`. A read over 5 s is logged (`api: slow /v1/txs read`) to size `read_threads` from real traffic.
  - **Body cap.** `api.v1txs_max_body_mb` (default 32 MB); a larger answer is 503 `use a smaller limit`.
  - The server answers within 35 s (5 s slot wait plus the 30 s read), so a balancer in front needs a server timeout of 40 s or more for this route (see [load-balancer.md](load-balancer.md)).
  - **Answers that differ from kda-txs.** Ours reads every row from its own store of the
    canonical chain; kda-txs takes its key list from a chainweb-data and its details from its
    own database. The replay of real production `/v1/txs` traffic (November 2026) found these differences, with the
    node on ours' side each time it was read:
    - **Missing rows.** kda-txs leaves out transfers the node has (for example 2021
      `transfer-create` rows, and new rows its key source had not listed yet; 4 paths with
      7,242 requests in 48 hours). At the `limit` boundary it then fills the list with older
      rows, so the two lists end at different heights. Every ours-only row that was checked is
      in a canonical block on the node, with the account as a party.
    - **Wrong details.** kda-txs can pair a request key with another transaction's
      `blockHash`, `blockTime`, result `code` or chain (about 200 records; ours equals the
      node in 24 of 24 reads).
    - **Order and `_id`.** kda-txs lists the transactions in request-key order and some
      transactions' events in another order than the node's output; ours lists the newest
      transfer first and keeps the node's event order. kda-txs rows carry `_id`, its own
      database id, which ours does not have. The rows are the same as a set.
- **`next` tokens from chainweb-data.** `/txs/account/{account}`, `/txs/events` and
  `/txs/search` also accept a `next` token that chainweb-data issued, so a client that was
  paging against chainweb-data keeps its place when its route moves to kda-indexer. Such a
  token is standard base64 (no `=` padding) of Haskell `show` text of `(position, offset)`:
  `position` is `(height, request key, idx)` on the account and events routes (`cb` stands
  for a coinbase row) and `(height, request key)` on search, and `offset` is a count of rows
  still to skip after it (usually 0). The real case was
  `((7440698,"fee+o8EOlJa-OG7Gi397CVr8fwcLMBXpuA0b42CB8wVnUmo",1),0)` on
  `/txs/account/antpoolkda`. The page after the token is the one chainweb-data serves: rows
  strictly after `position` in its order (height desc, request key desc bytewise, idx asc),
  the first `offset` skipped, then `limit` rows. The position names no chain, so rows that
  equal it in every field (the coinbase rows of other chains at that height, the second row
  of a transfer to oneself) are skipped as chainweb-data skips them. The request key need not
  be one that exists. That page's `Chainweb-Next` is a kda-indexer token. A token that is
  neither format, one of the other route's shape (`/txs/search` takes `((height, request
  key), offset)`, the other routes `((height, request key, idx), offset)`), an `offset` past
  10,000, or a request key longer than 64 bytes is the same
  400 `Invalid next token: …` as before. The other direction cannot work: chainweb-data does
  not understand kda-indexer tokens, so a client whose route falls back to chainweb-data in
  the middle of paging gets its `Invalid next token` and has to start again from the first
  page.
- **chainweb-data account lists without `minheight`.** `/txs/account/{account}` with no
  `minheight` answers the account's whole history on ours, up to `limit`. chainweb-data
  answered only recent rows in the one case that was compared in full: the public `fluxteam`
  account, asked with `limit=200000` (about a third of the real chainweb-data traffic in 48
  hours). chainweb-data listed 27 to 32 rows from December 2023 on (the count moved between
  reads), and ours listed all 237 from April 2021 on: ours' full history against stock's
  recent window. Every row of chainweb-data's is in ours' list with the same fields, and 10
  of 10 sampled ours-only rows are on the node. That chainweb-data shows only recent rows
  for other accounts is inferred from this one; the cause was not established. Ours keeps the
  full history (it is what the node holds); a client that relied on the short list
  gets a longer one. With `minheight=0` chainweb-data did not answer within 60 s.
- **`/txs/recent`.** Ours answers from its tip on every request. In the replay of real production traffic (November 2026),
  chainweb-data served a stale cached answer: its newest row stayed at the same block for 18
  minutes while the chain moved on by more than 30 blocks, and five reads 3 s apart gave the
  same answer. This was seen once, on a test chainweb-data instance whose refresh queries were
  hung, so it may not reflect a healthy
  chainweb-data. While the cache is stale the two lists differ, and ours is the fresher one.
- **`/txs/events` heavy reads.** A request that may walk without a selective posting list is a heavy read: one with no `modulename`, or with `modulename` plus a `param`, a `search`, or a `name` pattern (a `name` holding `%` or `_`, so `name=TRANSFER_XCHAIN` counts). Heavy reads share the heavy-read slots with the GraphQL lists and `/txs/search`. Each client (IPv4 address or IPv6 /64) runs one at a time with up to `api.heavy_waiting_per_client` (default 32, 1 to 256 and at most `api.max_in_flight / 8` minus 1, since a waiting read holds an in-flight permit) more waiting, each bounded by the request deadline; a further concurrent heavy request answers 503 `this client already runs a heavy request and has others waiting: retry when they are done` at once, with `Retry-After: 1`. `modulename` alone, or with a plain `name`, stays a normal read (with a plain `name` matching more than `api.max_event_lists` (default 256) event names in that module too). The answers themselves are unchanged.
- **Decimal text.** GraphQL `Decimal` values (balances and other numbers) print the shortest exact text: no trailing zeros of the fraction, as JSON numbers. `transfers.amount` is the exception: it is a string and follows what the node sends. The node gives Pact decimals as `{"decimal":"138000.000000000000"}` (and at times 30 places), and kda-indexer returns that text verbatim (`"138000.000000000000"`), trailing zeros kept, for fungible and NFT transfers. A plain JSON number (`4.6e-06`, `26.57382000`) is printed in plain notation without trailing zeros (`"0.0000046"`, `"26.57382"`), and a balance prints `138000`. This matches the reference GraphQL server's streaming path, which stores the node's text. Its Go backfill path converts the amount through a `float64`, so rows it backfilled come back trimmed (`"138000"`) and rounded past about 17 significant digits; kda-indexer returns the node's exact text for those rows too, a known format-only difference. The values are equal as exact decimals, so a client that parses the number gets the identical value. A client that compares the raw text, or shows the trailing zeros, can see a different string for such a row. The comparison harness counts amounts as equal when they are equal as exact decimals (never through floats), on both sides and against the node; this is a documented format difference, not a value difference.
