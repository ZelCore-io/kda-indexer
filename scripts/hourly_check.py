#!/usr/bin/env python3
"""Hourly answer check after a cutover: replay a sample of the requests kda-indexer served
in the last hour against the stock services and the node, and check that the indexer follows
the chain. Python 3.11+ standard library only.

  hourly_check.py --config hourly.toml [--hour YYYY-MM-DDTHH] [--dry-run]

Inputs: the indexer's request log (`[api.request_log]`, operations.md "Request log"), the
`kda-compare` binary with a compare config whose pairs and targets name the stock services,
the indexer's native and admin listeners, and the node.

Steps:
  1. Read the hour's lines from the log and its rotations (`<log>`, `<log>.1`, ...); a file
     last written before the hour began is not opened. Lines with `"local": true` (a loopback
     client, or a peer in the node's `internal_clients`: replays of this script or its peers)
     are skipped and counted as `skipped_local`.
  2. Sample: one request of every distinct query shape (route, query-parameter names; for
     GraphQL the operation's document with its string and number literals blanked, and
     variable names), then up to `per_route` per route, at most `budget` in all. Identical requests are replayed once. Only GET/HEAD compat
     requests and GraphQL documents whose every operation is a query are replayed (a mutation
     or subscription anywhere in the document is skipped); `operationName` is kept.
  3. Replay the sample through `kda-compare replay-batch`: every configured pair (ours against
     chainweb-data, kda-txs, the GraphQL indexer and the node), with the harness's normalisers,
     allowlist, node oracles (tx existence by /poll, block hashes, balances) and its per-target
     rate caps. A request that differs is asked again once after `recheck_delay_s`; the
     re-check clears it only when every pair that differed now compares equal. The whole
     run, re-check included, has one deadline (`deadline_minutes`), and one run at a time
     holds `<out_dir>/hourly.lock`, so the stock rate caps hold across the run.
  4. Chain follow: our tip per chain (native `/status`) against the node's cut (height, lag, and
     the node's hash at our height), halted chains, restarts, 5xx and the balance drain from
     `/metrics`, compared with the previous hour's state.
  5. Print a compact summary and write `<out_dir>/hourly-<hour>.json` (mode 0640). Exit 0 =
     pass, 1 = fail, 2 = the check itself could not run (or another run holds the lock:
     "busy"), 3 = inconclusive (too few requests compared; not a pass).

Classes (the triage classes of the 24-hour traffic replay): equal; legacy-equal (kda-compare's
legacy-cmd with no difference: the node re-encoded an old tx's cmd, every compared field
agrees); (a) allowlisted (a documented, accepted difference); (d) known-gap; (c) timing: a tip
race or a balance row read while the drain had it stale (the harness's skew/reorg rules), or a
difference the re-check clears (every pair that differed now equal or allowlisted, and the
item equal or allowlisted overall); a re-check that answers ours-error counts as ours-error,
and any other re-check (the differing pair failed, lagged or was not compared, or it still
differs) keeps the difference unexplained; stock-unavailable (the stock side failed, or
answered a server fault where ours answered well: not counted against us and not compared);
refused-as-stock (ours refused a GraphQL document over stock's complexity limit as stock does,
the cost checked by kda-compare: not a failure, and not compared); refused-over-cap (ours
refused a /txs/search answer over its 8 MB response cap, the size checked by kda-compare: the
same);
ours-error; config-error (a replica peer that cannot be told apart from ours: FAIL);
unexplained (open, the (b) candidates; a replica difference the node referee names,
host-divergence:<a|peer>, or cannot settle, node-undecided). The replay happens after the
request was served (up to an hour later), so it judges the answer for the same request now,
not the bytes served; tip-dependent answers move in between, which is what the timing class
and the re-check absorb. stock-unconfirmed: a difference only against stock pairs whose
re-check found those stock pairs failing and nothing else wrong (INCONCLUSIVE, never a pass;
ours failing or differing on the re-check is never softened).

Pass = no unexplained difference, no ours-error and no config-error, every chain's lag within
`ready_max_lag` (now and in every logged request of the hour), no halted chain or hash
mismatch, no restart, and no route above `max_5xx_share` of 5xx answers in the hour. The 5xx
share reads the request log's non-`local` lines: this script's replays and probes count only
when they reach ours as client traffic, so run it on the indexer host against loopback, or from
a host in that indexer's `internal_clients`, straight to its listeners (operations.md).
Inconclusive = no failure, but fewer requests compared (every class but stock-unavailable,
refused-as-stock, refused-over-cap, not-compared and not-run) than `min_compared_share` of the sample or `min_compared`, whichever
is higher: stock down all hour, or the deadline hit before the answers came back; or any
stock-unconfirmed item.

v2 (`v2` in the report and the `v2=` summary line; a shadow under gate v1, see Gate): the
verdict without the stock oracle (checker-after-oracles design, section 3). It reads only the
node, replica and internal pairs (roles from the compare config's `pairs` and target kinds);
stock-pair outcomes are ignored, ours' `a-error` on any pair is ours-error, and an outcome of
no known pair is unattributed (a difference there is unexplained). FAIL = any unexplained
(incl. host-divergence, node-undecided, replica-both-fault), ours-error or config-error
(replica-identity-unread, replica-same-instance; ours' tip unread is not-compared and the
peer's peer-error) after the same re-check rule read on the v2
pairs, or any of v1's follow, restart, 5xx and log failures. INCONCLUSIVE, never PASS = a dry
run, unknown roles, any unattributed outcome, the deadline hit, a coverage floor missed
(V2_DIFF_SHARE, V2_NODE_MIN, V2_TOTAL_MIN), or many peer-error/peer-lagging items
(V2_PEER_UNAVAILABLE_SHARE). There is no acceptance path.

Gate (`gate` in the config): "v1" (default) gates on v1 and v2 is the shadow, as above; "v2"
gates on v2 (`status`, `reasons`, the exit code) and v1 becomes the shadow. Either way the
report keeps both: `v1` {status, reasons}, `v2`, and `gate`. Under "v2" no stock pair is needed.
"""

import argparse
import calendar
import collections
import fcntl
import hashlib
import json
import math
import os
import random
import re
import subprocess
import sys
import time
import tomllib
import urllib.parse
import urllib.request

UA = "hourly-check/1.0"
DEFAULTS = {
    "log": "",
    "compare_bin": "kda-compare",
    "compare_config": "",
    "native_url": "http://127.0.0.1:31361",
    "admin_url": "http://127.0.0.1:31369",
    "node_url": "http://127.0.0.1:31351",
    "network": "mainnet01",
    "unit": "",
    "out_dir": ".",
    "budget": 2000,
    "per_route": 300,
    "concurrency": 2,
    "deadline_minutes": 50,
    "recheck_delay_s": 30,
    "ready_max_lag": 20,
    # Follow check: how long a hash that is not on the node's branch waits for the node's
    # chain to settle (blocks are ~30 s apart), re-reading the cut every `fork_settle_poll_s`.
    # A lag-0 tip waits for the node's next block; a mismatch fewer than `fork_settle_depth`
    # blocks below the node's tip (the reorg window: the node's own branch at our height can
    # still switch, seen live 2026-12-08) is judged again on each deeper block until the node
    # is that many blocks past our height. One budget for every chain.
    "fork_settle_s": 300,
    "fork_settle_poll_s": 10,
    "fork_settle_depth": 3,
    "max_5xx_share": 0.005,
    "min_5xx": 2,
    "min_compared_share": 0.6,
    "min_compared": 200,
    # Node-forward probes (E1, `kda-compare probe-batch`): blocks per hour and the run's
    # read budget (node reads, queries to ours on every pair together). 0 blocks: off, and v2
    # stays INCONCLUSIVE (floor-probe). 32 blocks is about twice the floor of 15 compared;
    # 400 node reads are up to 200 draws, each a window of 32 heights keeping one block
    # with a user tx (chosen with the seed) (2-6% of mainnet blocks have one; at most a quarter of the probed blocks
    # may be empty, so a block per draw ran out of reads below the floor); 800 queries is about
    # 12 per non-empty block on a REST and a GraphQL pair, with room for paging and retries.
    "probe_blocks": 32,
    "probe_max_node_reads": 400,
    "probe_max_queries": 800,
    # Golden corpus (D, `kda-compare golden replay`): the corpus directory on this host (built
    # by `kda-compare golden classify`, docs/comparison.md "Golden corpus"; no default: unset
    # means off, and v2 stays INCONCLUSIVE, floor-golden) and the entries replayed per hour (a
    # slice that rotates through the whole corpus; an int of at least the floor of 50, checked at
    # config load, `config_errors`).
    "golden_dir": None,
    "golden_slice": 100,
    # Which verdict sets `status`, the exit code and the wrapper's line (GATES): "v1" (the
    # stock-based verdict gates, v2 is the shadow) or "v2" (the verdict without the stock
    # oracle gates; v1 is still computed, as the shadow, and kept in the report's `v1`). Under
    # "v2" the compare config needs no stock pair (no chainweb_data, kda_txs, graphql_oracle).
    "gate": "v1",
}
GATES = ("v1", "v2")
SIGNATURES_KEPT = 5000
# Examples kept per report: unexplained ones, and separately the stock-unconfirmed ones (their
# own cap and their own saved signatures, so a burst of them never pushes out or marks `seen`
# a real unexplained example).
EXAMPLES_KEPT = 20
UNCONFIRMED_EXAMPLES_KEPT = 20
# The node row stats kda-compare prints per node-pair outcome (`rows`), summed per route.
ROW_STATS = ("listed", "sampled", "checked", "mismatched", "unchecked", "unavailable", "budget",
             "selection_unchecked", "window_blocks", "window_missing")
# The `/txs/recent` completeness window's outcome per item (`rows.window`), counted as
# `window_<outcome>`: `checked` ran; `tip` skipped near the node's tip; the others skipped for
# another reason (`none`/`wide`: no window of 1 to 3 heights in ours' answer, `cap`: the item's
# read cap left no room, `budget`: the run's node read budget ran out, `unavailable`: a node
# read failed). `ours_not_2xx` counts items where ours did not answer 2xx (not compared).
WINDOW_OUTCOMES = ("checked", "tip", "none", "wide", "cap", "budget", "unavailable")
ROW_COUNTS = ROW_STATS + tuple("window_" + w for w in WINDOW_OUTCOMES) + ("window_other", "ours_not_2xx")

# Harness outcome classes (kda-compare) -> hourly classes. Anything else is a difference.
EQUAL = {"match"}
ALLOWED = {"allowlisted"}
# Allowlist ids of a refusal ours makes on purpose, as stock does, with no data on either side:
# `graphql-stock-complexity-refusal` (a GraphQL document over stock's complexity limit;
# kda-compare checks the cost itself). An allowlisted outcome with only these ids is
# `refused-as-stock`: it does not fail the hour, but nothing was compared, so it stays out of
# COMPARED and every coverage floor, and does not clear a difference on a re-check.
REFUSED_IDS = {"graphql-stock-complexity-refusal"}
REFUSED = "refused-as-stock"
# The same for ours' own response cap: `search-response-cap-refusal` (a `/txs/search` answer over
# 8 MB, 503; kda-compare checks the size itself). Its lines in the hour's request log are not
# held against the hour's 5xx share either (`cap_refusals_served`).
OVER_CAP_IDS = {"search-response-cap-refusal"}
OVER_CAP = "refused-over-cap"
# The cap refuses an answer only after ours built it, over 8 MB of JSON: a faster 503 is not it.
OVER_CAP_MIN_MS = 5.0
GAP = {"known-gap"}
# kda-compare's GraphQL replica pair: `replica-settled` (a difference a re-check at a stable
# common tip found equal) and `replica-tip-skew` (equal only after the clamp dropped rows while
# the hosts' tips stood far apart) are timing, never equal.
TIMING = {"skew", "reorg", "oracle-tip", "replica-settled", "replica-tip-skew"}
# kda-compare's `oracle-fault`: stock answered a server fault (GraphQL 5xx or
# INTERNAL_SERVER_ERROR; chainweb-data 5xx on a `next` cursor in our format, which it cannot
# read) while ours answered well (a 2xx with data; kda-compare reports ours failing too as a
# difference instead). Not compared, so never equal; any other pair of the item still counts.
STOCK = {"b-error", "oracle-fault"}
# The replica pairs (ours against a peer host of our build). `peer-error` (the peer did not
# answer) and `peer-lagging` (a balance-bearing operation refused because the peer lagged the
# node by more than 20 blocks, kda-compare's fixed lag tolerance, not this script's
# `ready_max_lag`) are a coverage loss, not a wrong answer: not compared. Nothing alerts on the
# `peer-lagging` share in v1; v2 does (the peer-unavailable gate, V2_PEER_UNAVAILABLE_SHARE,
# and the differential floor, which counts neither as compared). Gates on dirty rows, the drain
# and not ready are not built yet.
# A peer answer flagged `extensions.nodeReadIncomplete` (a degraded node read) with data equal
# to ours' on every round is `peer-error`; a flag that clears on a later round settles. Ours
# still flagged is `a-node-incomplete` (see THROTTLED). Different data stays a diff.
# `replica-identity-unread` (a side answered its tip without its instance id: a proxy that drops
# the header, or not our build) and `replica-same-instance` (the peer is ours reached by another
# address) are config errors: they FAIL the hour. Since the split by side, the peer's tip unread
# is `replica-identity-unread-peer` (peer-error: PEER_UNREAD) and ours' is
# `replica-identity-unread-ours` (not compared: OURS_UNREAD); a verdict line of an older
# kda-compare that still says `replica-identity-unread` for either stays a config error.
# Unexplained (FAIL): a difference the node referee settles, `host-divergence:a` or
# `host-divergence:peer` (the named host disagrees with the node, the other matches it), or
# cannot settle, `node-undecided`; `replica-both-fault` (ours and the peer both answered a
# server fault; once stock is gone nothing else catches a fault of ours on every host, so it
# fails the hour rather than lowering coverage); replica-diff, replica-tip-unsettled and
# peer-not-our-build.
# The node pairs' classes, shared by the REST row checks (kda-compare `node_rows`) and the
# GraphQL node checks (`graphql_node.rs`, the `["<ours>", "node"]` pair): `node-diff` is
# unexplained like any other class (REST: a row the node contradicts, or a `/txs/recent` window
# missing a tx; GraphQL: the node refutes ours' answer). `node-unreachable` (a node read failed)
# and `node-unprovable` (nothing the node can prove, e.g. an empty list or coinbase rows only, a
# selection that cannot be told, ours not 2xx, the node read budget spent, or a GraphQL field or
# part of a list the node cannot prove: never equal) are not compared. A near-tip GraphQL
# difference that a second check found equal is `skew` (timing). In v2 the GraphQL node checks
# count toward node coverage only on a pair whose A side is ours (`pair_roles`): unreachable and
# unprovable are attempted, not compared.
NODE_CHECK_DIFF = {"node-diff"}
# The golden replay's classes (`kda-compare golden replay`): `golden-diff` and `shape-diff` (ours
# changed an answer that cannot change; `shape-diff` when it also breaks the E6 shape catalogue)
# are unexplained, `golden-shed` (ours' designed load shedding) is not compared, `golden-config`
# (a corpus or golden-update manifest error, or an update that cannot apply to this build) is a
# config error.
GOLDEN_DIFF = {"golden-diff", "shape-diff"}
NODE_CHECK_NOT_COMPARED = {"node-unreachable", "node-unprovable"}
# kda-compare's `cursor-unreadable`: a request replayed with ours' `next=` cursor that
# chainweb-data answers 500 with exactly "Invalid next token" (it cannot read our cursor
# format). Structural, not an outage: not compared, and not stock-unavailable either. The
# coverage floors count compared items only, so they do not move; the stock-unavailable count
# drops and not-compared rises by the same number.
CURSOR = {"cursor-unreadable"}
PEER_UNREAD = {"replica-identity-unread-peer"}
# `replica-identity-unread-ours` (ours answered its tip but no tip could be read from it on an
# item's first reading, e.g. ours' own read cut by its request deadline during a storage stall)
# is not compared, never timing: timing counts toward the coverage floors, and the same class
# also covers a lasting fault of ours' tip read (a 200 whose errors carry another fault, a
# dropped `lastBlockHeight`, a 4xx from a moved route). A single one only costs that item's
# replica comparison; a lasting one drops the differential floor and makes the hour
# INCONCLUSIVE instead of passing with no replica comparisons. Ours not answering its tip at
# all stays `a-error`.
OURS_UNREAD = {"replica-identity-unread-ours"}
NOT_COMPARED = {"no-oracle", "bad-request", "a-paused", "gen-error", "peer-error", "peer-lagging",
                "golden-shed"} | NODE_CHECK_NOT_COMPARED | CURSOR | PEER_UNREAD | OURS_UNREAD
CONFIG = {"replica-identity-unread", "replica-same-instance", "golden-config"}
REFEREE = {"node-undecided"}
REFEREE_PREFIX = "host-divergence:"
OURS = {"a-error"}
# kda-compare's `a-throttled`: ours answered with its own per-client throttle (a GraphQL error
# whose `extensions.limit` is `pact_rate` or `pact_busy`, docs/graphql.md), still on after
# kda-compare backed off and retried. The replay sends many Pact items from one client, so it
# can drain ours' bucket. Not compared, so never a pass of that request: its own class,
# `throttled`, counted on the summary lines. Any other error stays `a-error`. A throttled item
# is asked again after `recheck_delay_s` (the bucket has refilled by then); still throttled on
# that re-check, it is ours-error (a limiter that never lets the client through is a real
# fault: a bucket that never refills, a rate key shared by every client, a burst below a full
# request). Many throttled items, or a route with every item throttled, make the hour
# INCONCLUSIVE (`throttle_cover`).
# `a-node-incomplete` (ours' answer still flagged `extensions.nodeReadIncomplete` on the last
# round, data equal to the peer's) is not a pass and is asked again after `recheck_delay_s`,
# but a flag still there on the re-check is not ours-error: ours told the client its node read
# was incomplete and gave the same data as the peer, which is the designed answer while a read
# node is briefly on another branch. It stays `throttled`, so the cover gate still counts it
# and many of them make the hour INCONCLUSIVE. Only `a-throttled` on both passes is ours-error.
# `a-search-busy` (ours' search gate refused the replayed search: REST 503 "too many searches in
# flight", 429 for a client whose search queue is full, 504 for a queued search whose turn did
# not come, each with its exact body, on `/txs/search`, `/txs/events?search=` and the native
# `/search/*`; GraphQL's `transactionsByPactCode` with the gate's code and message after
# retries) is designed load shedding, not a fault: the replay sends its items from one address
# against `search.per_client`, and the hosts' checkers replay against each other. Like
# `a-node-incomplete` it is asked again and never becomes ours-error, but stays `throttled` for
# the cover gate. Any other 5xx of ours, or the gate's text under another status, is `a-error`.
THROTTLED = {"a-throttled", "a-node-incomplete", "a-search-busy"}
# What each THROTTLED class says about ours, for the reasons text: the class an item ended
# `throttled` with names the cause (`throttle_causes` counts them), so a node read that stayed
# incomplete is not reported as a throttle. `short` fills "every sampled item <short> on ..",
# `long` fills "N of M sampled items <long> after retries".
THROTTLE_TEXT = {"a-throttled": ("throttled", "throttled by ours"),
                 "a-node-incomplete": ("node-read-incomplete", "answered by ours with the node read still incomplete"),
                 "a-search-busy": ("search-busy", "refused by ours' search gate")}
# The throttle cover gate: INCONCLUSIVE when more items than max(THROTTLE_MAX,
# ceil(THROTTLE_SHARE * sampled)) end throttled, or when every sampled item of a route does.
THROTTLE_MAX = 5
THROTTLE_SHARE = 0.02
# kda-compare's `legacy-cmd`: the node serves a re-encoded cmd for an old tx (it does not hash
# to the request key), so the outcome is flagged even when every projected field agrees. With
# no difference recorded it is `legacy-equal`; with any difference it stays unexplained.
LEGACY = {"legacy-cmd"}
# Worst first: an item takes the worst class of its pairs.
ORDER = ["config-error", "ours-error", "unexplained", "throttled", "timing", "known-gap", "allowlisted", "legacy-equal", "equal",
         REFUSED, OVER_CAP, "stock-unavailable", "not-compared"]
LETTER = {"allowlisted": "a", "known-gap": "d", "timing": "c", "unexplained": "b?"}
# Classes of an item whose answers were compared (a difference was compared too).
COMPARED = ("equal", "legacy-equal", "allowlisted", "known-gap", "timing", "unexplained",
            "ours-error")
# A re-check turns a difference into (c) timing only when the item is one of these overall
# and every pair that differed is one of these on its own (`recheck_clears`).
RECHECK_CLEARS = ("equal", "allowlisted")
EXIT = {"PASS": 0, "FAIL": 1, "INCONCLUSIVE": 3}
# v1 only: an item whose first-pass difference was only against stock pairs, and whose re-check
# found those stock pairs failing (`b-error`, `oracle-fault`) with nothing else wrong: stock
# could not re-confirm its own difference. Not compared and not a pass: the hour is at best
# INCONCLUSIVE. Ours failing or differing anywhere on the re-check is never softened.
UNCONFIRMED = "stock-unconfirmed"
PRINT_ORDER = ORDER[:3] + [UNCONFIRMED] + ORDER[3:] + ["not-run"]

# Pair roles (`pair_roles`), from the compare config: `node` (B is "node" or a node_local
# target), `replica` (A and B both kda_indexer_compat, or both kda_indexer_graphql: ours on
# another host), `internal` (B is ours' native API) and `stock` (chainweb-data, kda-txs,
# kda-txs-via-cwd, the GraphQL oracle).
STOCK_KINDS = {"chainweb_data", "kda_txs", "kda_txs_via_cwd", "graphql_oracle"}
OUR_PEER_KINDS = {"kda_indexer_compat", "kda_indexer_graphql"}
# Our own kinds: a pair counts toward ours (node, replica, internal role) only when its A side
# is one of these. A stock-vs-node or stock-vs-native pair never does.
OUR_KINDS = OUR_PEER_KINDS | {"kda_indexer_native"}

# The v2 verdict (checker-after-oracles design, section 3), computed in shadow next to the v1
# verdict above, which stays the one that sets the exit code. v2 reads only the node, replica
# and internal pairs; stock-pair outcomes are `ignored`, except ours' own failure (`a-error`)
# on any pair, which is ours-error. An outcome whose pair is not tagged or not in the compare
# config is `unattributed`: a difference there is unexplained, anything else makes the hour
# INCONCLUSIVE. Worst first, as ORDER.
V2_ROLES = ("node", "replica", "internal")
V2_ORDER = ["config-error", "ours-error", "unexplained", "unattributed", "throttled", "timing", "known-gap",
            "allowlisted", "legacy-equal", "equal", REFUSED, OVER_CAP, "peer-lagging", "peer-error", "not-compared",
            "ignored"]
V2_COMPARED = set(COMPARED)
# Coverage floors (design 3.2). Differential: items where a replica pair compared, at least
# max(ceil(0.6 x sampled), 1) when anything was sampled. Node: items where a node pair
# compared, at least min(100, items with a node pair): every one in a small hour. Total: items
# compared on any v2 pair, at least 200. Peer unavailable: INCONCLUSIVE when the items with
# `peer-error` or `peer-lagging` reach max(1, ceil(10% of the items with a replica pair)), so a
# pass needs fewer than that, and with under 10 such items a single lost one is enough. Probes
# (E1, `probe_family`): at least 15 blocks compared and 50 queries to ours on them, counted
# only on pairs whose A is ours (node role); a probe block that compared also tops up the total.
# Golden (D, `golden_family`): at least 50 corpus entries compared in the hour's slice, counted
# only on outcomes whose A is ours (`golden_roles`); a compared entry also tops up the total. A
# golden diff (`golden-diff`, `shape-diff`: an answer that cannot change on the chain changed)
# is unexplained; a corpus or golden-update manifest error (`golden-config`) is a config error.
V2_DIFF_SHARE = 0.6
V2_NODE_MIN = 100
V2_TOTAL_MIN = 200
V2_PEER_UNAVAILABLE_SHARE = 0.1
V2_PROBE_MIN_BLOCKS = 15
V2_PROBE_MIN_QUERIES = 50
V2_GOLDEN_MIN = 50
# Reason codes of v2 (`<code>: <text>` in the report, codes on the `v2=` summary line).
# FAIL: unexplained, ours-error, config-error, replay-error, lag, hash, halted,
# follow-incomplete, served-lag, restart, 5xx, no-lines. INCONCLUSIVE: dry-run, roles,
# unattributed, deadline, floor-differential, floor-node, floor-total, peer-unavailable,
# floor-probe, floor-golden, golden-replay-error (the golden replay did not run, with its
# reason), throttle-cover (`throttle_cover`).
V2_FAIL_CODES = ("unexplained", "ours-error", "config-error", "replay-error", "lag", "hash",
                 "halted", "follow-incomplete", "served-lag", "restart", "5xx", "no-lines")
V2_INCONCLUSIVE_CODES = ("dry-run", "roles", "unattributed", "deadline", "floor-differential",
                         "floor-node", "floor-total", "peer-unavailable", "floor-probe",
                         "floor-golden", "golden-replay-error", "throttle-cover")


def write_private(path, text):
    """Writes `path` with mode 0640: reports and state hold request paths and variables."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o640)
    with os.fdopen(fd, "w") as f:
        os.fchmod(f.fileno(), 0o640)
        f.write(text)


def hour_window(hour):
    """(start_ms, end_ms, label) of `YYYY-MM-DDTHH` (UTC), or of the last full hour."""
    if hour:
        t = calendar.timegm(time.strptime(hour, "%Y-%m-%dT%H"))
    else:
        t = (int(time.time()) // 3600 - 1) * 3600
    return t * 1000, (t + 3600) * 1000, time.strftime("%Y-%m-%dT%H", time.gmtime(t))


def log_files(path):
    """The current log and its rotations that exist, oldest first."""
    out, i = [], 1
    while os.path.exists("%s.%d" % (path, i)):
        out.append("%s.%d" % (path, i))
        i += 1
    out.reverse()
    if os.path.exists(path):
        out.append(path)
    return out


def read_window(paths, start_ms, end_ms, counts):
    for p in paths:
        try:
            if os.path.getmtime(p) * 1000 < start_ms:
                continue  # last written before the hour began: none of its lines are in it
        except OSError:
            continue
        with open(p, encoding="utf-8", errors="replace") as f:
            for line in f:
                try:
                    e = json.loads(line)
                except ValueError:
                    counts["bad-line"] += 1
                    continue
                if start_ms <= e.get("t", 0) < end_ms:
                    if e.get("local") is True:
                        counts["skipped-local"] += 1  # loopback or internal peer: replays
                        continue
                    yield e


def gql_request(e):
    """(query, variables, operationName) of a logged GraphQL request, or (None, reason)."""
    if e.get("method") == "POST":
        if e.get("gql_cut"):
            return None, "body-cut"
        g = e.get("gql")
        if isinstance(g, list):
            return None, "batch"
        if not isinstance(g, dict) or not isinstance(g.get("query"), str):
            return None, "no-body"
        return (g["query"], g.get("variables") or {}, g.get("operationName")), None
    q = urllib.parse.parse_qs(urllib.parse.urlsplit(e.get("uri", "")).query)
    if "query" not in q:
        return None, "no-query"
    try:
        v = json.loads(q["variables"][0]) if "variables" in q else {}
    except ValueError:
        return None, "bad-variables"
    return (q["query"][0], v if isinstance(v, dict) else {}, (q.get("operationName") or [None])[0]), None


def operation_types(query):
    """Types of the top-level definitions of a GraphQL document, in order (`query`,
    `mutation`, `subscription`, `fragment`; a `{` shorthand is a query). Comments and strings
    are skipped, so neither a `# kdx:` line nor a string can hide or fake a definition."""
    out, depth, paren, expect, i, n = [], 0, 0, True, 0, len(query)
    while i < n:
        c = query[i]
        if c == "#":
            j = query.find("\n", i)
            i = n if j < 0 else j + 1
            continue
        if c == '"':
            if query.startswith('"""', i):
                j = query.find('"""', i + 3)
                while j > 0 and query[j - 1] == "\\":
                    j = query.find('"""', j + 3)
                i = n if j < 0 else j + 3
            else:
                j = i + 1
                while j < n and query[j] not in '"\n':
                    j += 2 if query[j] == "\\" else 1
                i = j + 1
            continue
        if c == "(":
            paren += 1
        elif c == ")":
            paren -= 1
        elif c == "{" and paren == 0:
            if depth == 0 and expect:
                out.append("query")
                expect = False
            depth += 1
        elif c == "}" and paren == 0:
            depth -= 1
            if depth == 0:
                expect = True
        elif (c.isalpha() or c == "_") and depth == 0 and paren == 0:
            j = i
            while j < n and (query[j].isalnum() or query[j] == "_"):
                j += 1
            if expect:
                out.append(query[i:j])
                expect = False
            i = j
            continue
        i += 1
    return out


def doc_skeleton(query):
    """The document with comments dropped and every string and number literal replaced by
    `$`, for the shape key: two documents that differ only in inline argument values (a
    client that writes `publicKey: "..."` into the document instead of a variable) are one
    shape, as two REST requests that differ only in parameter values are. Identifiers keep
    their digits (`a0`, `a1` aliases stay apart)."""
    out, i, n = [], 0, len(query)
    while i < n:
        c = query[i]
        if c == "#":
            j = query.find("\n", i)
            i = n if j < 0 else j + 1
            out.append(" ")
            continue
        if c == '"':
            if query.startswith('"""', i):
                j = query.find('"""', i + 3)
                while j > 0 and query[j - 1] == "\\":
                    j = query.find('"""', j + 3)
                i = n if j < 0 else j + 3
            else:
                j = i + 1
                while j < n and query[j] not in '"\n':
                    j += 2 if query[j] == "\\" else 1
                i = j + 1
            out.append("$")
            continue
        if c.isalpha() or c == "_":
            j = i
            while j < n and (query[j].isalnum() or query[j] == "_"):
                j += 1
            out.append(query[i:j])
            i = j
            continue
        if c.isdigit() or (c == "-" and i + 1 < n and query[i + 1].isdigit()):
            j = i + 1
            while j < n and (query[j].isalnum() or query[j] in ".+-"):
                j += 1
            out.append("$")
            i = j
            continue
        out.append(c)
        i += 1
    return "".join(out)


def doc_key(query):
    return hashlib.sha1(" ".join(doc_skeleton(query).split()).encode()).hexdigest()[:10]


def root_field(query):
    """Name of the first field of the document's first operation, past an alias
    (`{ a0: fungibleAccountsByPublicKey(...) ... }` is `fungibleAccountsByPublicKey`), or `?`.
    Read on the skeleton (no comments, no string literals), outside parentheses (variable
    defaults such as `= {a: b}`, directive arguments), and past leading fragment definitions."""
    s = doc_skeleton(query)
    i, n, paren, first, frag = 0, len(s), 0, True, False
    while i < n:
        c = s[i]
        if c == "(":
            paren += 1
        elif c == ")":
            paren -= 1
        elif paren == 0 and c == "{":
            if not frag:
                m = re.match(r"\{\s*([A-Za-z_]\w*)(\s*:\s*([A-Za-z_]\w*))?", s[i:])
                return (m.group(3) or m.group(1)) if m else "?"
            depth = 0
            while i < n:
                depth += {"{": 1, "}": -1}.get(s[i], 0)
                if depth == 0:
                    break
                i += 1
            first, frag = True, False
        elif paren == 0 and (c.isalpha() or c == "_"):
            j = i
            while j < n and (s[j].isalnum() or s[j] == "_"):
                j += 1
            if first:
                frag = s[i:j] == "fragment"
                first = False
            i = j
            continue
        i += 1
    return "?"


def route_of(e):
    """(route key, shape, replay item without id) of a log line, or (route key, None, reason)."""
    listener = e.get("listener")
    if listener == "graphql":
        r, why = gql_request(e)
        if r is None:
            return "graphql", None, why
        query, variables, op = r
        if any(t not in ("query", "fragment") for t in operation_types(query)):
            return "graphql", None, "not-query"
        rkey = "graphql:" + root_field(query)
        shape = "%s|%s|%s|%s" % (rkey, op or "", doc_key(query), ",".join(sorted(variables)))
        it = {"query": query, "variables": variables}
        if op:
            it["operationName"] = op
        return rkey, shape, it
    if listener != "compat":
        return str(listener), None, "listener"
    if e.get("method") not in ("GET", "HEAD"):
        return "compat:" + (e.get("route") or "?"), None, "method"
    if e.get("uri_cut"):
        return "compat:" + (e.get("route") or "?"), None, "uri-cut"
    u = urllib.parse.urlsplit(e["uri"])
    route = e.get("route") or u.path
    keys = sorted({k for k, _ in urllib.parse.parse_qsl(u.query, keep_blank_values=True)})
    return "compat:" + route, "compat:%s?%s" % (route, ",".join(keys)), {"path": e["uri"]}


def sample(entries, budget, per_route, seed):
    """Every distinct shape once (most frequent first), then up to `per_route` per route, at
    most `budget`; identical requests once. Returns (items, routes, skipped reasons)."""
    by_shape = collections.defaultdict(list)
    routes = collections.Counter()
    skipped = collections.Counter()
    for e in entries:
        rkey, shape, it = route_of(e)
        routes[rkey] += 1
        if shape is None:
            skipped["%s %s" % (rkey, it)] += 1
            continue
        by_shape[shape].append((rkey, it))
    rng = random.Random(seed)
    chosen, seen, per = [], set(), collections.Counter()

    def take(rkey, it):
        k = json.dumps(it, sort_keys=True)
        if k in seen or len(chosen) >= budget:
            return False
        seen.add(k)
        per[rkey] += 1
        chosen.append(dict(it, id="%d" % len(chosen), route=rkey))
        return True

    for shape in sorted(by_shape, key=lambda s: (-len(by_shape[s]), s)):
        rkey, it = rng.choice(by_shape[shape])
        take(rkey, it)
    pool = collections.defaultdict(list)
    for shape, xs in by_shape.items():
        for rkey, it in xs:
            pool[rkey].append(it)
    for rkey in sorted(pool):
        xs = pool[rkey]
        rng.shuffle(xs)
        for it in xs:
            if per[rkey] >= per_route or len(chosen) >= budget:
                break
            take(rkey, it)
    return chosen, routes, skipped


def add_row_stats(acc, rows):
    """Adds one node-pair outcome's `rows` to the per-route counts `acc` (ROW_COUNTS)."""
    for k in ROW_STATS:
        x = rows.get(k)
        acc[k] += x if isinstance(x, int) and not isinstance(x, bool) else 0
    w = rows.get("window")
    if isinstance(w, str):
        acc["window_" + w if w in WINDOW_OUTCOMES else "window_other"] += 1
    if rows.get("ours_status") is not None:
        acc["ours_not_2xx"] += 1


def outcome_class(o):
    """The hourly class of one pair's outcome in a `replay-batch` verdict line."""
    c = o.get("class")
    if c in CONFIG:
        return "config-error"
    if c in REFEREE or c in NODE_CHECK_DIFF or c in GOLDEN_DIFF or (isinstance(c, str) and c.startswith(REFEREE_PREFIX)):
        return "unexplained"
    if c in EQUAL:
        return "equal"
    if c in ALLOWED:
        ids = set(o.get("allowlist") or ())
        if ids and ids <= REFUSED_IDS:
            return REFUSED
        return OVER_CAP if ids and ids <= OVER_CAP_IDS else "allowlisted"
    if c in GAP:
        return "known-gap"
    if c in TIMING:
        return "timing"
    if c in STOCK:
        return "stock-unavailable"
    if c in NOT_COMPARED:
        return "not-compared"
    if c in THROTTLED:
        return "throttled"
    if c in OURS:
        return "ours-error"
    if c in LEGACY and no_difference(o):
        return "legacy-equal"
    return "unexplained"


def item_class(line):
    """The hourly class of one `replay-batch` verdict line."""
    if line.get("skip"):
        return "not-compared"
    classes = {outcome_class(o) for o in line.get("outcomes") or []}
    for c in ORDER:
        if c in classes:
            return c
    return "not-compared"


def recheck_clears(first, again):
    """True when the re-check `again` of an item whose first line `first` was unexplained
    clears it to (c) timing: the item is equal or allowlisted overall, and every pair that
    differed the first time is now equal or allowlisted on its own. A differing pair that now
    fails, lags or is not compared (`peer-error`, `peer-lagging`, `b-error`, ...) never clears:
    its difference was not compared again. Pairs are told apart by each outcome's `pair`
    (`a/b`); without it on every outcome, every outcome of the re-check must clear."""
    if again.get("skip") or item_class(again) not in RECHECK_CLEARS:
        return False
    old = first.get("outcomes") or []
    new = again.get("outcomes") or []
    if not new:
        return False
    if not all(isinstance(o.get("pair"), str) for o in old + new):
        return all(outcome_class(o) in RECHECK_CLEARS for o in new)
    differed = {o["pair"] for o in old if outcome_class(o) == "unexplained"}
    if not differed:
        return False
    for pair in differed:
        now = [outcome_class(o) for o in new if o["pair"] == pair]
        if not now or any(c not in RECHECK_CLEARS for c in now):
            return False
    return True


def pair_roles(path):
    """{"a/b": role} of the compare config's pairs (see STOCK_KINDS), or None when the config
    cannot be read. A pair of an unknown kind, or a pair string two pairs share with
    different roles, has no role: its outcomes are unattributed."""
    try:
        with open(path, "rb") as f:
            conf = tomllib.load(f)
    except (OSError, ValueError):
        return None
    targets = conf.get("targets") if isinstance(conf.get("targets"), dict) else {}

    def kind(name):
        t = targets.get(name)
        return t.get("kind") if isinstance(t, dict) else None

    out = {}
    for p in conf.get("pairs") or []:
        if not (isinstance(p, list) and len(p) == 2 and all(isinstance(x, str) for x in p)):
            continue
        a, b = p
        ka, kb = kind(a), ("node" if b == "node" else kind(b))
        if ka in OUR_KINDS and kb in ("node", "node_local"):
            role = "node"
        elif ka in OUR_PEER_KINDS and kb == ka:
            role = "replica"
        elif ka in OUR_KINDS and kb == "kda_indexer_native":
            role = "internal"
        elif kb in STOCK_KINDS:
            role = "stock"
        else:
            role = None
        key = "%s/%s" % (a, b)
        out[key] = role if out.get(key, role) == role else None
    return out


def role_of(o, roles):
    pair = o.get("pair")
    return roles.get(pair) if roles and isinstance(pair, str) else None


def stock_recheck_unconfirmed(first, again, roles):
    """True (v1: `stock-unconfirmed`, INCONCLUSIVE) when every pair that differed in `first`
    is a stock pair, each of them failed on the re-check (`b-error`, `oracle-fault`), and the
    re-check shows nothing worse elsewhere (no difference, ours-error or config-error). Needs
    every outcome tagged and the pair roles; otherwise False (the item stays unexplained)."""
    if not roles or again.get("skip"):
        return False
    old = first.get("outcomes") or []
    new = again.get("outcomes") or []
    if not old or not new or not all(isinstance(o.get("pair"), str) for o in old + new):
        return False
    if item_class(first) != "unexplained" or item_class(again) in ("config-error", "ours-error", "unexplained"):
        return False
    differed = {o["pair"] for o in old if outcome_class(o) == "unexplained"}
    if not differed or any(roles.get(p) != "stock" for p in differed):
        return False
    # A re-check that comes back `cursor-unreadable` counts like a stock failure here, so a
    # first-run difference can end INCONCLUSIVE rather than FAIL. Unchanged from before
    # `cursor-unreadable` existed (it was `oracle-fault`, a stock failure, then too): stock
    # still could not answer, so the re-check confirms nothing either way.
    for pair in differed:
        now = [outcome_class(o) for o in new if o["pair"] == pair]
        if not now or any(c != "stock-unavailable" and o.get("class") not in CURSOR
                          for c, o in zip(now, [o for o in new if o["pair"] == pair])):
            return False
    return True


def v2_outcome_class(o, roles):
    """The v2 class of one pair's outcome (see V2_ORDER)."""
    c = outcome_class(o)
    if c in ("config-error", "ours-error", "throttled"):
        return c
    role = role_of(o, roles)
    if role is None:
        return "unexplained" if c == "unexplained" else "unattributed"
    if role == "stock":
        return "ignored"
    if o.get("class") in ("peer-error", "peer-lagging"):
        return o["class"]
    if o.get("class") in PEER_UNREAD:
        return "peer-error" if role == "replica" else "not-compared"
    if c == "stock-unavailable":
        # B failed: on a replica pair the peer did not answer (REST `b-error`,
        # `oracle-fault`), counted by the peer-unavailable gate; on a node or internal pair
        # there is no answer to compare.
        return "peer-error" if role == "replica" else "not-compared"
    return c


def v2_item_class(line, roles):
    if line.get("skip"):
        return "not-compared"
    classes = {v2_outcome_class(o, roles) for o in line.get("outcomes") or []}
    for c in V2_ORDER:
        if c in classes:
            return c
    return "not-compared"


def v2_views(first, again, roles):
    """`first` and `again` with only the outcomes v2 reads (v2 pairs, and ours-error or
    config-error on any pair), for `recheck_clears`. When any outcome of either line is
    untagged or has no role, both whole lines: the re-check must then clear on every pair,
    stock included."""
    if any(role_of(o, roles) is None for o in (first.get("outcomes") or []) + (again.get("outcomes") or [])):
        return first, again

    def view(line):
        return dict(line, outcomes=[o for o in line.get("outcomes") or [] if role_of(o, roles) in V2_ROLES
                                    or outcome_class(o) in ("ours-error", "config-error")])
    return view(first), view(again)


def throttle_causes_of(line):
    """The THROTTLED classes (`a-throttled`, `a-node-incomplete`, `a-search-busy`) among the
    outcomes of a verdict line."""
    return {o.get("class") for o in line.get("outcomes") or []} & THROTTLED


def throttle_words(causes, which=0):
    """The reasons-text words for the THROTTLED classes in `causes` (a class -> count dict, or
    None): `which` 0 is the short form, 1 the long one. No cause known reads as a throttle."""
    named = sorted(c for c, n in (causes or {}).items() if n and c in THROTTLE_TEXT) or ["a-throttled"]
    return " or ".join(THROTTLE_TEXT[c][which] for c in named)


def has_throttled(line):
    """True when an outcome of the verdict line is in the `throttled` class (`a-throttled`,
    `a-node-incomplete` or `a-search-busy`): the item is asked again."""
    return not line.get("skip") and any(outcome_class(o) == "throttled" for o in line.get("outcomes") or [])


def has_own_throttle(line):
    """True when an outcome of the verdict line is ours' own throttle (`a-throttled`), not a
    node read still incomplete: only this, on both passes, is ours-error."""
    return not line.get("skip") and any(o.get("class") == "a-throttled" for o in line.get("outcomes") or [])


def with_recheck(first, again, roles):
    """`first` with what its re-check `again` says, for v1 and v2. Only an unexplained item can
    clear to timing; `recheck_throttled`: ours' own throttle (`a-throttled`) on both passes
    (ours-error; a node read still incomplete on both passes is not).
    `recheck_outcomes` keeps the re-check's outcomes: a throttled item takes a worse re-check
    class (`worse_than_throttled`), and its example and signature come from them."""
    return dict(first, recheck=item_class(again), recheck_outcomes=again.get("outcomes") or [],
                recheck_clears=item_class(first) == "unexplained" and recheck_clears(first, again),
                recheck_throttled=has_own_throttle(first) and has_own_throttle(again),
                recheck_unconfirmed=stock_recheck_unconfirmed(first, again, roles),
                recheck_v2=v2_item_class(again, roles),
                recheck_v2_clears=recheck_clears(*v2_views(first, again, roles)))


def worse_than_throttled(c, order):
    """True when class `c` ranks worse than `throttled` in `order` (ORDER or V2_ORDER). An item
    throttled on the first pass was compared only by its re-check, so a re-check class worse
    than throttled (a difference, ours or config failing) is the item's class; a clean re-check
    leaves it throttled, so the throttle cover still counts it."""
    return c in order and order.index(c) < order.index("throttled")


def v2_final_class(v, roles):
    """The v2 class of an item's line `v` (None: not run), after its re-check if it had one:
    an unexplained item becomes timing only when the re-check clears on the v2 pairs
    (`recheck_clears` on `v2_views`), and a re-check where ours failed, or a pair's config
    failed, is ours-error or config-error."""
    if v is None:
        return "not-run"
    c2 = v2_item_class(v, roles)
    if v.get("recheck_throttled") is True and c2 != "config-error":
        # Ours still throttled (`a-throttled`) ~30 s later, its bucket refilled: not a
        # transient but a fault. A node read still incomplete then is not (`has_own_throttle`).
        return "ours-error"
    if c2 == "throttled" and worse_than_throttled(v.get("recheck_v2"), V2_ORDER):
        return v["recheck_v2"]
    if c2 == "unexplained" and v.get("recheck_v2_clears") is True:
        # The differences become timing; the item's other outcomes keep their class, so an
        # unattributed outcome still makes the hour INCONCLUSIVE.
        rest = {v2_outcome_class(o, roles) for o in v.get("outcomes") or []} - {"unexplained"}
        # An outcome of no known pair (untagged, or a pair of no role) stays unattributed even
        # when its own difference cleared: it adds no v2 coverage either way.
        if any(role_of(o, roles) is None for o in v.get("outcomes") or []):
            rest.add("unattributed")
        return next(c for c in V2_ORDER if c in rest | {"timing"})
    for bad in ("config-error", "ours-error"):
        if c2 == bad:
            break
        if v.get("recheck_v2") == bad:
            return bad
    return c2


def no_difference(outcome):
    """True only when the outcome's record says, with an empty list, that nothing differed (a
    missing record or diff is not proof of equality)."""
    rec = outcome.get("record")
    return isinstance(rec, dict) and rec.get("diff") == []


def signature(rkey, line):
    """Route plus the JSON paths that differed: what makes a difference 'new'."""
    paths = set()
    for o in line.get("outcomes") or []:
        for d in ((o.get("record") or {}).get("diff") or [])[:6]:
            paths.add(re.sub(r"/\d+", "/N", str(d.get("path", "?"))) + " " + str(d.get("kind", "")))
        if o.get("class") not in EQUAL | ALLOWED:
            paths.add("class " + str(o.get("class")))
    return rkey + " :: " + " + ".join(sorted(paths))


def replay(cfg, items, deadline):
    """Runs `kda-compare replay-batch` on `items`: {id: verdict line}, with the time left
    before `deadline` (time.monotonic()); what has not answered by then is not-run."""
    left = deadline - time.monotonic()
    if left <= 0:
        return {}, "deadline"
    cmd = [cfg["compare_bin"], "--config", cfg["compare_config"], "replay-batch",
           "--concurrency", str(cfg["concurrency"])]
    inp = "".join(json.dumps({k: v for k, v in it.items() if k != "route"}) + "\n" for it in items)
    try:
        p = subprocess.run(cmd, input=inp, capture_output=True, text=True,
                           timeout=left)
    except subprocess.TimeoutExpired as ex:
        out = ex.stdout.decode() if isinstance(ex.stdout, bytes) else (ex.stdout or "")
        return parse_verdicts(out), "deadline"
    if p.returncode != 0:
        return parse_verdicts(p.stdout), "kda-compare exit %d: %s" % (p.returncode, p.stderr.strip()[-300:])
    return parse_verdicts(p.stdout), None


def probe_seed(label):
    """The probe sampler's seed for an hour: the same hour draws the same blocks."""
    return int(hashlib.sha256(("probe " + label).encode()).hexdigest()[:12], 16)


def run_probes(cfg, label, deadline, rechecks=None):
    """Runs `kda-compare probe-batch`: {id: verdict line} and an error (None, "deadline" or
    the failure). `rechecks`: re-check plans (`probe_recheck_plan`) instead of drawn blocks."""
    left = deadline - time.monotonic()
    if left <= 0:
        return {}, "deadline"
    cmd = [cfg["compare_bin"], "--config", cfg["compare_config"], "probe-batch",
           "--blocks", str(cfg["probe_blocks"]), "--seed", str(probe_seed(label)),
           "--max-node-reads", str(cfg["probe_max_node_reads"]),
           "--max-queries", str(cfg["probe_max_queries"])]
    for plan in rechecks or ():
        cmd += ["--recheck", json.dumps(plan, sort_keys=True)]
    try:
        p = subprocess.run(cmd, input="", capture_output=True, text=True, timeout=left)
    except subprocess.TimeoutExpired as ex:
        out = ex.stdout.decode() if isinstance(ex.stdout, bytes) else (ex.stdout or "")
        return parse_verdicts(out), "deadline"
    if p.returncode != 0:
        return parse_verdicts(p.stdout), "kda-compare probe-batch exit %d: %s" % (
            p.returncode, p.stderr.strip()[-300:])
    return parse_verdicts(p.stdout), None


PROBE_INCOMPLETE = ("refused", "shed", "partial", "capped", "unasked")


def probe_complete(o):
    """True when a probe outcome's stats show every planned query answered in full."""
    st = o.get("probe") or {}
    return st.get("budget") is not True and not any(int(st.get(k) or 0) for k in PROBE_INCOMPLETE)


def probe_recheck_plan(v, roles):
    """The re-check of an unexplained probe line `v`: {"chain", "height", "block", "pairs":
    {pair: [query keys]}} with exactly the queries that differed on each unexplained pair
    (`probe.differed`), or None when a differing pair names none (it cannot be re-asked, so
    it stays unexplained)."""
    if not (isinstance(v.get("chain"), int) and isinstance(v.get("height"), int)
            and isinstance(v.get("block"), str)):
        return None
    pairs = {}
    for o in v.get("outcomes") or []:
        if v2_outcome_class(o, roles) != "unexplained":
            continue
        keys = (o.get("probe") or {}).get("differed")
        if not isinstance(o.get("pair"), str) or not isinstance(keys, list) or not keys \
                or not all(isinstance(k, str) for k in keys):
            return None
        pairs[o["pair"]] = sorted(set(keys))
    if not pairs:
        return None
    return {"chain": v["chain"], "height": v["height"], "block": v["block"], "pairs": pairs}


def probe_recheck_clears(first, again, plan, roles):
    """True when the re-check `again` clears the probe diff of `first`: the same block, every
    pair that differed asked again on exactly its differing queries (`probe.asked`), each of
    them answered in full, and every such pair equal (`recheck_clears` on `v2_views`). A pair
    that matches elsewhere, or a differing query that is refused, shed, partial or not asked,
    never clears."""
    if again is None or again.get("skip") or again.get("block") != first.get("block"):
        return False
    for pair, keys in plan["pairs"].items():
        now = [o for o in again.get("outcomes") or [] if o.get("pair") == pair]
        if len(now) != 1 or not probe_complete(now[0]):
            return False
        if sorted((now[0].get("probe") or {}).get("asked") or []) != keys:
            return False
    return recheck_clears(*v2_views(first, again, roles))


def probes(cfg, label, deadline, roles):
    """The hour's probe lines {id: line}, each unexplained block probed once more after
    `recheck_delay_s` (same deadline) on exactly the queries that differed: it becomes timing
    only when `probe_recheck_clears`, else it keeps its first class; and the error."""
    got, err = run_probes(cfg, label, deadline)
    plans = []
    for v in got.values():
        if v2_item_class(v, roles) == "unexplained":
            plan = probe_recheck_plan(v, roles)
            if plan:
                plans.append((v, plan))
    if plans:
        time.sleep(max(0.0, min(cfg["recheck_delay_s"], deadline - time.monotonic())))
        again, err2 = run_probes(cfg, label, deadline, [p for _, p in plans])
        err = err or err2
        for v, plan in plans:
            a = again.get(v["id"])
            if a is not None:
                v["recheck_v2"] = v2_item_class(a, roles)
                v["recheck_v2_clears"] = probe_recheck_clears(v, a, plan, roles)
    return got, err


def probe_family(lines, roles, err=None):
    """The v2 `probe` family from the probe lines: blocks attempted (a pair whose A is ours
    answered for them), compared (their v2 class is compared and every node-role outcome
    answered every planned query in full), incomplete (no difference, but a node-role outcome
    refused, shed, partial, capped, unasked or out of budget: not compared and not in the
    floor), queries to ours on the compared blocks' node-role outcomes, per-class counts,
    skipped blocks by reason, and the floor."""
    fam = {"implemented": True, "attempted": 0, "compared": 0, "not_compared": 0, "incomplete": 0,
           "queries": 0, "classes": {}, "skipped": {}, "floor_blocks": V2_PROBE_MIN_BLOCKS,
           "floor_queries": V2_PROBE_MIN_QUERIES, "error": err}
    items = []
    for v in lines.values():
        if v.get("skip"):
            fam["skipped"][str(v["skip"])] = fam["skipped"].get(str(v["skip"]), 0) + 1
            continue
        ours = [o for o in v.get("outcomes") or [] if role_of(o, roles) == "node"]
        c2 = v2_final_class(v, roles)
        incomplete = c2 not in ("unexplained", "ours-error", "config-error") and any(
            not probe_complete(o) for o in ours)
        if incomplete:
            c2 = "not-compared"
        items.append((v, c2))
        fam["classes"][c2] = fam["classes"].get(c2, 0) + 1
        if not ours:
            continue
        fam["attempted"] += 1
        if incomplete:
            fam["incomplete"] += 1
        if c2 in V2_COMPARED:
            fam["compared"] += 1
            fam["queries"] += sum(int((o.get("probe") or {}).get("queries") or 0) for o in ours
                                  if v2_outcome_class(o, roles) in V2_COMPARED)
        else:
            fam["not_compared"] += 1
    return fam, items


def golden_slot(label):
    """The golden slice's slot for an hour: hours since the epoch, so consecutive hours walk
    the whole corpus in order."""
    return calendar.timegm(time.strptime(label, "%Y-%m-%dT%H")) // 3600


def golden_roles(path):
    """{"<target>/golden": "golden"} for every target of the compare config whose kind is ours:
    a golden outcome counts only when its A is ours. {} when the config cannot be read."""
    try:
        with open(path, "rb") as f:
            conf = tomllib.load(f)
    except (OSError, ValueError, TypeError):
        return {}
    targets = conf.get("targets") if isinstance(conf.get("targets"), dict) else {}
    return {"%s/golden" % n: "golden" for n, t in targets.items()
            if isinstance(t, dict) and t.get("kind") in OUR_KINDS}


def golden_ours(path):
    """ours' targets for the golden replay, from the compare config: the A sides of its
    `[<ours>, "node"]` pairs (loopback, `kda-compare check-config`), one per API. Returns
    ({"--rest-ours": name, "--gql-ours": name}, None), only the APIs found, or (None, why)
    when the config cannot be read, has no such pair, or has two for one API: a peer of the
    same kind is never replayed as ours by name order."""
    try:
        with open(path, "rb") as f:
            conf = tomllib.load(f)
    except (OSError, ValueError, TypeError) as ex:
        return None, "compare config unreadable: %s" % ex
    targets = conf.get("targets") if isinstance(conf.get("targets"), dict) else {}
    found = {"--rest-ours": set(), "--gql-ours": set()}
    for p in conf.get("pairs") or []:
        if not (isinstance(p, list) and len(p) == 2 and p[1] == "node" and isinstance(p[0], str)):
            continue
        t = targets.get(p[0])
        kind = t.get("kind") if isinstance(t, dict) else None
        if kind == "kda_indexer_compat":
            found["--rest-ours"].add(p[0])
        elif kind == "kda_indexer_graphql":
            found["--gql-ours"].add(p[0])
    if any(len(v) > 1 for v in found.values()):
        return None, "several ours targets with a node pair for one API: %s" % ", ".join(
            "%s %s" % (k, sorted(v)) for k, v in sorted(found.items()) if len(v) > 1)
    out = {k: next(iter(v)) for k, v in found.items() if v}
    if not out:
        return None, "no [<ours>, \"node\"] pair in the compare config: no ours target to replay"
    return out, None


def run_golden(cfg, label, deadline):
    """Runs `kda-compare golden replay` on the hour's slice against the local ours targets
    (`golden_ours`): {id: line} and an error (None, "deadline" or the failure)."""
    left = deadline - time.monotonic()
    if left <= 0:
        return {}, "deadline"
    ours, why = golden_ours(cfg["compare_config"])
    if why:
        return {}, why
    cmd = [cfg["compare_bin"], "--config", cfg["compare_config"], "golden", "replay",
           "--corpus", cfg["golden_dir"], "--slice", str(cfg["golden_slice"]),
           "--slot", str(golden_slot(label)), "--ours-metrics", cfg["admin_url"] + "/metrics"]
    for k, v in sorted(ours.items()):
        cmd += [k, v]
    try:
        p = subprocess.run(cmd, input="", capture_output=True, text=True, timeout=left)
    except subprocess.TimeoutExpired as ex:
        out = ex.stdout.decode() if isinstance(ex.stdout, bytes) else (ex.stdout or "")
        return parse_verdicts(out), "deadline"
    except OSError as ex:
        return {}, "kda-compare golden replay did not start: %s" % ex
    if p.returncode != 0:
        return parse_verdicts(p.stdout), "kda-compare golden replay exit %d: %s" % (
            p.returncode, p.stderr.strip()[-300:])
    return parse_verdicts(p.stdout), None


def golden_family(lines, roles, err=None, failed=False):
    """The v2 `golden` family from the golden replay lines: entries attempted (an outcome whose
    A is ours), compared (their v2 class is compared), not compared, per-class counts (the
    corpus or manifest error line included, as config-error), the slice and build summaries,
    the config errors' notes, and the floor. `failed`: the replay did not run (`err` says why)."""
    fam = {"implemented": True, "attempted": 0, "compared": 0, "not_compared": 0, "classes": {},
           "floor": V2_GOLDEN_MIN, "error": err, "failed": bool(failed), "slice": None, "build": None,
           "config_errors": []}
    items = []
    for v in lines.values():
        if v.get("skip") == "summary":
            for k in ("slice", "build"):
                if k in v:
                    fam[k] = v[k]
            continue
        c2 = v2_item_class(v, roles)
        items.append((v, c2))
        fam["classes"][c2] = fam["classes"].get(c2, 0) + 1
        if c2 == "config-error":
            for o in v.get("outcomes") or []:
                note = (o.get("record") or {}).get("note")
                if note:
                    fam["config_errors"].append(json.dumps(note)[:300])
        if not any(role_of(o, roles) == "golden" for o in v.get("outcomes") or []):
            continue
        fam["attempted"] += 1
        if c2 in V2_COMPARED:
            fam["compared"] += 1
        else:
            fam["not_compared"] += 1
    return fam, items


def parse_verdicts(text):
    out = {}
    for line in text.splitlines():
        try:
            v = json.loads(line)
        except ValueError:
            continue
        if isinstance(v, dict) and "id" in v:
            out[str(v["id"])] = v
    return out


def get_json(url, accept="application/json", timeout=20):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": accept})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def get_text(url, timeout=20):
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode()


METRIC = re.compile(r'^([a-zA-Z_:][\w:]*)(?:\{(.*)\})?\s+(\S+)')


def parse_metrics(text):
    """[(name, {label: value}, float)] of an OpenMetrics text."""
    out = []
    for line in text.splitlines():
        m = METRIC.match(line)
        if not m or line.startswith("#"):
            continue
        labels = dict(re.findall(r'(\w+)="((?:[^"\\]|\\.)*)"', m.group(2) or ""))
        try:
            out.append((m.group(1), labels, float(m.group(3))))
        except ValueError:
            pass
    return out


def metrics_facts(samples):
    f = {"http_5xx": collections.Counter(), "http_total": collections.Counter(),
         "halted": [], "lag": {}, "dirty_rows": None, "reqlog": {}}
    for name, lab, v in samples:
        if name == "kdx_http_requests_total" and lab.get("api") in ("compat", "graphql"):
            k = "%s %s" % (lab["api"], lab.get("route"))
            f["http_total"][k] += v
            if lab.get("status", "").startswith("5"):
                f["http_5xx"][k] += v
        elif name == "kdx_chain_halted" and v:
            f["halted"].append(lab.get("chain"))
        elif name == "kdx_chain_lag_blocks":
            f["lag"][lab.get("chain")] = v
        elif name == "kdx_balance_dirty_rows":
            f["dirty_rows"] = (f["dirty_rows"] or 0) + v
        elif name == "kdx_request_log_lines_total":
            f["reqlog"][lab.get("result")] = v
    return f


def post_json(url, body, accept="application/json", timeout=20):
    req = urllib.request.Request(url, data=json.dumps(body).encode(), method="POST",
                                 headers={"User-Agent": UA, "Accept": accept,
                                          "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read())


def canonical_hash(cfg, ch, height, upper):
    """The node's canonical block hash of chain `ch` at `height` on the branch that ends at
    `upper` (a cut hash): `header/branch` returns only that branch's ancestors, never an orphan
    sibling (a plain `header?minheight` range lists both). None when the node has no block
    there on that branch, or when an item does not name its height."""
    h = post_json("%s/chainweb/0.0/%s/chain/%s/header/branch?minheight=%d&maxheight=%d"
                  % (cfg["node_url"], cfg["network"], ch, height, height),
                  {"lower": [], "upper": [upper]},
                  accept="application/json;blockheader-encoding=object")
    hashes = [x.get("hash") for x in h.get("items") or [] if x.get("height") == height]
    return hashes[0] if len(hashes) == 1 else None


def ours_hash_at(cfg, ch, height):
    """Ours' block hash of chain `ch` at `height` now: the block route's (the headers table),
    but only as far as `/status` (the ingest checkpoint, what the sample read) allows it. A
    checkpoint still at `height` with another hash is the one returned, so a checkpoint that
    stays wrong is not hidden by a right table. None when ours has no block there, or its
    checkpoint is below `height` or missing."""
    tip = next((c for c in get_json(cfg["native_url"] + "/status").get("chains") or []
                if str(c.get("chain")) == ch), {})
    if tip.get("height") is None or tip["height"] < height:
        return None
    try:
        block = get_json("%s/api/v1/chains/%s/blocks/%d" % (cfg["native_url"], ch, height)).get("hash")
    except urllib.error.HTTPError as ex:
        if ex.code == 404:
            return None
        raise
    if tip["height"] == height and tip.get("hash") != block:
        return tip.get("hash")
    return block


def settled_cut(cfg, ch, height, ours_hash, wait, min_height=None):
    """The node's cut entry for chain `ch` once its tip fork at `height` is settled: re-read
    the cut until the chain reaches `min_height` (default `height + 1`: a child landed, so the
    branch below it is the one the node built on) or its tip at `height` is `ours_hash`. `wait` = {"left": seconds} is
    the follow check's one waiting budget (`fork_settle_s`), shared by every chain. It is
    wall-clock: the cut reads count as well as the sleeps (its end is kept in `wait["until"]`
    from the first call), and each read's timeout is cut to what is left (at least 1 s), so
    the whole wait ends within the budget plus about one second.
    Returns (entry, settled); on time-out the last entry read, unsettled."""
    if "until" not in wait:
        wait["until"] = time.monotonic() + wait["left"]
    url = "%s/chainweb/0.0/%s/cut" % (cfg["node_url"], cfg["network"])
    if min_height is None:
        min_height = height + 1
    f = {}
    while True:
        left = wait["until"] - time.monotonic()
        cut = get_json(url, timeout=max(1.0, min(20.0, left)))
        f = {str(k): v for k, v in (cut.get("hashes") or {}).items()}.get(ch) or {}
        fh = f.get("height")
        if fh is not None and f.get("hash") and (fh >= min_height or (fh == height and f["hash"] == ours_hash)):
            return f, True
        left = wait["until"] - time.monotonic()
        wait["left"] = max(0.0, left)
        if left <= 0:
            return f, False
        # A poll interval of 0 or less would busy-loop until the budget ends: at least 1 s.
        poll = max(1.0, cfg.get("fork_settle_poll_s", DEFAULTS["fork_settle_poll_s"]))
        time.sleep(min(poll, left))


def settle_hash(cfg, ch, height, ours_hash, wait, f, row):
    """Judges ours' `ours_hash` at `height` against the node's canonical branch, starting from
    the cut entry `f` (None: wait for the node's next block first), inside the reorg window.
    A match of the sampled hash on the node's branch passes at once. A mismatch fewer than
    `fork_settle_depth` blocks below the node's tip is not final: the node's own branch at that
    height can still switch (it held a sibling there and built on it, then reorged onto ours),
    so it is judged again on each deeper block ([`settled_cut`], the shared `fork_settle_s`
    budget) until the node's chain is `fork_settle_depth` blocks past `height`.
    Ours can reorg too, after `/status` was sampled: on each mismatch ours' hash is read again
    ([`ours_hash_at`]). Once a re-read differs (`row["reread_hash"]`, the last one) ours passes
    only at the settle depth, with its last two re-reads, on two cuts of the node, both on the
    node's branch (one block deeper is awaited when only the last one is). Ours going back to a
    hash it had left fails (`row["flapped"]`), and so does a mismatch the node was already
    `fork_settle_depth` blocks past when first sampled: that is no reorg around the sample.
    Sets `row["hash_ok"]`, and `row["depth"]` (how far past `height` the node's chain was at
    the last judgement); `row["unsettled"]` when the budget ran out first, which fails
    (nothing proves ours)."""
    depth = max(1, int(cfg.get("fork_settle_depth", DEFAULTS["fork_settle_depth"])))
    sampled, target = f is not None, height + 1
    seen, agree = [ours_hash], 0
    while True:
        if f is None:
            # Only the sampled hash may settle on the node's tip at `height` itself.
            f, settled = settled_cut(cfg, ch, height, ours_hash if len(seen) == 1 else None, wait, target)
            row["resampled"] = True
            if not settled:
                row["hash_ok"] = False
                row["unsettled"] = True
                return
        if len(seen) == 1 and f["height"] == height and f.get("hash") == ours_hash:
            row["hash_ok"] = True  # the node's tip is now ours
            return
        row["depth"] = f["height"] - height
        node_hash = canonical_hash(cfg, ch, height, f["hash"])
        if len(seen) == 1 and node_hash == ours_hash:
            row["hash_ok"] = True
            return
        if sampled and row["depth"] >= depth:
            row["hash_ok"] = False
            return
        sampled = False
        now = ours_hash_at(cfg, ch, height)
        if now != seen[-1]:
            row["reread_hash"] = now
            if now in seen:
                row["hash_ok"] = False
                row["flapped"] = True
                return
            seen.append(now)
            agree = 0
        agree = agree + 1 if now is not None and now == node_hash else 0
        if row["depth"] >= depth and agree != 1:
            row["hash_ok"] = agree > 1
            return
        # Judge again once the node has a deeper block.
        target, f = f["height"] + 1, None


def reread_text(rep):
    """The chains whose hash was judged on a re-read of ours, for the verdict lines ("" when
    none was): `chain 8 at 7521811 (passed)`."""
    return ", ".join("chain %s at %s (%s)" % (ch, r.get("ours"), "passed" if r.get("hash_ok") else "failed")
                     for ch, r in rep["follow"]["chains"].items() if "reread_hash" in r)


def chain_follow(cfg):
    """Ours (native /status) against the node's cut, per chain: lag and hash at our height.

    The hash is judged on the node's canonical branch (`header/branch` with upper = the cut's
    hash), never a plain header range, which also lists orphan siblings. A tip at lag 0 whose
    hash differs from the cut's may be a tip fork the node has not settled (two blocks at the
    tip, the cut on the one that loses), so it is re-judged on a later cut once the node's
    chain is past our height ([`settled_cut`]): the branch from that descendant down to our
    height is the one the node's next block built on. `hash_ok` is False when ours' hash is
    off that branch, or when the node's chain does not move past our height within
    `fork_settle_s` (`unsettled`: nothing proves ours); `resampled` records that the re-sample
    ran. Every mismatch, at lag 0 or behind, is judged inside the reorg window
    ([`settle_hash`]): it fails only once the node's chain is `fork_settle_depth` blocks past
    our height and ours is still off its branch."""
    res = {"chains": {}, "errors": []}
    try:
        st = get_json(cfg["native_url"] + "/status")
        cut = get_json("%s/chainweb/0.0/%s/cut" % (cfg["node_url"], cfg["network"]))
    except Exception as ex:  # noqa: BLE001
        res["errors"].append("status/cut: %s" % ex)
        return res
    node = {str(c): v for c, v in (cut.get("hashes") or {}).items()}
    wait = {"left": cfg.get("fork_settle_s", DEFAULTS["fork_settle_s"])}
    for c in st.get("chains") or []:
        ch = str(c.get("chain"))
        n = node.get(ch) or {}
        ours_h, ours_hash = c.get("height"), c.get("hash")
        row = {"ours": ours_h, "node": n.get("height"), "halted": bool(c.get("halted"))}
        if ours_h is not None and n.get("height") is not None:
            row["lag"] = n["height"] - ours_h
            try:
                if ours_hash and n["height"] == ours_h:
                    row["hash_ok"] = ours_hash == n.get("hash")
                    if not row["hash_ok"]:
                        settle_hash(cfg, ch, ours_h, ours_hash, wait, None, row)
                elif ours_hash and n["height"] > ours_h:
                    if not n.get("hash"):
                        # The branch is judged from the cut's hash: without one there is no
                        # check, so it fails loudly rather than leaving hash_ok unset.
                        row["hash_ok"] = False
                        res["errors"].append("cut %s has no hash at height %s" % (ch, n["height"]))
                    else:
                        settle_hash(cfg, ch, ours_h, ours_hash, wait, n, row)
            except Exception as ex:  # noqa: BLE001
                res["errors"].append("header %s@%s: %s" % (ch, ours_h, ex))
        res["chains"][ch] = row
    return res


def unit_state(unit):
    if not unit:
        return None
    try:
        out = subprocess.run(["systemctl", "show", unit, "-p", "NRestarts", "-p", "MainPID",
                              "-p", "ActiveState"], capture_output=True, text=True, timeout=10).stdout
    except (OSError, subprocess.TimeoutExpired):
        return None
    return dict(x.split("=", 1) for x in out.splitlines() if "=" in x)


def served_stats(entries):
    by = collections.defaultdict(lambda: {"n": 0, "5xx": 0, "429": 0, "ms": []})
    lag = None
    for e in entries:
        rkey = "%s %s" % (e.get("listener"), e.get("route") or "unmatched")
        s = by[rkey]
        s["n"] += 1
        st = int(e.get("status", 0))
        s["5xx"] += 500 <= st < 600
        s["429"] += st == 429
        s["ms"].append(float(e.get("ms", 0)))
        if e.get("lag_max") is not None:
            lag = max(lag or 0, e["lag_max"])
    out = {}
    for k, s in by.items():
        ms = sorted(s["ms"])
        out[k] = {"n": s["n"], "5xx": s["5xx"], "429": s["429"],
                  "p50_ms": ms[len(ms) // 2] if ms else None,
                  "p99_ms": ms[min(len(ms) - 1, int(len(ms) * 0.99))] if ms else None}
    return out, lag


def cap_refusals_served(entries, paths, served):
    """Sets `refused_over_cap` on the `served` routes: the hour's compat 503 lines of exactly the
    requests `paths`, whose replay is OVER_CAP (kda-compare confirmed the refusal). Not counted:
    a line that carries `reject` (one of ours' own limiters refused it, whatever its name), one
    answered in under OVER_CAP_MIN_MS, another request's 503, sampled or not, and any other
    status. The log holds neither the body nor its size, so an unnamed 503 of the same request
    that took longer is taken for the cap's."""
    for e in entries:
        if (e.get("listener") == "compat" and int(e.get("status", 0)) == 503 and e.get("uri") in paths
                and "reject" not in e and float(e.get("ms", 0)) >= OVER_CAP_MIN_MS):
            s = served["compat %s" % (e.get("route") or "unmatched")]
            s["refused_over_cap"] = s.get("refused_over_cap", 0) + 1


def failures(rep, cfg, c):
    """[(code, text)]: the reasons the hour FAILs, with `c` the item classes (v1's or v2's)."""
    why = []
    if c.get("unexplained"):
        why.append(("unexplained", "%d unexplained difference(s)" % c["unexplained"]))
    if c.get("ours-error"):
        why.append(("ours-error", "%d ours-error" % c["ours-error"]))
    if c.get("config-error"):
        why.append(("config-error", "%d config-error (a replica peer whose instance is unreadable or is ours)"
                    % c["config-error"]))
    if rep["replay"].get("error"):
        why.append(("replay-error", "replay: " + rep["replay"]["error"]))
    lim = cfg["ready_max_lag"]
    for ch, r in rep["follow"]["chains"].items():
        if r.get("lag") is not None and r["lag"] > lim:
            why.append(("lag", "chain %s lag %d > %d" % (ch, r["lag"], lim)))
        if r.get("hash_ok") is False:
            budget = cfg.get("fork_settle_s", DEFAULTS["fork_settle_s"])
            if r.get("flapped"):
                why.append(("hash", "chain %s hash at height %s is not stable: ours went back to a block it had "
                            "left while it was read again" % (ch, r["ours"])))
            elif r.get("unsettled") and r.get("depth") is None:
                why.append(("hash", "chain %s hash differs from the node's tip at height %s, and the node's "
                            "chain did not move past it within %ss" % (ch, r["ours"], budget)))
            elif r.get("unsettled"):
                why.append(("hash", "chain %s hash differs from the node's canonical branch at height %s "
                            "with the node %d block(s) past it, and the node's chain did not reach %d "
                            "blocks past it within %ss" % (
                                ch, r["ours"], r["depth"],
                                cfg.get("fork_settle_depth", DEFAULTS["fork_settle_depth"]), budget)))
            elif r.get("depth") is not None:
                why.append(("hash", "chain %s hash differs from the node's canonical branch at height %s "
                            "once the node's chain was %d block(s) past it" % (ch, r["ours"], r["depth"])))
            else:
                why.append(("hash", "chain %s hash differs from the node's canonical branch at height %s"
                            % (ch, r["ours"])))
        if r.get("halted"):
            why.append(("halted", "chain %s halted" % ch))
    if rep["follow"]["errors"]:
        why.append(("follow-incomplete", "follow check incomplete: " + "; ".join(rep["follow"]["errors"])[:300]))
    if rep["served_lag_max"] is not None and rep["served_lag_max"] > lim:
        why.append(("served-lag", "served with lag %d > %d during the hour" % (rep["served_lag_max"], lim)))
    if rep.get("restarts"):
        why.append(("restart", "restart: " + rep["restarts"]))
    for k, s in rep["served"].items():
        over_cap = s.get("refused_over_cap", 0)
        n = s["5xx"] - over_cap
        if n >= cfg["min_5xx"] and n > cfg["max_5xx_share"] * s["n"]:
            why.append(("5xx", "%s: %d of %d answers 5xx%s" % (
                k, n, s["n"], " (and %d refused over the response cap)" % over_cap if over_cap else "")))
    if rep["lines"] == 0:
        why.append(("no-lines", "no request log lines in the hour (log off, wrong path, or no traffic)"))
    return why


def verdict(rep, cfg):
    """(status, reasons) of a report: PASS, FAIL, or INCONCLUSIVE (no failure, but too few
    requests compared, or a difference against stock that stock could not re-confirm)."""
    c = rep["replay"]["classes"]
    why = [t for _, t in failures(rep, cfg, c)]
    if why:
        return "FAIL", why
    if rep["replay"].get("dry_run"):
        return "PASS", why
    compared = sum(c.get(k, 0) for k in COMPARED)
    need = max(math.ceil(cfg["min_compared_share"] * rep.get("sampled", 0)), cfg["min_compared"])
    if compared < need:
        why.append(
            "%d of %d sampled requests compared, below the floor of %d (stock-unavailable %d, "
            "not-compared %d, %snot-run %d%s)" % (
                compared, rep.get("sampled", 0), need, c.get("stock-unavailable", 0),
                c.get("not-compared", 0),
                "".join("%s %d, " % (k, c[k]) for k in (REFUSED, OVER_CAP) if c.get(k)),
                c.get("not-run", 0),
                ", deadline hit" if rep["replay"].get("deadline_hit") else "")
            + ("; by family: " + coverage_text(rep["coverage"]) if rep.get("coverage") else ""))
    causes = rep["replay"].get("throttle_causes")
    cover = throttle_cover(c, rep["replay"].get("per_route") or {}, rep.get("sampled", 0), causes)
    if cover:
        why.append(cover)
    if rep["replay"].get("throttled_unchecked"):
        # v2 is INCONCLUSIVE `deadline` here too.
        why.append("%d %s item(s) not re-checked, deadline hit" % (
            rep["replay"]["throttled_unchecked"], throttle_words(causes)))
    if c.get(UNCONFIRMED):
        why.append("%d difference(s) against stock not re-confirmed: stock failed on the re-check "
                   "(%s)" % (c[UNCONFIRMED], UNCONFIRMED))
    return ("INCONCLUSIVE", why) if why else ("PASS", why)


def throttle_cover(classes, per_route, sampled, causes=None):
    """Why throttling hides too much of the hour (None: it does not): more items throttled than
    max(THROTTLE_MAX, ceil(THROTTLE_SHARE * sampled)), or a route whose every sampled item is
    throttled (a whole route family uncompared while the global floors still pass). Items not
    compared for another reason (`not-compared`, a refusal, v2 `ignored`) do not stop a route counting as
    wholly throttled. `causes` (THROTTLED class -> items, as `throttle_causes`) names what the
    items were: throttled by ours, or ours' node read still incomplete."""
    why = []
    n, cap = classes.get("throttled", 0), max(THROTTLE_MAX, math.ceil(THROTTLE_SHARE * sampled))
    if n > cap:
        why.append("%d of %d sampled items %s after retries, cap %d" % (
            n, sampled, throttle_words(causes, 1), cap))
    whole = sorted(r for r, pc in per_route.items() if pc.get("throttled") and pc["throttled"] == sum(
        k for c, k in pc.items() if c not in ("not-compared", "ignored", REFUSED, OVER_CAP)))
    if whole:
        why.append("every sampled item %s on %s" % (throttle_words(causes), ", ".join(whole)))
    return "; ".join(why) or None


def v2_verdict(rep, cfg):
    """(status, ["<code>: <text>"]) of the v2 shadow verdict. Never PASS on a dry run, with
    the pair roles unknown, with an unattributed outcome, with the deadline hit or an item
    not run, or below a coverage floor."""
    v2 = rep["v2"]
    c = v2.get("classes") or {}
    fail = failures(rep, cfg, c)
    pc = ((v2.get("families") or {}).get("probe") or {}).get("classes") or {}
    for code in ("unexplained", "ours-error", "config-error"):
        if pc.get(code):
            fail.append((code, "probes: %d block(s) %s against the node" % (pc[code], code)))
    gf = (v2.get("families") or {}).get("golden") or {}
    gc = gf.get("classes") or {}
    for code in ("unexplained", "ours-error", "config-error"):
        if gc.get(code):
            fail.append((code, "golden: %d item(s) %s%s" % (
                gc[code], code, " (%s)" % "; ".join(gf.get("config_errors") or [])[:300]
                if code == "config-error" and gf.get("config_errors") else "")))
    if fail:
        return "FAIL", ["%s: %s" % x for x in fail]
    inc = []
    if rep["replay"].get("dry_run"):
        return "INCONCLUSIVE", ["dry-run: nothing replayed"]
    if v2.get("roles") is None:
        inc.append(("roles", "the compare config's pairs could not be read"))
    if c.get("unattributed"):
        inc.append(("unattributed", "%d item(s) with an outcome of no known pair" % c["unattributed"]))
    cover = throttle_cover(c, v2.get("per_route") or {}, rep.get("sampled", 0),
                           rep["replay"].get("throttle_causes"))
    if cover:
        inc.append(("throttle-cover", cover))
    if rep["replay"].get("deadline_hit") or c.get("not-run"):
        inc.append(("deadline", "deadline hit, %d item(s) not run" % c.get("not-run", 0)))
    fam = v2["families"]
    sampled = rep.get("sampled", 0)
    d, n = fam["differential"], fam["node"]
    if d["compared"] < d["floor"]:
        inc.append(("floor-differential", "differential: peer unavailable, %d of %d sampled compared on a "
                    "replica pair, floor %d" % (d["compared"], sampled, d["floor"])))
    if n["compared"] < n["floor"]:
        inc.append(("floor-node", "node: %d of %d items with a node pair compared, floor %d"
                    % (n["compared"], n["attempted"], n["floor"])))
    if v2["total"]["compared"] < v2["total"]["floor"]:
        inc.append(("floor-total", "%d item(s) compared on node, replica or internal pairs, floor %d"
                    % (v2["total"]["compared"], v2["total"]["floor"])))
    p = fam.get("probe") or {}
    if p.get("implemented") and (p["compared"] < p["floor_blocks"] or p["queries"] < p["floor_queries"]):
        inc.append(("floor-probe", "probes: %d block(s) compared with %d queries to ours, floor %d blocks and "
                    "%d queries (attempted %d, not compared %d, incomplete %d, skipped %d%s)" % (
                        p["compared"], p["queries"], p["floor_blocks"], p["floor_queries"], p["attempted"],
                        p["not_compared"], p.get("incomplete", 0), sum(p["skipped"].values()),
                        "; " + p["error"] if p.get("error") else "")))
    if gf.get("implemented") and not gf.get("dry_run"):
        if gf.get("failed"):
            inc.append(("golden-replay-error", "golden: the replay did not run: %s" % gf.get("error")))
        if gc.get("unattributed"):
            inc.append(("unattributed", "golden: %d item(s) whose A is not ours" % gc["unattributed"]))
        if gf.get("compared", 0) < gf.get("floor", V2_GOLDEN_MIN):
            inc.append(("floor-golden", "golden: %d of %d entries compared, floor %d (not compared %d%s)" % (
                gf.get("compared", 0), gf.get("attempted", 0), gf.get("floor", V2_GOLDEN_MIN),
                gf.get("not_compared", 0), "; " + gf["error"] if gf.get("error") else "")))
    lost = d["peer_error"] + d["peer_lagging"]
    if lost and lost >= max(1, math.ceil(V2_PEER_UNAVAILABLE_SHARE * d["attempted"])):
        inc.append(("peer-unavailable", "peer-error %d, peer-lagging %d of %d items with a replica pair"
                    % (d["peer_error"], d["peer_lagging"], d["attempted"])))
    if inc:
        return "INCONCLUSIVE", ["%s: %s" % x for x in inc]
    return "PASS", []


def v2_families(per_item, sampled):
    """The v2 coverage block from [(v2 item class, {role: set of v2 outcome classes})]."""
    fam = {r: {"attempted": 0, "compared": 0, "peer_error": 0, "peer_lagging": 0} for r in V2_ROLES}
    total = 0
    for c2, by_role in per_item:
        total += c2 in V2_COMPARED
        for role, cs in by_role.items():
            f = fam[role]
            f["attempted"] += 1
            f["compared"] += bool(cs & V2_COMPARED)
            f["peer_error"] += "peer-error" in cs
            f["peer_lagging"] += "peer-lagging" in cs
    out = {"differential": dict(fam["replica"], sampled=sampled,
                                floor=max(math.ceil(V2_DIFF_SHARE * sampled), 1) if sampled else 0),
           "node": dict(fam["node"], floor=min(V2_NODE_MIN, fam["node"]["attempted"])),
           "internal": fam["internal"],
           "golden": {"implemented": True}}
    return out, {"compared": total, "floor": V2_TOTAL_MIN}


def v2_line(rep):
    """One line for logs: `v2=<status> <counts> codes=<codes>`."""
    v2 = rep.get("v2") or {}
    c = v2.get("classes") or {}
    fam = v2.get("families") or {}
    d, n = fam.get("differential") or {}, fam.get("node") or {}
    codes = sorted({r.split(":", 1)[0] for r in v2.get("reasons") or []})
    reread = sum("reread_hash" in r for r in ((rep.get("follow") or {}).get("chains") or {}).values())
    return ("v2=%s unexplained=%d ours-error=%d config-error=%d unattributed=%d throttled=%d %s"
            "peer-error=%d peer-lagging=%d compared=%d/%d differential=%d/%d node=%d/%d codes=%s" % (
                v2.get("status", "NONE"), c.get("unexplained", 0), c.get("ours-error", 0),
                c.get("config-error", 0), c.get("unattributed", 0), c.get("throttled", 0),
                "hash-reread=%d " % reread if reread else "", d.get("peer_error", 0),
                d.get("peer_lagging", 0), (v2.get("total") or {}).get("compared", 0), rep.get("sampled", 0),
                d.get("compared", 0), d.get("sampled", 0), n.get("compared", 0), n.get("attempted", 0),
                ",".join(codes) or "-"))


def family_of(route):
    """The coverage family of a route key: `graphql` for the GraphQL listener's routes, `compat`
    for the chainweb-data compatible REST routes (`compat:<route>`); anything else keeps the
    prefix before the first colon."""
    return route.split(":", 1)[0]


def coverage(items, per_route, deadline_hit=False):
    """Per-family coverage of the sample: {"families": {fam: {sampled, compared, not_compared,
    not_run}}, "sampled", "compared", "not_compared", "not_run", "deadline_hit"}. compared =
    the classes in COMPARED; not_compared = asked but nothing compared (stock-unavailable,
    refused-as-stock, refused-over-cap, not-compared); not_run = no answer (deadline). A family that has sampled items but
    compared none is not covered, whatever the other families compared. `per_route` is
    replay.per_route ({} for a dry run: everything counts as sampled only)."""
    fams = {}

    def fam(route):
        return fams.setdefault(family_of(route), {"sampled": 0, "compared": 0, "not_compared": 0, "not_run": 0})

    for it in items:
        fam(it["route"])["sampled"] += 1
    for route, pc in per_route.items():
        f = fam(route)
        f["compared"] += sum(pc.get(k, 0) for k in COMPARED)
        f["not_run"] += pc.get("not-run", 0)
        f["not_compared"] += sum(v for k, v in pc.items() if k not in COMPARED and k != "not-run")
    tot = {k: sum(f[k] for f in fams.values()) for k in ("sampled", "compared", "not_compared", "not_run")}
    return dict(tot, families=fams, deadline_hit=bool(deadline_hit))


def coverage_text(cov):
    """`compat 95/100 compared, graphql 0/60 compared` (compared/sampled), sorted by family."""
    return ", ".join("%s %d/%d compared" % (k, f["compared"], f["sampled"])
                     for k, f in sorted(cov["families"].items()))


def run(cfg, label, start_ms, end_ms, dry, deadline=None):
    """One hour's check. `deadline` (time.monotonic()) bounds the replay and the re-check
    together; default `deadline_minutes` from now."""
    if deadline is None:
        deadline = time.monotonic() + cfg["deadline_minutes"] * 60
    counts = collections.Counter()
    entries = list(read_window(log_files(cfg["log"]), start_ms, end_ms, counts))
    items, routes, skipped = sample(entries, cfg["budget"], cfg["per_route"], label)
    served, lag = served_stats(entries)
    rep = {"hour": label, "lines": len(entries), "bad_lines": counts["bad-line"],
           "skipped_local": counts["skipped-local"],
           "routes": dict(routes), "skipped": dict(skipped), "sampled": len(items),
           "served": served, "served_lag_max": lag,
           "replay": {"classes": {}, "per_route": {}, "examples": [], "not_run": 0,
                      "deadline_hit": False},
           "v2": {"classes": {}, "per_route": {}}}
    roles = pair_roles(cfg["compare_config"]) if cfg.get("compare_config") else None
    rep["v2"]["roles"] = roles
    v2_items = []
    state_path = os.path.join(cfg["out_dir"], "hourly-state.json")
    try:
        with open(state_path) as f:
            state = json.load(f)
    except (OSError, ValueError):
        state = {}
    # Oldest first; a signature seen again moves to the end, so the newest are kept.
    seen = dict.fromkeys(s for s in state.get("signatures", []) if isinstance(s, str))
    seen_unconfirmed = dict.fromkeys(s for s in state.get("unconfirmed_signatures", []) if isinstance(s, str))
    rep["replay"]["unconfirmed_examples"] = []
    node_rows = {}
    if dry:
        rep["replay"]["dry_run"] = True
    if not dry and items:
        got, err = replay(cfg, items, deadline)
        # Asked again: every unexplained item, and every item where ours was throttled.
        diffs = [it for it in items if it["id"] in got and (item_class(got[it["id"]]) == "unexplained"
                                                            or has_throttled(got[it["id"]]))]
        if diffs:
            time.sleep(max(0.0, min(cfg["recheck_delay_s"], deadline - time.monotonic())))
            again, err2 = replay(cfg, diffs, deadline)
            err = err or err2
            for it in diffs:
                v = again.get(it["id"])
                if v is not None:
                    got[it["id"]] = with_recheck(got[it["id"]], v, roles)
        cls = collections.Counter()
        per = collections.defaultdict(collections.Counter)
        over_cap = set()
        for it in items:
            v = got.get(it["id"])
            c = "not-run" if v is None else item_class(v)
            r = v.get("recheck") if v is not None else None
            from_recheck = False
            if v is not None and v.get("recheck_throttled") is True and c != "config-error":
                c = "ours-error"
            elif v is not None and v.get("recheck_clears") is True:
                c = "timing"
            elif r == "ours-error":
                c = "ours-error"
            elif c == "throttled" and worse_than_throttled(r, ORDER):
                # Throttled first, then a real answer on the re-check: the re-check is the only
                # comparison the item got, so its difference (or failure) is the item's class.
                c, from_recheck = r, True
            elif v is not None and v.get("recheck_unconfirmed") is True:
                c = UNCONFIRMED
            if c == "throttled" and "recheck" not in v:
                # Never asked again (the deadline cut the re-check): a limiter that never
                # refills would look the same, so v1 cannot pass on it (`verdict`).
                rep["replay"]["throttled_unchecked"] = rep["replay"].get("throttled_unchecked", 0) + 1
            if c == "throttled":
                tc = rep["replay"].setdefault("throttle_causes", {})
                for k in throttle_causes_of(v):
                    tc[k] = tc.get(k, 0) + 1
            cls[c] += 1
            per[it["route"]][c] += 1
            if c == OVER_CAP:
                over_cap.add(it["path"])
            # v2 (shadow): the same re-check, read on the v2 pairs only.
            c2 = v2_final_class(v, roles)
            by_role = {}
            if v is not None and not v.get("skip"):
                for o in v.get("outcomes") or []:
                    role = role_of(o, roles)
                    if role in V2_ROLES:
                        by_role.setdefault(role, set()).add(v2_outcome_class(o, roles))
            v2_items.append((c2, by_role))
            rep["v2"]["classes"][c2] = rep["v2"]["classes"].get(c2, 0) + 1
            pr = rep["v2"]["per_route"].setdefault(it["route"], {})
            pr[c2] = pr.get(c2, 0) + 1
            if v is not None and not v.get("skip"):
                for o in v.get("outcomes") or []:
                    if role_of(o, roles) == "node" and isinstance(o.get("rows"), dict):
                        acc = node_rows.setdefault(it["route"], dict.fromkeys(ROW_COUNTS, 0))
                        add_row_stats(acc, o["rows"])
            if c in ("unexplained", UNCONFIRMED):
                src = {"outcomes": v["recheck_outcomes"]} if from_recheck else v
                sig = signature(it["route"], src)
                sigs, examples, cap = ((seen, rep["replay"]["examples"], EXAMPLES_KEPT) if c == "unexplained"
                                       else (seen_unconfirmed, rep["replay"]["unconfirmed_examples"],
                                             UNCONFIRMED_EXAMPLES_KEPT))
                new = sig not in sigs
                sigs.pop(sig, None)
                sigs[sig] = True
                if len(examples) < cap:
                    rec = next((o.get("record") for o in src.get("outcomes") or [] if o.get("record")), {}) or {}
                    examples.append({
                        "route": it["route"], "new": new, "signature": sig, "class": c,
                        "request": it.get("path") or (it.get("query", "")[:200] + " " + json.dumps(it.get("variables"))[:200]),
                        "pair": "%s/%s" % (rec.get("a_target"), rec.get("b_target")),
                        "diff": json.dumps(rec.get("diff"))[:600]})
        cap_refusals_served(entries, over_cap, served)
        rep["replay"]["classes"] = dict(cls)
        rep["replay"]["per_route"] = {k: dict(v) for k, v in per.items()}
        rep["replay"]["not_run"] = cls.get("not-run", 0)
        if err and err != "deadline":
            rep["replay"]["error"] = err
        elif err == "deadline":
            rep["replay"]["deadline_hit"] = True
    probe_lines, probe_err = {}, None
    if not dry and cfg.get("compare_config") and cfg["probe_blocks"] > 0:
        probe_lines, probe_err = probes(cfg, label, deadline, roles)
    elif not dry and cfg["probe_blocks"] <= 0:
        probe_err = "probes off (probe_blocks = 0)"
    elif not dry:
        probe_err = "probes off (no compare_config)"
    golden_lines, golden_err, golden_failed = {}, None, False
    if not dry and cfg.get("compare_config") and cfg.get("golden_dir"):
        golden_lines, golden_err = run_golden(cfg, label, deadline)
        # Not run, or exited nonzero (not the hour's deadline): a named INCONCLUSIVE reason.
        golden_failed = golden_err is not None and golden_err != "deadline"
    elif not dry and not cfg.get("golden_dir"):
        golden_err = "golden off (no golden_dir)"
    elif not dry:
        golden_err = "golden off (no compare_config)"
    rep["coverage"] = coverage(items, rep["replay"]["per_route"], rep["replay"]["deadline_hit"])
    rep["follow"] = chain_follow(cfg)
    try:
        m = metrics_facts(parse_metrics(get_text(cfg["admin_url"] + "/metrics")))
    except Exception as ex:  # noqa: BLE001
        m = None
        rep["follow"]["errors"].append("metrics: %s" % ex)
    unit = unit_state(cfg["unit"])
    prev = state.get("last") or {}
    if m:
        rep["metrics"] = {"halted": m["halted"], "max_lag": max(m["lag"].values(), default=None),
                          "dirty_rows": m["dirty_rows"],
                          "dirty_rows_delta": (m["dirty_rows"] - prev["dirty_rows"])
                          if m["dirty_rows"] is not None and prev.get("dirty_rows") is not None else None,
                          "request_log": m["reqlog"],
                          "http_5xx_delta": {k: v - prev.get("http_5xx", {}).get(k, 0)
                                             for k, v in m["http_5xx"].items()
                                             if v - prev.get("http_5xx", {}).get(k, 0) > 0}}
        for ch in m["halted"]:
            rep["follow"]["chains"].setdefault(str(ch), {})["halted"] = True
    rep["unit"] = unit
    if unit and prev.get("unit"):
        p = prev["unit"]
        if unit.get("NRestarts") != p.get("NRestarts") or unit.get("MainPID") != p.get("MainPID"):
            rep["restarts"] = "NRestarts %s -> %s, MainPID %s -> %s" % (
                p.get("NRestarts"), unit.get("NRestarts"), p.get("MainPID"), unit.get("MainPID"))
    if unit and unit.get("ActiveState") not in (None, "active"):
        rep["restarts"] = "unit %s" % unit.get("ActiveState")
    rep["status"], rep["reasons"] = verdict(rep, cfg)
    rep["pass"] = rep["status"] == "PASS"
    rep["v2"]["families"], rep["v2"]["total"] = v2_families(v2_items, rep["sampled"])
    if not dry:
        pf, probe_items = probe_family(probe_lines, roles, probe_err)
        rep["v2"]["families"]["probe"] = pf
        # Probe blocks are items of their own, apart from the sampled requests' classes: their
        # classes are in the family (a probe diff is unexplained and FAILs v2, a node failure
        # is not compared), and a compared block tops up the total.
        rep["v2"]["total"]["compared"] += pf["compared"]
        rep["v2"]["probe_examples"] = []
        for v, c2 in probe_items:
            if c2 in ("unexplained", "ours-error") and len(rep["v2"]["probe_examples"]) < EXAMPLES_KEPT:
                for o in v.get("outcomes") or []:
                    if v2_outcome_class(o, roles) in ("unexplained", "ours-error"):
                        rec = o.get("record") or {}
                        ex = {"id": v.get("id"), "block": v.get("block"), "pair": o.get("pair"), "class": c2,
                              "diff": json.dumps(rec.get("diff") or rec.get("note"))[:600]}
                        # ours' chain tip below the block: the diff is lag (still a FAIL).
                        ours_h = (rep["follow"]["chains"].get(str(v.get("chain"))) or {}).get("ours")
                        if isinstance(ours_h, int) and isinstance(v.get("height"), int) and ours_h < v["height"]:
                            ex["lag"] = "ours' chain %s tip %d is below height %d" % (v["chain"], ours_h, v["height"])
                        rep["v2"]["probe_examples"].append(ex)
    else:
        rep["v2"]["families"]["probe"] = {"implemented": True, "dry_run": True}
    if not dry:
        groles = golden_roles(cfg["compare_config"]) if cfg.get("compare_config") else {}
        gf, golden_items = golden_family(golden_lines, groles, golden_err, golden_failed)
        rep["v2"]["families"]["golden"] = gf
        # Golden entries are items of their own, like probe blocks: a compared one tops up the
        # total; a golden diff is unexplained and FAILs v2.
        rep["v2"]["total"]["compared"] += gf["compared"]
        rep["v2"]["golden_examples"] = []
        for v, c2 in golden_items:
            if c2 in ("unexplained", "ours-error") and len(rep["v2"]["golden_examples"]) < EXAMPLES_KEPT:
                for o in v.get("outcomes") or []:
                    rec = o.get("record") or {}
                    rep["v2"]["golden_examples"].append({
                        "id": v.get("id"), "pair": o.get("pair"), "class": o.get("class"),
                        "golden_sha256": rec.get("golden_sha256"), "new_sha256": rec.get("new_sha256"),
                        "diff": json.dumps({"note": rec.get("note"), "shape": rec.get("shape")})[:600]})
    else:
        rep["v2"]["families"]["golden"] = {"implemented": True, "dry_run": True}
    rep["v2"]["families"]["node"]["rows"] = {
        "per_route": node_rows,
        "total": {k: sum(r[k] for r in node_rows.values()) for k in ROW_COUNTS}}
    rep["v2"]["status"], rep["v2"]["reasons"] = v2_verdict(rep, cfg)
    apply_gate(rep, cfg)
    if not dry:
        state = {"signatures": list(seen)[-SIGNATURES_KEPT:],
                 "unconfirmed_signatures": list(seen_unconfirmed)[-SIGNATURES_KEPT:],
                 "last": {"hour": label, "unit": unit,
                          "dirty_rows": m["dirty_rows"] if m else None,
                          "http_5xx": dict(m["http_5xx"]) if m else {}}}
        write_private(state_path + ".tmp", json.dumps(state))
        os.replace(state_path + ".tmp", state_path)
    return rep


def apply_gate(rep, cfg):
    """Make the verdict named by `gate` the report's `status`/`reasons` (what the exit code and
    the wrapper read). v1's own verdict is kept in `v1` whichever gates; under gate v2 it is the
    shadow (and needs no stock pair: v1's floor counts node and replica items too)."""
    rep["gate"] = cfg.get("gate", DEFAULTS["gate"])
    rep["v1"] = {"status": rep["status"], "reasons": list(rep["reasons"])}
    if rep["gate"] == "v2":
        rep["status"], rep["reasons"] = rep["v2"]["status"], list(rep["v2"]["reasons"])
    rep["pass"] = rep["status"] == "PASS"


def summary_text(rep):
    out = ["hour %s  %s  lines %d  sampled %d  not-run %d  skipped_local %d" % (
        rep["hour"], rep["status"], rep["lines"], rep["sampled"],
        rep["replay"].get("not_run", 0), rep.get("skipped_local", 0))]
    if rep.get("gate") == "v2":
        out[0] += "  gate v2 (v1 shadow %s)" % v1_status(rep)
    if reread_text(rep):
        out[0] += "  hash re-read: " + reread_text(rep)
    c = rep["replay"]["classes"]
    out.append("classes " + " ".join("%s=%d" % (k, c[k]) for k in PRINT_ORDER if c.get(k))
               + "  (triage: " + " ".join("%s=%d" % (LETTER[k], c[k]) for k in LETTER if c.get(k)) + ")")
    for r, pc in sorted(rep["replay"]["per_route"].items()):
        bad = pc.get("unexplained", 0) + pc.get("ours-error", 0) + pc.get("config-error", 0)
        label = "FAIL" if bad else ("INC" if pc.get(UNCONFIRMED) else "ok")
        out.append("  %-4s %-40s %s" % (label, r,
                                        " ".join("%s=%d" % (k, v) for k, v in sorted(pc.items()))))
    if rep.get("coverage"):
        out.append("coverage: %s  not-run %d  deadline hit %s" % (
            coverage_text(rep["coverage"]), rep["coverage"]["not_run"],
            "yes" if rep["coverage"]["deadline_hit"] else "no"))
    lags = [r.get("lag") for r in rep["follow"]["chains"].values() if r.get("lag") is not None]
    out.append("follow: chains %d  max lag %s  served lag max %s  hash mismatches %d  halted %s  restarts %s" % (
        len(rep["follow"]["chains"]), max(lags, default=None), rep["served_lag_max"],
        sum(1 for r in rep["follow"]["chains"].values() if r.get("hash_ok") is False),
        (rep.get("metrics") or {}).get("halted"), rep.get("restarts") or "none"))
    if rep.get("metrics"):
        mm = rep["metrics"]
        out.append("metrics: drain dirty rows %s (delta %s)  5xx delta %s  request log %s" % (
            mm["dirty_rows"], mm["dirty_rows_delta"], mm["http_5xx_delta"] or "{}", mm["request_log"]))
    for e in rep["replay"]["examples"][:5] + rep["replay"].get("unconfirmed_examples", [])[:3]:
        out.append("  %s%s %s [%s] %s :: %s" % (
            "NEW" if e["new"] else "seen",
            " " + UNCONFIRMED if e.get("class") == UNCONFIRMED else "",
            e["route"], e["pair"], e["request"][:160], e["diff"][:200]))
    for r in rep["reasons"]:
        out.append("  reason: " + r)
    if rep.get("v2", {}).get("status"):
        v2 = rep["v2"]
        gating = rep.get("gate") == "v2"
        out.append("v2 %s: classes " % ("(gating)" if gating else "shadow (not gating)") + " ".join(
            "%s=%d" % (k, v2["classes"][k]) for k in V2_ORDER + ["not-run"] if v2["classes"].get(k)))
        if gating:
            for r in (rep.get("v1") or {}).get("reasons") or []:
                out.append("  v1 shadow reason: " + r)
        else:
            for r in v2["reasons"]:
                out.append("  v2 reason: " + r)
        rows = ((v2.get("families") or {}).get("node") or {}).get("rows") or {}
        tot = rows.get("total") or {}
        if tot.get("listed") or tot.get("window_blocks") or tot.get("ours_not_2xx"):
            out.append("v2 node rows: checked %d of %d listed (sampled %d, mismatched %d, unchecked %d, "
                       "unavailable %d, budget %d, selection unchecked %d, ours not 2xx %d)" % tuple(
                           tot.get(k, 0) for k in ("checked", "listed", "sampled", "mismatched", "unchecked",
                                                   "unavailable", "budget", "selection_unchecked",
                                                   "ours_not_2xx")))
            other = sum(tot.get("window_" + w, 0) for w in WINDOW_OUTCOMES if w not in ("checked", "tip"))
            other += tot.get("window_other", 0)
            out.append("v2 recent window: ran %d (blocks %d, missing %d), skipped near the tip %d, skipped "
                       "otherwise %d (%s)" % (
                           tot.get("window_checked", 0), tot.get("window_blocks", 0), tot.get("window_missing", 0),
                           tot.get("window_tip", 0), other,
                           " ".join("%s %d" % (w, tot.get("window_" + w, 0))
                                    for w in WINDOW_OUTCOMES if w not in ("checked", "tip"))))
        pf = (v2.get("families") or {}).get("probe") or {}
        if pf.get("implemented") and not pf.get("dry_run"):
            out.append("v2 probes: %d of %d block(s) compared, %d incomplete, %d queries to ours, classes %s, "
                       "skipped %s%s" % (
                pf["compared"], pf["attempted"], pf.get("incomplete", 0), pf["queries"],
                " ".join("%s=%d" % (k, pf["classes"][k]) for k in V2_ORDER + ["not-run"] if pf["classes"].get(k))
                or "-",
                " ".join("%s=%d" % kv for kv in sorted(pf["skipped"].items())) or "-",
                "  error: " + pf["error"] if pf.get("error") else ""))
            for e in v2.get("probe_examples", [])[:5]:
                out.append("  probe %s %s [%s] %s :: %s%s" % (e["class"], e["id"], e["pair"], e["block"], e["diff"][:200],
                                                         "  (" + e["lag"] + ")" if e.get("lag") else ""))
        gf = (v2.get("families") or {}).get("golden") or {}
        if gf.get("implemented") and not gf.get("dry_run"):
            sl = gf.get("slice") or {}
            out.append("v2 golden: %d of %d entries compared (slice %s of %s, corpus %s), classes %s%s" % (
                gf.get("compared", 0), gf.get("attempted", 0), sl.get("index", "-"), sl.get("slices", "-"),
                sl.get("corpus", "-"),
                " ".join("%s=%d" % (k, gf["classes"][k]) for k in V2_ORDER if gf.get("classes", {}).get(k)) or "-",
                "  error: " + gf["error"] if gf.get("error") else ""))
            for e in v2.get("golden_examples", [])[:5]:
                out.append("  golden %s %s [%s] %s" % (e["class"], e["id"], e["pair"], e["diff"][:200]))
        out.append(v2_line(rep))
    if rep.get("v1_v2"):
        out.append(v1_v2_text(rep["v1_v2"]))
    return "\n".join(out)


V1_V2_HOURS = 24


def v2_report(rep):
    """The `hourly-v2-<hour>.json` document: the v2 block with the hour, beside the v1 verdict
    it shadows."""
    return dict(rep.get("v2") or {}, hour=rep["hour"], sampled=rep.get("sampled", 0),
                v1_status=v1_status(rep), gate=rep.get("gate", "v1"))


def v1_status(rep):
    """v1's verdict of a report: `v1.status`, or `status` in a report from before the gate
    switch (v1 always gated then)."""
    v1 = rep.get("v1")
    return v1.get("status") if isinstance(v1, dict) else rep.get("status")


def v1_v2_compare(out_dir, rep, hours=V1_V2_HOURS):
    """v1 against v2 per hour: this hour and the last `hours` - 1 whose `hourly-<hour>.json`
    and `hourly-v2-<hour>.json` are in `out_dir`. {"hours": [{hour, v1, v2, agree}],
    "agree", "differ", "v1_only"}. An hour without its v2 file reads v2 `NONE`."""
    rows = {rep["hour"]: (v1_status(rep), (rep.get("v2") or {}).get("status") or "NONE")}
    try:
        names = os.listdir(out_dir)
    except OSError:
        names = []
    for n in sorted(names, reverse=True):
        m = re.fullmatch(r"hourly-(\d{4}-\d\d-\d\dT\d\d)\.json", n)
        if not m or m.group(1) in rows or len(rows) >= hours:
            continue
        hour = m.group(1)
        try:
            with open(os.path.join(out_dir, n)) as f:
                v1 = v1_status(json.load(f))
        except (OSError, ValueError, AttributeError):
            continue
        try:
            with open(os.path.join(out_dir, "hourly-v2-%s.json" % hour)) as f:
                v2 = json.load(f).get("status") or "NONE"
        except (OSError, ValueError, AttributeError):
            v2 = "NONE"
        rows[hour] = (v1, v2)
    out = [{"hour": h, "v1": a, "v2": b, "agree": a == b} for h, (a, b) in sorted(rows.items(), reverse=True)]
    return {"hours": out, "agree": sum(r["agree"] for r in out),
            "differ": sum(not r["agree"] and r["v2"] != "NONE" for r in out),
            "v1_only": sum(r["v2"] == "NONE" for r in out)}


def v1_v2_text(cmp):
    """`v1/v2 last <n> hours: agree <a>, differ <d>, no v2 <x>` and one line per differing hour."""
    out = ["v1/v2 last %d hour(s): agree %d, differ %d, no v2 %d" % (
        len(cmp["hours"]), cmp["agree"], cmp["differ"], cmp["v1_only"])]
    for r in cmp["hours"]:
        if not r["agree"]:
            out.append("  %s  v1 %s  v2 %s" % (r["hour"], r["v1"], r["v2"]))
    return "\n".join(out)


def config_errors(cfg):
    """Value errors of the hourly config that would otherwise surface mid-run."""
    errs = []
    if cfg.get("gate") not in GATES:
        errs.append("gate must be one of %s, not %r" % (", ".join('"%s"' % g for g in GATES), cfg.get("gate")))
    g = cfg.get("golden_slice")
    if isinstance(g, bool) or not isinstance(g, int) or g < V2_GOLDEN_MIN:
        errs.append("golden_slice must be an integer of at least %d (the golden floor), not %r"
                    % (V2_GOLDEN_MIN, g))
    return errs


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--config", required=True)
    ap.add_argument("--hour", help="YYYY-MM-DDTHH (UTC); default: the last full hour")
    ap.add_argument("--dry-run", action="store_true", help="sample and follow checks only, no replay")
    a = ap.parse_args(argv)
    with open(a.config, "rb") as f:
        user = tomllib.load(f)
    unknown = set(user) - set(DEFAULTS)
    if unknown:
        print("unknown config keys: %s" % ", ".join(sorted(unknown)), file=sys.stderr)
        return 2
    cfg = dict(DEFAULTS, **user)
    errs = config_errors(cfg)
    if errs:
        print("config: %s" % "; ".join(errs), file=sys.stderr)
        return 2
    if not cfg["log"] or (not a.dry_run and not cfg["compare_config"]):
        print("config needs log and compare_config", file=sys.stderr)
        return 2
    deadline = time.monotonic() + cfg["deadline_minutes"] * 60
    start, end, label = hour_window(a.hour)
    os.makedirs(cfg["out_dir"], exist_ok=True)
    lock_path = os.path.join(cfg["out_dir"], "hourly.lock")
    lock = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o640)
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            print("busy: another hourly check holds %s" % lock_path, file=sys.stderr)
            return 2
        rep = run(cfg, label, start, end, a.dry_run, deadline)
        rep["v1_v2"] = v1_v2_compare(cfg["out_dir"], rep)
        write_private(os.path.join(cfg["out_dir"], "hourly-v2-%s.json" % label),
                      json.dumps(v2_report(rep), indent=1, sort_keys=True))
        write_private(os.path.join(cfg["out_dir"], "hourly-%s.json" % label),
                      json.dumps(rep, indent=1, sort_keys=True))
    finally:
        os.close(lock)
    print(summary_text(rep))
    return EXIT[rep["status"]]


if __name__ == "__main__":
    sys.exit(main())
