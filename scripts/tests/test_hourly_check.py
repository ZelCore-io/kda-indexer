"""Tests for scripts/hourly_check.py (stdlib unittest, no network).

Run: python3 -m unittest discover -s scripts/tests
"""

import contextlib
import fcntl
import io
import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest import mock
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

import hourly_check as H  # noqa: E402

T0 = 1_795_780_800_000  # 2026-11-27T12:00:00Z


def rest(uri, route, t=T0 + 1000, status=200, method="GET", **kw):
    return dict(t=t, listener="compat", method=method, uri=uri, route=route, status=status, ms=3.0, **kw)


def gql(query, variables=None, op=None, t=T0 + 1000, **kw):
    g = {"query": query}
    if variables is not None:
        g["variables"] = variables
    if op:
        g["operationName"] = op
    return dict(t=t, listener="graphql", method="POST", uri="/graphql", route="/graphql",
                status=200, ms=5.0, gql=g, **kw)


def verdict_line(i, *classes, skip=None):
    return {"id": str(i), "skip": skip, "outcomes": [{"class": c, "allowlist": []} for c in classes]}


class WindowAndFiles(unittest.TestCase):
    def test_hour_window(self):
        s, e, label = H.hour_window("2026-11-27T12")
        self.assertEqual((s, e, label), (T0, T0 + 3_600_000, "2026-11-27T12"))

    def test_rotations_oldest_first_and_window_filter(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "r.jsonl")
            for name, t in ((p + ".3", T0 + 7), (p + ".2", T0 - 10), (p + ".1", T0 + 5),
                            (p, T0 + 3_600_000)):
                with open(name, "w") as f:
                    f.write(json.dumps(rest("/stats", "/stats", t=t)) + "\nnot json\n")
            # `.3` was last written before the hour began, so it is not opened (its in-window
            # line is a plant to prove that).
            old = T0 / 1000 - 60
            os.utime(p + ".3", (old, old))
            self.assertEqual(H.log_files(p), [p + ".3", p + ".2", p + ".1", p])
            c = H.collections.Counter()
            got = list(H.read_window(H.log_files(p), T0, T0 + 3_600_000, c))
            self.assertEqual([e["t"] for e in got], [T0 + 5])
            self.assertEqual(c["bad-line"], 3)

    def test_local_lines_are_skipped_and_counted(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "r.jsonl")
            lines = [rest("/stats", "/stats", t=T0 + 1),
                     rest("/stats", "/stats", t=T0 + 2, local=True),
                     rest("/txs/recent", "/txs/recent", t=T0 + 3, local=False),
                     rest("/stats", "/stats", t=T0 + 3_600_001, local=True)]  # outside the hour
            with open(p, "w") as f:
                f.write("".join(json.dumps(e) + "\n" for e in lines))
            os.utime(p, (T0 / 1000 + 60, T0 / 1000 + 60))
            c = H.collections.Counter()
            got = list(H.read_window(H.log_files(p), T0, T0 + 3_600_000, c))
            self.assertEqual([e["t"] for e in got], [T0 + 1, T0 + 3])
            self.assertEqual(c["skipped-local"], 1)


class Shapes(unittest.TestCase):
    def test_rest_shape_is_route_and_param_names(self):
        a = H.route_of(rest("/txs/account/k:a?limit=5&offset=0", "/txs/account/{account}"))
        b = H.route_of(rest("/txs/account/k:b?offset=10&limit=50", "/txs/account/{account}"))
        self.assertEqual(a[1], b[1])
        self.assertEqual(a[2], {"path": "/txs/account/k:a?limit=5&offset=0"})
        self.assertEqual(H.route_of(rest("/txs/recent", "/txs/recent", method="POST"))[2], "method")

    def test_graphql_shape_and_skips(self):
        q = "query Q($h: Int!) { block(height: $h) { hash } }"
        a = H.route_of(gql(q, {"h": 1}, "Q"))
        b = H.route_of(gql("query  Q($h: Int!) {\n block(height: $h) { hash } }", {"h": 2}, "Q"))
        self.assertEqual(a[0], "graphql:block")
        self.assertEqual(a[1], b[1], "whitespace does not make a new shape")
        self.assertEqual(a[2], {"query": q, "variables": {"h": 1}, "operationName": "Q"})
        cut = gql(q)
        cut.pop("gql")
        cut["gql_cut"] = True
        self.assertEqual(H.route_of(cut)[2], "body-cut")
        batch = gql(q)
        batch["gql"] = [{"query": q}]
        self.assertEqual(H.route_of(batch)[2], "batch")
        get = dict(t=T0, listener="graphql", method="GET", route="/graphql", status=200, ms=1,
                   uri="/graphql?query=%7B%20lastBlockHeight%20%7D")
        self.assertEqual(H.route_of(get)[2], {"query": "{ lastBlockHeight }", "variables": {}})

    def test_aliased_literal_documents_are_one_shape_of_their_field(self):
        # A client that inlines its arguments and aliases each root field (`a0:`, `a1:`, ...):
        # the route is the field, not the alias, and documents that differ only in the inline
        # values are one shape, so they do not each take a first-pass slot of the budget.
        def doc(*keys):
            return "{ %s }" % " ".join(
                'a%d: fungibleAccountsByPublicKey(publicKey:"%s", fungibleName:"coin"){ accountName }'
                % (i, k) for i, k in enumerate(keys))
        a = H.route_of(gql(doc("00aa", "00ab")))
        b = H.route_of(gql(doc("00ff", "cc01")))
        self.assertEqual(a[0], "graphql:fungibleAccountsByPublicKey")
        self.assertEqual(a[1], b[1])
        self.assertNotEqual(a[2], b[2], "each request is still replayed as sent")
        self.assertNotEqual(a[1], H.route_of(gql(doc("00aa", "00ab", "00ac")))[1],
                            "one more alias is another document")
        self.assertEqual(H.route_of(gql("{ lastBlockHeight }"))[0], "graphql:lastBlockHeight")
        # Numbers, negative numbers and block strings are values too; names keep their digits.
        self.assertEqual(H.doc_skeleton('{ a1: b(h: -12, f: 1.5e3, s: """x"y""") { c2 } }'),
                         "{ a1: b(h: $, f: $, s: $) { c2 } }")
        self.assertEqual(H.doc_skeleton('{ b(s: "a\\"b") } # "c"'), "{ b(s: $) }  ")
        # The route is read past what only looks like a selection: braces in a string default,
        # a comment, an object default, a directive argument and leading fragment definitions.
        for q in [
            'query Q($s: String = "{ x: y") { block(height: 5) { hash } }',
            '# { foo: bar\n{ block(height: 5) { hash } }',
            'query Q($f: F = {a: b}) { b0: block(height: 5) { hash } }',
            'fragment F on Block { hash } query { block(height: 5) { ...F } }',
            'fragment F on Block { hash } fragment G on Block { height } { block { ...F ...G } }',
            'query Q @dir(o: {x: y}) { block(height: 5) { hash } }',
            '"""{ x: y }""" query { block(height: 5) { hash } }',
        ]:
            self.assertEqual(H.root_field(q), "block", q)
        self.assertEqual(H.root_field("query fragment { block { hash } }"), "block",
                         "an operation named fragment is not a fragment definition")
        self.assertEqual(H.root_field("{ ...F } fragment F on Query { block { hash } }"), "?")
        self.assertEqual(H.root_field("fragment F on Block { hash }"), "?")
        es = [gql(doc("%04x" % i, "cc01")) for i in range(500)]
        es += [gql("query Q($h: Int!) { block(height: $h) { hash } }", {"h": i}, "Q") for i in range(5)]
        items, routes, _ = H.sample(es, budget=60, per_route=50, seed="h")
        per = H.collections.Counter(i["route"] for i in items)
        self.assertEqual(per["graphql:fungibleAccountsByPublicKey"], 50)
        self.assertEqual(per["graphql:block"], 5)
        self.assertEqual(routes["graphql:fungibleAccountsByPublicKey"], 500)

    def test_only_query_documents_are_replayed(self):
        q = "query Q($h: Int!) { block(height: $h) { hash } }"
        for doc in ("mutation M { transfer { ok } }",
                    "# kdx:oracle\nmutation M { x }",
                    "subscription S { newBlocks { hash } }",
                    "query A { lastBlockHeight } mutation B { x }",
                    "query A { lastBlockHeight }\nsubscription B { events { name } }",
                    "fragment F on Block { hash } mutation M { x }"):
            for op in (None, "A", "B"):
                self.assertEqual(H.route_of(gql(doc, op=op))[2], "not-query", doc)
        get = dict(t=T0, listener="graphql", method="GET", route="/graphql", status=200, ms=1,
                   uri="/graphql?query=mutation%20M%20%7B%20x%20%7D")
        self.assertEqual(H.route_of(get)[2], "not-query")
        # Strings, comments and argument objects do not fake a definition.
        for doc in ('query A { a(s: "mutation { x }") }', "# mutation M { x }\n{ a }",
                    "query Q($x: In = {a: 1}) { b }", '"""mutation""" query A { a }'):
            self.assertEqual(H.operation_types(doc), ["query"], doc)

    def test_operation_name_is_kept(self):
        multi = "query A { lastBlockHeight } query B($h: Int!) { block(height: $h) { hash } }"
        it = H.route_of(gql(multi, {"h": 1}, "B"))[2]
        self.assertEqual(it, {"query": multi, "variables": {"h": 1}, "operationName": "B"})
        get = dict(t=T0, listener="graphql", method="GET", route="/graphql", status=200, ms=1,
                   uri="/graphql?query=query%20A%20%7B%20a%20%7D&operationName=A")
        self.assertEqual(H.route_of(get)[2]["operationName"], "A")
        items, _, _ = H.sample([gql(multi, {"h": 1}, "B")], budget=10, per_route=10, seed="h")
        self.assertEqual(items[0]["operationName"], "B")


class Sampling(unittest.TestCase):
    def test_every_shape_then_per_route_cap_and_budget(self):
        es = [rest("/txs/account/k:%d?limit=5" % i, "/txs/account/{account}") for i in range(50)]
        es += [rest("/txs/account/k:x?minheight=%d" % i, "/txs/account/{account}") for i in range(3)]
        es += [rest("/stats", "/stats")] * 10
        es += [gql("{ lastBlockHeight }")]
        items, routes, _ = H.sample(es, budget=100, per_route=10, seed="h")
        by = H.collections.Counter(it["route"] for it in items)
        self.assertEqual(by["compat:/txs/account/{account}"], 10)
        self.assertEqual(by["compat:/stats"], 1, "identical requests once")
        self.assertEqual(by["graphql:lastBlockHeight"], 1)
        self.assertTrue(any("minheight" in it.get("path", "") for it in items), "rare shape kept")
        self.assertEqual(routes["compat:/txs/account/{account}"], 53)
        small, _, _ = H.sample(es, budget=3, per_route=10, seed="h")
        self.assertEqual(len(small), 3)
        self.assertEqual(len({it["id"] for it in items}), len(items))
        again, _, _ = H.sample(es, budget=100, per_route=10, seed="h")
        self.assertEqual(items, again, "same hour, same sample")


class Classes(unittest.TestCase):
    def test_mapping_worst_wins_and_unknown_fails_closed(self):
        self.assertEqual(H.item_class(verdict_line(1, "match", "allowlisted")), "allowlisted")
        self.assertEqual(H.item_class(verdict_line(1, "match", "skew")), "timing")
        self.assertEqual(H.item_class(verdict_line(1, "match", "diff")), "unexplained")
        self.assertEqual(H.item_class(verdict_line(1, "legacy-cmd")), "unexplained",
                         "no record: not proof of equality")
        self.assertEqual(H.item_class(verdict_line(1, "something-new")), "unexplained")
        self.assertEqual(H.item_class(verdict_line(1, "b-error")), "stock-unavailable")
        # Stock's server fault where ours answered well: stock-unavailable, never equal; a
        # difference on another pair of the item still wins.
        self.assertEqual(H.item_class(verdict_line(1, "oracle-fault")), "stock-unavailable")
        self.assertEqual(H.item_class(verdict_line(1, "oracle-fault", "no-oracle")),
                         "stock-unavailable")
        self.assertEqual(H.item_class(verdict_line(1, "oracle-fault", "diff")), "unexplained")
        self.assertEqual(H.item_class(verdict_line(1, "oracle-fault", "a-error")), "ours-error")
        self.assertEqual(H.item_class(verdict_line(1, "a-error", "diff")), "ours-error")
        self.assertEqual(H.item_class(verdict_line(1, skip="tip-only")), "not-compared")
        self.assertEqual(H.item_class(verdict_line(1, "known-gap", "match")), "known-gap")
        # The GraphQL replica pair: a fault on both hosts fails the hour (unexplained, never
        # not-compared, timing or equal), even beside an equal pair; a settled re-check or a
        # wide tip gap is timing; any other replica class fails closed.
        self.assertEqual(H.item_class(verdict_line(1, "replica-both-fault")), "unexplained")
        self.assertEqual(H.item_class(verdict_line(1, "match", "replica-both-fault")), "unexplained")
        for group in (H.NOT_COMPARED, H.TIMING, H.EQUAL, H.ALLOWED, H.STOCK, H.GAP):
            self.assertNotIn("replica-both-fault", group)
        self.assertEqual(H.item_class(verdict_line(1, "replica-settled")), "timing")
        self.assertEqual(H.item_class(verdict_line(1, "replica-tip-skew")), "timing")
        for c in ("replica-diff", "replica-tip-unsettled", "peer-not-our-build"):
            self.assertEqual(H.item_class(verdict_line(1, c)), "unexplained", c)

    def test_replica_referee_and_peer_classes(self):
        # The node referee's classes are unexplained, even beside an equal pair.
        for c in ("host-divergence:a", "host-divergence:peer", "node-undecided"):
            self.assertEqual(H.item_class(verdict_line(1, c)), "unexplained", c)
            self.assertEqual(H.item_class(verdict_line(1, "match", c)), "unexplained", c)
            for group in (H.NOT_COMPARED, H.TIMING, H.EQUAL, H.ALLOWED, H.STOCK, H.GAP, H.CONFIG):
                self.assertNotIn(c, group)
        # A peer down or lagging is a coverage loss, not a wrong answer; ours' other pairs
        # still count.
        for c in ("peer-error", "peer-lagging"):
            self.assertEqual(H.item_class(verdict_line(1, c)), "not-compared", c)
            self.assertEqual(H.item_class(verdict_line(1, "match", c)), "equal", c)
            self.assertEqual(H.item_class(verdict_line(1, "diff", c)), "unexplained", c)
        # A peer that is not told apart from ours is a config error, worse than anything.
        for c in ("replica-identity-unread", "replica-same-instance"):
            self.assertEqual(H.item_class(verdict_line(1, c)), "config-error", c)
            self.assertEqual(H.item_class(verdict_line(1, "a-error", c)), "config-error", c)
        self.assertEqual(H.ORDER[0], "config-error")
        self.assertNotIn("config-error", H.COMPARED)
        # The unread tip split by side: both are a coverage loss (ours' never timing, which
        # would count it as compared); ours failing beside either still fails.
        self.assertEqual(H.item_class(verdict_line(1, "replica-identity-unread-ours")), "not-compared")
        self.assertNotIn("replica-identity-unread-ours", H.TIMING)
        self.assertEqual(H.item_class(verdict_line(1, "replica-identity-unread-peer")), "not-compared")
        self.assertEqual(H.item_class(verdict_line(1, "match", "replica-identity-unread-peer")), "equal")
        for c in ("replica-identity-unread-ours", "replica-identity-unread-peer"):
            self.assertNotIn(c, H.CONFIG)
            self.assertEqual(H.item_class(verdict_line(1, "a-error", c)), "ours-error", c)
        # Ours' search gate refusing the replay is throttled; a plain 5xx of ours is not.
        self.assertEqual(H.item_class(verdict_line(1, "a-search-busy")), "throttled")
        self.assertEqual(H.item_class(verdict_line(1, "a-search-busy", "a-error")), "ours-error")

    def test_graphql_node_check_classes(self):
        # T6a: the node refuting ours is unexplained, even beside an equal pair; a node that
        # cannot be read or cannot prove the answer is not compared, never equal; a near-tip
        # difference a second check cleared is timing.
        self.assertEqual(H.item_class(verdict_line(1, "node-diff")), "unexplained")
        self.assertEqual(H.item_class(verdict_line(1, "match", "node-diff")), "unexplained")
        for c in ("node-unreachable", "node-unprovable"):
            self.assertEqual(H.item_class(verdict_line(1, c)), "not-compared", c)
            self.assertEqual(H.item_class(verdict_line(1, "diff", c)), "unexplained", c)
            for group in (H.EQUAL, H.ALLOWED, H.GAP, H.TIMING, H.STOCK):
                self.assertNotIn(c, group)
        for group in (H.NOT_COMPARED, H.TIMING, H.EQUAL, H.ALLOWED, H.STOCK, H.GAP, H.CONFIG,
                      H.OURS, H.LEGACY):
            self.assertNotIn("node-diff", group)
        self.assertEqual(H.item_class(verdict_line(1, "skew")), "timing")

    def test_node_diff_is_unexplained_ahead_of_every_group(self):
        # L3: `node-diff` maps to unexplained by its own branch, not by falling through. Even
        # if a later group came to hold it, the node refuting ours stays unexplained.
        for name in ("EQUAL", "ALLOWED", "GAP", "TIMING", "STOCK", "NOT_COMPARED", "OURS",
                     "LEGACY"):
            with mock.patch.object(H, name, set(getattr(H, name)) | {"node-diff"}):
                self.assertEqual(H.item_class(verdict_line(1, "node-diff")), "unexplained", name)

    def test_legacy_cmd_without_differences_is_legacy_equal(self):
        # 2026-11-28T09: two old /txs/txs?requestkey= replays came back legacy-cmd on the node
        # pair with diff [] (every field equal) and failed the hour as unexplained.
        def legacy(diff, *others):
            line = verdict_line(1, *others)
            line["outcomes"].append({"class": "legacy-cmd", "allowlist": [],
                                     "record": {"a_target": "compat", "b_target": "node", "diff": diff}})
            return line
        self.assertEqual(H.item_class(legacy([], "match", "match")), "legacy-equal")
        self.assertEqual(H.item_class(legacy([])), "legacy-equal")
        # Any difference stays unexplained; so does a worse class of another pair.
        self.assertEqual(H.item_class(legacy([{"path": "/0/code", "kind": "Changed"}], "match")),
                         "unexplained")
        self.assertEqual(H.item_class(legacy([], "diff")), "unexplained")
        self.assertEqual(H.item_class(legacy([], "a-error")), "ours-error")
        self.assertEqual(H.item_class(legacy(None, "match")), "unexplained")
        self.assertIn("legacy-equal", H.COMPARED)

    def test_signature_ignores_numbers_in_paths(self):
        a = {"outcomes": [{"class": "diff", "record": {"diff": [{"path": "/rows/3/amount", "kind": "Changed"}]}}]}
        b = {"outcomes": [{"class": "diff", "record": {"diff": [{"path": "/rows/7/amount", "kind": "Changed"}]}}]}
        self.assertEqual(H.signature("r", a), H.signature("r", b))


def tagged(i, *pairs):
    """A verdict line whose outcomes carry their pair: `("compat/peer", "diff")`, ..."""
    return {"id": str(i), "skip": None,
            "outcomes": [{"pair": p, "class": c, "allowlist": []} for p, c in pairs]}


class Recheck(unittest.TestCase):
    """Review M1: a re-check clears a difference (to timing) only when the pair that differed
    now compares equal; a re-check where that pair fails, lags or is not compared never
    turns a difference into equal or timing."""

    NOT_CLEARING = ("peer-error", "peer-lagging", "b-error", "oracle-fault", "no-oracle",
                    "a-paused", "gen-error", "bad-request", "skew", "known-gap")

    def test_a_peer_that_fails_or_lags_on_the_recheck_never_clears(self):
        for first in ("host-divergence:peer", "host-divergence:a", "node-undecided", "diff",
                      "replica-diff"):
            a = tagged(0, ("compat/node", "match"), ("compat/peer", first))
            self.assertEqual(H.item_class(a), "unexplained")
            for again in self.NOT_CLEARING:
                b = tagged(0, ("compat/node", "match"), ("compat/peer", again))
                self.assertFalse(H.recheck_clears(a, b), "%s then %s" % (first, again))

    def test_named_cases(self):
        for first in ("host-divergence:peer", "node-undecided"):
            a = tagged(0, ("gql/oracle", "match"), ("gql/peer", first))
            for again in ("peer-error", "peer-lagging"):
                b = tagged(0, ("gql/oracle", "match"), ("gql/peer", again))
                self.assertEqual(H.item_class(b), "equal", "the item alone reads equal")
                self.assertFalse(H.recheck_clears(a, b), "%s then %s" % (first, again))

    def test_a_legitimate_clear(self):
        a = tagged(0, ("compat/node", "match"), ("compat/peer", "host-divergence:peer"))
        for again in ("match", "allowlisted"):
            b = tagged(0, ("compat/node", "match"), ("compat/peer", again))
            self.assertTrue(H.recheck_clears(a, b), again)
        # Another pair failing on the re-check does not block the clear of the pair that
        # differed (it was not the difference).
        a = tagged(0, ("compat/cwd", "b-error"), ("compat/peer", "diff"))
        b = tagged(0, ("compat/cwd", "b-error"), ("compat/peer", "match"))
        self.assertEqual(H.item_class(b), "equal")
        self.assertTrue(H.recheck_clears(a, b))
        # Every pair that differed must clear.
        a = tagged(0, ("compat/cwd", "diff"), ("compat/peer", "diff"))
        b = tagged(0, ("compat/cwd", "match"), ("compat/peer", "peer-error"))
        self.assertFalse(H.recheck_clears(a, b))
        b = tagged(0, ("compat/cwd", "match"), ("compat/peer", "match"))
        self.assertTrue(H.recheck_clears(a, b))
        # A pair missing from the re-check is not proof.
        b = tagged(0, ("compat/cwd", "match"))
        self.assertFalse(H.recheck_clears(a, b))
        # Still a difference, ours-error or skipped: no clear.
        for b in (tagged(0, ("compat/cwd", "match"), ("compat/peer", "diff")),
                  tagged(0, ("compat/cwd", "match"), ("compat/peer", "a-error")),
                  dict(tagged(0, ("compat/cwd", "match"), ("compat/peer", "match")), skip="x")):
            self.assertFalse(H.recheck_clears(a, b), b)

    def test_oracle_pair_clears_as_before(self):
        # The stock and node pairs (tagged or not, as an older kda-compare printed them).
        for line in (tagged, lambda i, *ps: verdict_line(i, *(c for _, c in ps))):
            a = line(0, ("gql/oracle", "diff"))
            self.assertTrue(H.recheck_clears(a, line(0, ("gql/oracle", "match"))))
            self.assertTrue(H.recheck_clears(a, line(0, ("gql/oracle", "allowlisted"))))
            self.assertFalse(H.recheck_clears(a, line(0, ("gql/oracle", "oracle-fault"))))
            self.assertFalse(H.recheck_clears(a, line(0, ("gql/oracle", "diff"))))
            a = line(0, ("compat/cwd", "diff"), ("compat/node", "match"))
            b = line(0, ("compat/cwd", "match"), ("compat/node", "match"))
            self.assertTrue(H.recheck_clears(a, b))
            # The pre-existing hole the review named: stock failing beside a node match.
            b = line(0, ("compat/cwd", "b-error"), ("compat/node", "match"))
            self.assertFalse(H.recheck_clears(a, b))

    def test_untagged_lines_clear_only_when_every_outcome_clears(self):
        a = verdict_line(0, "match", "host-divergence:peer")
        self.assertFalse(H.recheck_clears(a, verdict_line(0, "match", "peer-error")))
        self.assertFalse(H.recheck_clears(a, verdict_line(0, "match", "peer-lagging")))
        self.assertTrue(H.recheck_clears(a, verdict_line(0, "match", "match")))

    def test_run_keeps_a_peer_error_recheck_unexplained(self):
        calls = []

        def fake_run(cmd, input, capture_output, text, timeout):  # noqa: A002
            if "probe-batch" in cmd:
                return subprocess.CompletedProcess(cmd, 0, "", "")
            calls.append(1)
            again = len(calls) > 1
            out = ""
            for x in input.splitlines():
                i = json.loads(x)["id"]
                path = json.loads(x).get("path", "")
                if "stats" in path:      # differs, the peer errors on the re-check
                    peer = "peer-error" if again else "host-divergence:peer"
                elif "recent" in path:   # differs, the peer lags on the re-check
                    peer = "peer-lagging" if again else "node-undecided"
                else:                    # differs, then the pair that differed is equal
                    peer = "match" if again else "host-divergence:a"
                out += json.dumps(tagged(i, ("compat/node", "match"), ("compat/peer", peer))) + "\n"
            return subprocess.CompletedProcess(cmd, 0, out, "")

        with tempfile.TemporaryDirectory() as d, \
                mock.patch.object(H.subprocess, "run", fake_run), \
                mock.patch.object(H.time, "sleep", lambda s: None):
            cfg = EndToEnd.setup(None, d)
            rep = H.run(cfg, "2026-11-27T12", T0, T0 + 3_600_000, False)
            self.assertEqual(len(calls), 2)
            self.assertEqual(rep["replay"]["per_route"]["compat:/stats"], {"unexplained": 1})
            self.assertEqual(rep["replay"]["per_route"]["compat:/txs/recent"], {"unexplained": 1})
            self.assertEqual(rep["replay"]["per_route"]["compat:/txs/tx"], {"timing": 1})
            self.assertEqual(rep["status"], "FAIL")


class Metrics(unittest.TestCase):
    def test_parse_and_facts(self):
        text = "\n".join([
            "# TYPE kdx_http_requests counter",
            'kdx_http_requests_total{api="compat",route="/stats",status="200"} 10',
            'kdx_http_requests_total{api="compat",route="/stats",status="503"} 2',
            'kdx_http_requests_total{api="native",route="/status",status="500"} 9',
            'kdx_chain_halted{chain="3"} 1',
            'kdx_chain_halted{chain="4"} 0',
            'kdx_chain_lag_blocks{chain="0"} 2',
            'kdx_balance_dirty_rows 1234',
            'kdx_request_log_lines_total{result="dropped"} 5',
        ])
        f = H.metrics_facts(H.parse_metrics(text))
        self.assertEqual(f["http_5xx"], {"compat /stats": 2})
        self.assertEqual(f["halted"], ["3"])
        self.assertEqual(f["lag"], {"0": 2})
        self.assertEqual(f["dirty_rows"], 1234)
        self.assertEqual(f["reqlog"], {"dropped": 5})


def base_report(**kw):
    rep = {"replay": {"classes": {"equal": 300}}, "follow": {"chains": {"0": {"ours": 10, "lag": 1, "hash_ok": True}},
                                                           "errors": []},
           "served_lag_max": 2, "served": {"compat /stats": {"n": 1000, "5xx": 1}}, "lines": 10,
           "sampled": 300}
    rep.update(kw)
    return rep


class Verdict(unittest.TestCase):
    cfg = dict(H.DEFAULTS)

    def test_pass(self):
        status, why = H.verdict(base_report(), self.cfg)
        self.assertEqual(status, "PASS", why)

    def test_each_failure(self):
        cases = [
            base_report(replay={"classes": {"unexplained": 1}}),
            base_report(replay={"classes": {"ours-error": 1}}),
            base_report(follow={"chains": {"0": {"ours": 1, "lag": 21}}, "errors": []}),
            base_report(follow={"chains": {"0": {"ours": 1, "lag": 0, "hash_ok": False}}, "errors": []}),
            base_report(follow={"chains": {"0": {"ours": 1, "halted": True}}, "errors": []}),
            base_report(follow={"chains": {}, "errors": ["status/cut: refused"]}),
            base_report(served_lag_max=25),
            base_report(restarts="NRestarts 0 -> 1"),
            base_report(served={"compat /stats": {"n": 100, "5xx": 2}}),
            base_report(lines=0),
        ]
        for rep in cases:
            status, why = H.verdict(rep, self.cfg)
            self.assertEqual(status, "FAIL", rep)
            self.assertTrue(why)

    def test_enough_compared_passes_with_some_stock_unavailable(self):
        rep = base_report(sampled=320, replay={"classes": {"stock-unavailable": 10, "timing": 100,
                                                           "allowlisted": 150, "equal": 60}})
        status, why = H.verdict(rep, self.cfg)
        self.assertEqual(status, "PASS", why)

    def test_too_few_compared_is_inconclusive(self):
        cases = [
            # stock down all hour
            base_report(replay={"classes": {"stock-unavailable": 300}}),
            # the deadline hit before any answer came back
            base_report(replay={"classes": {"not-run": 300}, "deadline_hit": True}),
            # under 60% of the sample compared
            base_report(sampled=500, replay={"classes": {"equal": 250, "not-compared": 250}}),
            # under the absolute floor of 200
            base_report(sampled=150, replay={"classes": {"equal": 150}}),
        ]
        for rep in cases:
            status, why = H.verdict(rep, self.cfg)
            self.assertEqual(status, "INCONCLUSIVE", rep)
            self.assertIn("below the floor", why[0])
        self.assertEqual(H.EXIT["INCONCLUSIVE"], 3)
        # A failure wins over too few compared.
        status, _ = H.verdict(base_report(replay={"classes": {"stock-unavailable": 299, "unexplained": 1}}),
                              self.cfg)
        self.assertEqual(status, "FAIL")
        # A config error fails the hour, even with every other item equal.
        status, why = H.verdict(base_report(replay={"classes": {"equal": 400, "config-error": 1}}),
                                self.cfg)
        self.assertEqual(status, "FAIL")
        self.assertTrue(any("config-error" in w for w in why), why)
        # A dry run compares nothing by design.
        status, _ = H.verdict(base_report(replay={"classes": {}, "dry_run": True}), self.cfg)
        self.assertEqual(status, "PASS")


class Coverage(unittest.TestCase):
    cfg = dict(H.DEFAULTS)

    def test_family_of_route_prefix(self):
        self.assertEqual(H.family_of("compat:/txs/tx"), "compat")
        self.assertEqual(H.family_of("graphql:transactions"), "graphql")
        self.assertEqual(H.family_of("graphql"), "graphql")

    def test_counts_by_family(self):
        items = [{"route": "compat:/stats"}] * 3 + [{"route": "compat:/txs/tx"}] * 2 + \
                [{"route": "graphql:transactions"}] * 4
        per = {"compat:/stats": {"equal": 2, "stock-unavailable": 1},
               "compat:/txs/tx": {"timing": 1, "not-run": 1},
               "graphql:transactions": {"not-compared": 3, "not-run": 1}}
        cov = H.coverage(items, per, deadline_hit=True)
        self.assertEqual(cov["families"], {
            "compat": {"sampled": 5, "compared": 3, "not_compared": 1, "not_run": 1},
            "graphql": {"sampled": 4, "compared": 0, "not_compared": 3, "not_run": 1}})
        self.assertEqual((cov["sampled"], cov["compared"], cov["not_compared"], cov["not_run"]), (9, 3, 4, 2))
        self.assertIs(cov["deadline_hit"], True)
        # Every sampled item is accounted for.
        for f in cov["families"].values():
            self.assertEqual(f["sampled"], f["compared"] + f["not_compared"] + f["not_run"])
        self.assertEqual(H.coverage_text(cov), "compat 3/5 compared, graphql 0/4 compared")

    def test_dry_run_counts_sampled_only(self):
        cov = H.coverage([{"route": "compat:/stats"}], {})
        self.assertEqual(cov["families"]["compat"],
                         {"sampled": 1, "compared": 0, "not_compared": 0, "not_run": 0})
        self.assertIs(cov["deadline_hit"], False)

    def test_floor_reason_names_the_families_and_stays_one_reason(self):
        rep = base_report(sampled=300, replay={"classes": {"equal": 100, "not-compared": 200}},
                          coverage={"families": {"compat": {"sampled": 100, "compared": 100},
                                                 "graphql": {"sampled": 200, "compared": 0}}})
        status, why = H.verdict(rep, self.cfg)
        self.assertEqual(status, "INCONCLUSIVE")
        self.assertEqual(len(why), 1)
        self.assertIn("below the floor", why[0])
        self.assertIn("by family: compat 100/100 compared, graphql 0/200 compared", why[0])

    def test_report_has_coverage_and_deadline_hit_keys(self):
        with tempfile.TemporaryDirectory() as d, \
                mock.patch.dict(os.environ, {"FAKE_STATE": os.path.join(d, "n")}):
            log = os.path.join(d, "r.jsonl")
            with open(log, "w") as f:
                for e in (rest("/stats", "/stats"), gql("{ transactions { id } }", op=None)):
                    f.write(json.dumps(e) + "\n")
            os.utime(log, (T0 / 1000 + 60, T0 / 1000 + 60))
            fake = os.path.join(d, "fake-compare")
            with open(fake, "w") as f:
                f.write(FAKE)
            os.chmod(fake, os.stat(fake).st_mode | stat.S_IEXEC)
            cfg = dict(H.DEFAULTS, log=log, compare_bin=fake, compare_config="x.toml", out_dir=d,
                       recheck_delay_s=0, native_url="http://127.0.0.1:9", admin_url="http://127.0.0.1:9",
                       node_url="http://127.0.0.1:9")
            rep = H.run(cfg, "2026-11-27T12", T0, T0 + 3_600_000, False)
            self.assertIs(rep["replay"]["deadline_hit"], False)
            self.assertEqual(rep["replay"]["not_run"], 0)
            self.assertEqual(sorted(rep["coverage"]["families"]), ["compat", "graphql"])
            self.assertEqual(rep["coverage"]["families"]["graphql"]["compared"], 1)
            self.assertIn("coverage: compat 1/1 compared, graphql 1/1 compared", H.summary_text(rep))
            # Backward compatible: the existing keys are all still there.
            for k in ("status", "reasons", "pass", "sampled", "routes", "served", "follow"):
                self.assertIn(k, rep)

    def test_deadline_hit_and_not_run_are_recorded(self):
        def fake_run(cmd, input, capture_output, text, timeout):  # noqa: A002
            raise subprocess.TimeoutExpired(cmd, timeout, output=b"")

        with tempfile.TemporaryDirectory() as d, \
                mock.patch.object(H.subprocess, "run", fake_run):
            log = os.path.join(d, "r.jsonl")
            with open(log, "w") as f:
                for e in (rest("/stats", "/stats"), rest("/txs/recent", "/txs/recent")):
                    f.write(json.dumps(e) + "\n")
            os.utime(log, (T0 / 1000 + 60, T0 / 1000 + 60))
            cfg = dict(H.DEFAULTS, log=log, compare_bin="x", compare_config="x.toml", out_dir=d,
                       native_url="http://127.0.0.1:9", admin_url="http://127.0.0.1:9",
                       node_url="http://127.0.0.1:9")
            rep = H.run(cfg, "2026-11-27T12", T0, T0 + 3_600_000, False)
            self.assertIs(rep["replay"]["deadline_hit"], True)
            self.assertIs(rep["coverage"]["deadline_hit"], True)
            self.assertEqual((rep["coverage"]["not_run"], rep["coverage"]["compared"]), (2, 0))
            self.assertEqual(rep["coverage"]["families"]["compat"]["not_run"], 2)
            self.assertIn("deadline hit", H.summary_text(rep))


FAKE = r'''#!/usr/bin/env python3
import json, os, sys
state = os.environ["FAKE_STATE"]
n = int(open(state).read()) if os.path.exists(state) else 0
open(state, "w").write(str(n + 1))
for line in sys.stdin:
    it = json.loads(line)
    cls = "match"
    if "stats" in it.get("path", ""):
        cls = "diff" if n == 0 else "match"   # differs once, equal on the re-check
    if "recent" in it.get("path", ""):
        cls = "diff"                          # differs every time
    if "events" in it.get("path", ""):
        cls = "diff" if n == 0 else "a-error"  # differs, then ours fails on the re-check
    if "search" in it.get("path", ""):
        cls = "diff" if n == 0 else "b-error"  # differs, then stock fails on the re-check
    rec = {"a_target": "compat", "b_target": "cwd", "diff": [{"path": "/x", "kind": "Changed"}]}
    out = {"id": it["id"], "skip": None, "outcomes": [{"class": cls, "allowlist": []}]}
    if cls != "match":
        out["outcomes"][0]["record"] = rec
    print(json.dumps(out))
'''


class EndToEnd(unittest.TestCase):
    def setup(self, d, *extra):
        log = os.path.join(d, "r.jsonl")
        with open(log, "w") as f:
            for e in (rest("/stats", "/stats"), rest("/txs/recent", "/txs/recent"),
                      rest("/txs/tx?requestkey=abc", "/txs/tx")) + extra:
                f.write(json.dumps(e) + "\n")
        os.utime(log, (T0 / 1000 + 60, T0 / 1000 + 60))
        fake = os.path.join(d, "fake-compare")
        with open(fake, "w") as f:
            f.write(FAKE)
        os.chmod(fake, os.stat(fake).st_mode | stat.S_IEXEC)
        return dict(H.DEFAULTS, log=log, compare_bin=fake, compare_config="x.toml", out_dir=d,
                    recheck_delay_s=0, native_url="http://127.0.0.1:9", admin_url="http://127.0.0.1:9",
                    node_url="http://127.0.0.1:9")

    def test_local_lines_never_reach_the_sample_or_report(self):
        with tempfile.TemporaryDirectory() as d, \
                mock.patch.dict(os.environ, {"FAKE_STATE": os.path.join(d, "n")}):
            cfg = self.setup(d, rest("/txs/events", "/txs/events", local=True),
                             rest("/txs/search", "/txs/search", local=True))
            rep = H.run(cfg, "2026-11-27T12", T0, T0 + 3_600_000, True)
            self.assertEqual((rep["lines"], rep["sampled"], rep["skipped_local"]), (3, 3, 2))
            self.assertIn("skipped_local 2", H.summary_text(dict(rep, status="PASS", reasons=[])))

    def test_replay_recheck_and_report(self):
        with tempfile.TemporaryDirectory() as d, \
                mock.patch.dict(os.environ, {"FAKE_STATE": os.path.join(d, "n")}):
            cfg = self.setup(d, rest("/txs/events", "/txs/events"), rest("/txs/search", "/txs/search"))
            rep = H.run(cfg, "2026-11-27T12", T0, T0 + 3_600_000, False)
            # stats: equal on the re-check -> timing; events: ours-error on the re-check ->
            # ours-error; search: stock failed on the re-check -> still unexplained.
            self.assertEqual(rep["replay"]["classes"],
                             {"equal": 1, "timing": 1, "unexplained": 2, "ours-error": 1})
            self.assertEqual(rep["replay"]["per_route"]["compat:/txs/recent"], {"unexplained": 1})
            self.assertEqual(rep["replay"]["per_route"]["compat:/txs/events"], {"ours-error": 1})
            self.assertEqual(rep["replay"]["per_route"]["compat:/txs/search"], {"unexplained": 1})
            self.assertTrue(rep["replay"]["examples"][0]["new"])
            self.assertEqual(rep["status"], "FAIL")
            self.assertFalse(rep["pass"])
            self.assertIn("FAIL", H.summary_text(rep))
            state = os.path.join(d, "hourly-state.json")
            self.assertEqual(stat.S_IMODE(os.stat(state).st_mode), 0o640)
            # The next hour, the same difference is not new.
            os.remove(os.environ["FAKE_STATE"])
            rep2 = H.run(cfg, "2026-11-27T12", T0, T0 + 3_600_000, False)
            self.assertFalse(rep2["replay"]["examples"][0]["new"])

    def test_newest_signatures_are_kept(self):
        with tempfile.TemporaryDirectory() as d, \
                mock.patch.dict(os.environ, {"FAKE_STATE": os.path.join(d, "n")}):
            cfg = self.setup(d)
            old = ["zzz%05d" % i for i in range(H.SIGNATURES_KEPT)]
            with open(os.path.join(d, "hourly-state.json"), "w") as f:
                json.dump({"signatures": old}, f)
            rep = H.run(cfg, "2026-11-27T12", T0, T0 + 3_600_000, False)
            sig = rep["replay"]["examples"][0]["signature"]
            with open(os.path.join(d, "hourly-state.json")) as f:
                kept = json.load(f)["signatures"]
            self.assertEqual(len(kept), H.SIGNATURES_KEPT)
            self.assertEqual(kept[-1], sig, "the newest signature is kept although it sorts first")
            self.assertNotIn("zzz00000", kept, "the oldest goes")

    def test_recheck_shares_the_one_deadline(self):
        clock, timeouts = [0.0], []

        def fake_run(cmd, input, capture_output, text, timeout):  # noqa: A002
            timeouts.append(timeout)
            clock[0] += 2000
            out = "".join(json.dumps(verdict_line(json.loads(x)["id"], "diff")) + "\n"
                          for x in input.splitlines())
            return subprocess.CompletedProcess(cmd, 0, out, "")

        with tempfile.TemporaryDirectory() as d, \
                mock.patch.object(H.time, "monotonic", lambda: clock[0]), \
                mock.patch.object(H.subprocess, "run", fake_run), \
                mock.patch.object(H.time, "sleep", lambda s: None):
            cfg = self.setup(d)
            rep = H.run(cfg, "2026-11-27T12", T0, T0 + 3_600_000, False)
            self.assertEqual(timeouts, [3000, 1000], "the re-check gets only what is left of 50 min")
            clock[0], timeouts[:] = 0.0, []
            cfg["deadline_minutes"] = 30
            rep = H.run(cfg, "2026-11-27T12", T0, T0 + 3_600_000, False)
            self.assertEqual(timeouts, [1800], "no time left: no re-check")
            self.assertTrue(rep["replay"]["deadline_hit"])
            self.assertEqual(rep["replay"]["classes"], {"unexplained": 3})

    def test_main_writes_0640_and_a_second_run_is_busy(self):
        with tempfile.TemporaryDirectory() as d:
            cfg = self.setup(d)
            conf = os.path.join(d, "hourly.toml")
            with open(conf, "w") as f:
                f.write('log = "%s"\nout_dir = "%s"\nnative_url = "http://127.0.0.1:9"\n'
                        'admin_url = "http://127.0.0.1:9"\nnode_url = "http://127.0.0.1:9"\n'
                        % (cfg["log"], d))
            with contextlib.redirect_stdout(io.StringIO()):
                code = H.main(["--config", conf, "--hour", "2026-11-27T12", "--dry-run"])
            self.assertEqual(code, 1, "the follow check cannot reach the services")
            report = os.path.join(d, "hourly-2026-11-27T12.json")
            self.assertEqual(stat.S_IMODE(os.stat(report).st_mode), 0o640)
            fd = os.open(os.path.join(d, "hourly.lock"), os.O_RDWR)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                err = io.StringIO()
                with contextlib.redirect_stderr(err):
                    code = H.main(["--config", conf, "--hour", "2026-11-27T12", "--dry-run"])
                self.assertEqual(code, 2)
                self.assertIn("busy", err.getvalue())
            finally:
                os.close(fd)


if __name__ == "__main__":
    unittest.main()


class ChainFollowResampleTest(unittest.TestCase):
    """The follow check judges a lag-0 tip hash on a re-sampled cut's canonical branch."""

    CFG = {"native_url": "http://ours", "node_url": "http://node", "network": "mainnet01"}

    def run_follow(self, cuts, branch_hash, ours=(), status=()):
        # `ours`: what ours' own block read at height 100 answers in turn, the last one again
        # and again (None: 404); by default the hash the first `/status` gave. `status`: the
        # (height, hash) of each `/status` read after the first, the last one again and again;
        # by default ours' checkpoint has moved on to a height of its own.
        cuts, ours = list(cuts), list(ours) or ["OURS_HASH"]
        status = [(100, "OURS_HASH")] + (list(status) or [(104, "LATER")])
        posts = []

        def get(url, accept="application/json", timeout=20):
            if url.endswith("/status"):
                h, x = status.pop(0) if len(status) > 1 else status[0]
                return {"chains": [{"chain": 11, "height": h, "hash": x}]}
            if url.endswith("/cut"):
                return {"hashes": {"11": cuts.pop(0)}}
            if url == "http://ours/api/v1/chains/11/blocks/100":
                h = ours.pop(0) if len(ours) > 1 else ours[0]
                if h is None:
                    raise H.urllib.error.HTTPError(url, 404, "no block at that height", {}, None)
                return {"chain": 11, "height": 100, "hash": h}
            raise AssertionError(url)

        def post(url, body, accept="application/json", timeout=20):
            posts.append((url, body))
            # `branch_hash` by the branch's upper cut hash (a dict), or one for every branch.
            h = branch_hash.get(body["upper"][0]) if isinstance(branch_hash, dict) else branch_hash
            return {"items": [{"height": 100, "hash": h}] if h else []}

        with mock.patch.object(H, "get_json", get), mock.patch.object(H, "post_json", post):
            return H.chain_follow(self.CFG), posts

    def test_resample_to_canonical_passes(self):
        res, posts = self.run_follow(
            [{"height": 100, "hash": "SIBLING"}, {"height": 101, "hash": "NEW_CUT"}], "OURS_HASH")
        row = res["chains"]["11"]
        self.assertTrue(row["hash_ok"])
        self.assertTrue(row["resampled"])
        self.assertEqual(posts[0][1], {"lower": [], "upper": ["NEW_CUT"]})
        self.assertIn("header/branch?minheight=100&maxheight=100", posts[0][0])
        rep = {"follow": res, "replay": {}, "served_lag_max": None, "served": {}, "lines": 1}
        self.assertFalse([w for w in H.failures(rep, {"ready_max_lag": 5}, {}) if w[0] == "hash"])

    def test_still_off_branch_fails(self):
        # Off the node's branch on the next block and on every deeper one up to the settle
        # depth (3): a real divergence.
        res, posts = self.run_follow(
            [{"height": 100, "hash": "SIBLING"}] + [{"height": h, "hash": "C%d" % h} for h in (101, 102, 103)],
            "SIBLING")
        row = res["chains"]["11"]
        self.assertIs(row["hash_ok"], False)
        self.assertEqual(row["depth"], 3)
        self.assertEqual([b["upper"] for _, b in posts], [["C101"], ["C102"], ["C103"]])
        rep = {"follow": res, "replay": {}, "served_lag_max": None, "served": {}, "lines": 1}
        why = [w for w in H.failures(rep, {"ready_max_lag": 5}, {}) if w[0] == "hash"]
        self.assertEqual(len(why), 1)
        self.assertIn("once the node's chain was 3 block(s) past it", why[0][1])

    def test_node_reorg_inside_the_window_passes(self):
        # The live shape (2026-12-08): the node's tip at our height was a sibling, its next
        # block built on that sibling, then the node reorged onto ours. Judged again on the
        # deeper block, ours is on the node's branch.
        cuts = [{"height": 100, "hash": "SIBLING"}, {"height": 101, "hash": "CHILD_OF_SIBLING"},
                {"height": 102, "hash": "ON_OURS"}]
        res, posts = self.run_follow(cuts, {"CHILD_OF_SIBLING": "SIBLING", "ON_OURS": "OURS_HASH"})
        row = res["chains"]["11"]
        self.assertIs(row["hash_ok"], True)
        self.assertEqual(row["depth"], 2)
        self.assertEqual(len(posts), 2)
        self.assertEqual(res["errors"], [])
        rep = {"follow": res, "replay": {}, "served_lag_max": None, "served": {}, "lines": 1}
        self.assertFalse([w for w in H.failures(rep, {"ready_max_lag": 5}, {}) if w[0] == "hash"])

    @staticmethod
    def hash_failures(res):
        rep = {"follow": res, "replay": {}, "served_lag_max": None, "served": {}, "lines": 1}
        return [w for w in H.failures(rep, {"ready_max_lag": 5}, {}) if w[0] == "hash"]

    @staticmethod
    def new_branch(first=100, last=104):
        """The node on NEW at height 100, then on each deeper block up to `last`."""
        return [{"height": h, "hash": "NEW" if h == 100 else "C%d" % h} for h in range(first, last + 1)]

    def test_ours_reorged_after_the_status_read_passes(self):
        # Live 2026-12-25 11:52:54Z, KDA-02 chain 8 at 7521811: `/status` still gave the block a
        # depth-1 reorg replaced a moment later on ours and the node alike.
        res, _ = self.run_follow(self.new_branch(), "NEW", ["NEW"], [(100, "NEW"), (101, "C101")])
        row = res["chains"]["11"]
        self.assertIs(row["hash_ok"], True)
        self.assertEqual((row["reread_hash"], row["depth"]), ("NEW", 3))
        self.assertEqual((res["errors"], self.hash_failures(res)), ([], []))
        # The node one block ahead at the sample.
        res, _ = self.run_follow(self.new_branch(101), "NEW", ["NEW"])
        self.assertIs(res["chains"]["11"]["hash_ok"], True)
        # Ours follows the node a block or two later, or has no block there meanwhile: the last
        # change is confirmed on one more block.
        res, posts = self.run_follow(self.new_branch(), "NEW", ["OURS_HASH", None, "NEW"])
        self.assertIs(res["chains"]["11"]["hash_ok"], True)
        self.assertEqual(posts[-1][1]["upper"], ["C104"])
        self.assertEqual((res["errors"], self.hash_failures(res)), ([], []))

    def test_a_used_reread_is_in_the_verdict_line(self):
        res, _ = self.run_follow(self.new_branch(), "NEW", ["NEW"])
        rep = {"hour": "h", "status": "PASS", "lines": 1, "sampled": 1, "follow": res, "served_lag_max": 0,
               "reasons": [], "replay": {"classes": {}, "per_route": {}, "examples": []}}
        self.assertIn("hash re-read: chain 11 at 100 (passed)", H.summary_text(rep).splitlines()[0])
        # The wrapper logs the `v2=` line alone.
        self.assertIn(" hash-reread=1 ", H.v2_line(rep))
        res["chains"]["11"]["hash_ok"] = False
        self.assertIn("hash re-read: chain 11 at 100 (failed)", H.summary_text(rep).splitlines()[0])
        del res["chains"]["11"]["reread_hash"]
        self.assertNotIn("re-read", H.summary_text(rep))
        self.assertNotIn("reread", H.v2_line(rep))

    def test_a_status_that_stays_on_the_wrong_hash_fails(self):
        # The headers table is right, the ingest checkpoint still names the replaced block; or it
        # is below the height (it holds no block there), or names no hash.
        for status in ((100, "OURS_HASH"), (99, "C99"), (100, None)):
            res, _ = self.run_follow(self.new_branch(), "NEW", ["NEW"], [status])
            self.assertIs(res["chains"]["11"]["hash_ok"], False, status)
            self.assertEqual(len(self.hash_failures(res)), 1, status)

    def test_a_node_already_settled_at_the_sample_fails_without_a_reread(self):
        # Ours was on an orphan with the node 3 blocks past it: no reorg around the sample.
        res, _ = self.run_follow(self.new_branch(103), "NEW", ["NEW"])
        row = res["chains"]["11"]
        self.assertIs(row["hash_ok"], False)
        self.assertNotIn("reread_hash", row)
        self.assertEqual(len(self.hash_failures(res)), 1)

    def test_a_host_that_flaps_fails(self):
        # One lucky re-read, first, in the middle or last, proves nothing.
        for ours in (["NEW", "OURS_HASH"], ["NEW", "OURS_HASH", "NEW"], ["OURS_HASH", "NEW", "OURS_HASH"],
                     ["OURS_HASH", "OURS_HASH", "NEW", "OURS_HASH"], ["NEW", "OTHER", "NEW"],
                     ["NEW", "NEW", None], ["NEW", None, "NEW"]):
            res, _ = self.run_follow(self.new_branch(), "NEW", ours)
            self.assertIs(res["chains"]["11"]["hash_ok"], False, ours)
            self.assertEqual(len(self.hash_failures(res)), 1, ours)
        res, _ = self.run_follow(self.new_branch(), "NEW", ["NEW", "OURS_HASH"])
        self.assertIn("ours went back to a block it had left", self.hash_failures(res)[0][1])

    def test_ours_reread_on_a_wrong_branch_still_fails(self):
        # Ours stays on its block, moves to a third one, or has none: never the node's.
        for ours in (["OURS_HASH"], ["OTHER"], [None], ["OURS_HASH", "OTHER"]):
            res, _ = self.run_follow(self.new_branch(), "NEW", ours)
            self.assertIs(res["chains"]["11"]["hash_ok"], False, ours)
            self.assertEqual(len(self.hash_failures(res)), 1, ours)

    def test_a_reread_the_node_never_settles_fails(self):
        # Ours is on the node's tip hash, but no child lands within the budget.
        now = [0.0]
        with mock.patch.object(H.time, "sleep", lambda s: now.__setitem__(0, now[0] + s)), \
                mock.patch.object(H.time, "monotonic", lambda: now[0]):
            res, _ = self.run_follow(self.new_branch(100, 101) + self.new_branch(101, 101) * 40, "NEW", ["NEW"])
        row = res["chains"]["11"]
        self.assertEqual((row["hash_ok"], row["unsettled"]), (False, True))

    def test_ours_without_a_block_never_matches_a_node_without_one(self):
        # Neither side names a block at the height: nothing proves ours.
        res, _ = self.run_follow(self.new_branch(101), None, [None])
        self.assertIs(res["chains"]["11"]["hash_ok"], False)

    def test_ours_reread_that_fails_is_a_follow_error(self):
        def boom(cfg, ch, height):
            raise OSError("refused")

        with mock.patch.object(H, "ours_hash_at", boom):
            res, _ = self.run_follow(self.new_branch(101), "NEW")
        self.assertIn("refused", " ".join(res["errors"]))

    def test_lag_path_reorg_inside_the_window_passes(self):
        # Ours one behind; the node's branch at our height switches onto ours a block later.
        cuts = [{"height": 101, "hash": "ON_SIBLING"}, {"height": 102, "hash": "ON_OURS"}]
        res, posts = self.run_follow(cuts, {"ON_SIBLING": "SIBLING", "ON_OURS": "OURS_HASH"})
        self.assertIs(res["chains"]["11"]["hash_ok"], True)
        self.assertEqual([b["upper"] for _, b in posts], [["ON_SIBLING"], ["ON_OURS"]])

    def test_lag_path_mismatch_already_settled_fails_at_once(self):
        # The node is already the settle depth past our height: no wait, no further cut read.
        res, posts = self.run_follow([{"height": 103, "hash": "DEEP"}], "CANON")
        row = res["chains"]["11"]
        self.assertIs(row["hash_ok"], False)
        self.assertEqual(row["depth"], 3)
        self.assertNotIn("resampled", row)
        self.assertEqual(len(posts), 1)

    def test_settle_depth_is_configurable(self):
        # depth 1: the old rule, judged on the node's next block only.
        with mock.patch.object(self, "CFG", dict(self.CFG, fork_settle_depth=1)):
            res, posts = self.run_follow(
                [{"height": 100, "hash": "SIBLING"}, {"height": 101, "hash": "NEW_CUT"}], "SIBLING")
        self.assertIs(res["chains"]["11"]["hash_ok"], False)
        self.assertEqual(len(posts), 1)

    def test_window_not_reached_within_budget_fails_unsettled(self):
        # A mismatch on the next block, then no deeper block within the budget: still FAIL,
        # with how deep the node got.
        cuts = [{"height": 100, "hash": "SIBLING"}, {"height": 101, "hash": "C101"}] + \
            [{"height": 101, "hash": "C101"}] * 20
        res, posts, sleeps = self.run_follow_slept(
            cuts, "SIBLING", {"fork_settle_s": 30, "fork_settle_poll_s": 10})
        row = res["chains"]["11"]
        self.assertIs(row["hash_ok"], False)
        self.assertIs(row["unsettled"], True)
        self.assertEqual(row["depth"], 1)
        self.assertEqual(len(posts), 1)
        rep = {"follow": res, "replay": {}, "served_lag_max": None, "served": {}, "lines": 1}
        why = [w for w in H.failures(rep, {"ready_max_lag": 5, "fork_settle_s": 30}, {}) if w[0] == "hash"]
        self.assertEqual(len(why), 1)
        self.assertIn("with the node 1 block(s) past it, and the node's chain did not reach 3 blocks "
                      "past it within 30s", why[0][1])

    def run_follow_slept(self, cuts, branch_hash, cfg=None):
        # A fake clock: only the sleeps move it.
        sleeps, now = [], [1000.0]

        def sleep(s):
            sleeps.append(s)
            now[0] += s

        with mock.patch.object(H.time, "sleep", sleep), \
                mock.patch.object(H.time, "monotonic", lambda: now[0]):
            if cfg:
                with mock.patch.object(self, "CFG", dict(self.CFG, **cfg)):
                    res, posts = self.run_follow(cuts, branch_hash)
            else:
                res, posts = self.run_follow(cuts, branch_hash)
        return res, posts, sleeps

    def test_tip_fork_waits_for_the_child_and_passes(self):
        # The live shape: the cut sits on the orphan sibling at our height on both early
        # samples; the node's next block builds on ours, so ours is canonical.
        cuts = [{"height": 100, "hash": "SIBLING"}] * 3 + [{"height": 101, "hash": "CHILD"}]
        res, posts, sleeps = self.run_follow_slept(cuts, "OURS_HASH")
        row = res["chains"]["11"]
        self.assertIs(row["hash_ok"], True)
        self.assertNotIn("unsettled", row)
        self.assertEqual(len(sleeps), 2)
        self.assertEqual(posts[0][1], {"lower": [], "upper": ["CHILD"]})
        self.assertIn("header/branch?minheight=100&maxheight=100", posts[0][0])
        rep = {"follow": res, "replay": {}, "served_lag_max": None, "served": {}, "lines": 1}
        self.assertFalse([w for w in H.failures(rep, {"ready_max_lag": 5}, {}) if w[0] == "hash"])

    def test_tip_fork_child_on_the_sibling_fails(self):
        # A real divergence: the node's next block builds on the sibling, not on ours, and
        # so do the blocks after it.
        cuts = [{"height": 100, "hash": "SIBLING"}] * 2 + [{"height": 101, "hash": "CHILD"}] + \
            [{"height": 103, "hash": "DEEP"}]
        res, posts, _ = self.run_follow_slept(cuts, "SIBLING")
        row = res["chains"]["11"]
        self.assertIs(row["hash_ok"], False)
        self.assertEqual(posts[0][1]["upper"], ["CHILD"])
        rep = {"follow": res, "replay": {}, "served_lag_max": None, "served": {}, "lines": 1}
        why = [w for w in H.failures(rep, {"ready_max_lag": 5}, {}) if w[0] == "hash"]
        self.assertEqual(len(why), 1)
        self.assertIn("canonical branch at height 100 once the node's chain was 3 block(s) past it",
                      why[0][1])

    def test_tip_fork_that_never_settles_fails(self):
        # No child within the budget: nothing proves ours, so it fails (no branch read at the
        # sibling's own tip, which would only name the sibling).
        cuts = [{"height": 100, "hash": "SIBLING"}] * 20
        res, posts, sleeps = self.run_follow_slept(
            cuts, "OURS_HASH", {"fork_settle_s": 30, "fork_settle_poll_s": 10})
        row = res["chains"]["11"]
        self.assertIs(row["hash_ok"], False)
        self.assertIs(row["unsettled"], True)
        self.assertEqual(posts, [])
        self.assertEqual(sleeps, [10, 10, 10])
        rep = {"follow": res, "replay": {}, "served_lag_max": None, "served": {}, "lines": 1}
        why = [w for w in H.failures(rep, {"ready_max_lag": 5, "fork_settle_s": 30}, {}) if w[0] == "hash"]
        self.assertEqual(len(why), 1)
        self.assertIn("did not move past it within 30s", why[0][1])

    def test_tip_switched_to_ours_passes_without_a_branch_read(self):
        res, posts, sleeps = self.run_follow_slept(
            [{"height": 100, "hash": "SIBLING"}, {"height": 100, "hash": "OURS_HASH"}], "X")
        self.assertIs(res["chains"]["11"]["hash_ok"], True)
        self.assertEqual((posts, sleeps), ([], []))

    def test_settle_budget_is_shared_by_every_chain(self):
        wait = {"left": 20}
        cuts = {"n": 0}

        def get(url, accept="application/json", timeout=20):
            cuts["n"] += 1
            return {"hashes": {"1": {"height": 5, "hash": "S"}, "2": {"height": 5, "hash": "S"}}}

        now = [0.0]

        def sleep(s):
            now[0] += s

        with mock.patch.object(H, "get_json", get), mock.patch.object(H.time, "sleep", sleep), \
                mock.patch.object(H.time, "monotonic", lambda: now[0]):
            self.assertEqual(H.settled_cut(dict(self.CFG, fork_settle_poll_s=10), "1", 5, "O", wait)[1], False)
            self.assertEqual(H.settled_cut(dict(self.CFG, fork_settle_poll_s=10), "2", 5, "O", wait)[1], False)
        self.assertEqual(cuts["n"], 4)  # 3 reads on chain 1, then 1 on chain 2: budget spent

    def test_settle_budget_is_wall_clock_with_slow_cut_reads(self):
        # Review L3: each cut read takes 15 s; the 30 s budget counts them, not only the
        # sleeps, and a read's timeout never runs past what is left (at least 1 s).
        now, reads, sleeps = [0.0], [], []

        def get(url, accept="application/json", timeout=20):
            reads.append((now[0], timeout))
            now[0] += 15
            return {"hashes": {"1": {"height": 5, "hash": "S"}}}

        def sleep(s):
            sleeps.append(s)
            now[0] += s

        wait = {"left": 30}
        with mock.patch.object(H, "get_json", get), mock.patch.object(H.time, "sleep", sleep), \
                mock.patch.object(H.time, "monotonic", lambda: now[0]):
            f, settled = H.settled_cut(dict(self.CFG, fork_settle_poll_s=10), "1", 5, "O", wait)
        self.assertIs(settled, False)
        self.assertEqual(reads, [(0.0, 20.0), (25.0, 5.0)])
        self.assertEqual(sleeps, [10])
        self.assertEqual(wait["left"], 0.0)
        self.assertLessEqual(now[0], 30 + 15)
        # Spent: another chain reads once with a 1 s timeout and stops.
        with mock.patch.object(H, "get_json", get), mock.patch.object(H.time, "sleep", sleep), \
                mock.patch.object(H.time, "monotonic", lambda: now[0]):
            self.assertIs(H.settled_cut(self.CFG, "1", 5, "O", wait)[1], False)
        self.assertEqual(reads[-1][1], 1.0)
        self.assertEqual(sleeps, [10])

    def test_settle_poll_interval_is_at_least_one_second(self):
        # A zero (or negative) `fork_settle_poll_s` must not busy-loop: each sleep is >= 1 s.
        now, sleeps = [0.0], []

        def get(url, accept="application/json", timeout=20):
            return {"hashes": {"1": {"height": 5, "hash": "S"}}}

        def sleep(s):
            sleeps.append(s)
            now[0] += s

        for poll in (0, -3):
            now[0], sleeps[:] = 0.0, []
            with mock.patch.object(H, "get_json", get), mock.patch.object(H.time, "sleep", sleep), \
                    mock.patch.object(H.time, "monotonic", lambda: now[0]):
                settled = H.settled_cut(dict(self.CFG, fork_settle_poll_s=poll), "1", 5, "O", {"left": 5})[1]
            self.assertIs(settled, False)
            self.assertEqual(sleeps, [1.0] * 5)

    def test_lag_path_uses_branch_not_range(self):
        # Ours behind by one: the orphan sibling at our height must not pass.
        res, posts = self.run_follow(
            [{"height": 101, "hash": "CUT"}, {"height": 102, "hash": "C2"}, {"height": 103, "hash": "C3"}], "CANON")
        self.assertIs(res["chains"]["11"]["hash_ok"], False)
        self.assertEqual(posts[0][1]["upper"], ["CUT"])

    def test_lag_path_cut_without_hash_is_an_error(self):
        # Ours behind by one, the cut entry has no hash: no branch to judge, so it fails.
        res, posts = self.run_follow([{"height": 101}], "OURS_HASH")
        self.assertIs(res["chains"]["11"]["hash_ok"], False)
        self.assertEqual(posts, [])
        self.assertTrue(any("no hash" in e for e in res["errors"]), res["errors"])

    def test_canonical_hash_needs_the_items_height(self):
        def post(url, body, accept="application/json", timeout=20):
            return {"items": [{"hash": "NO_HEIGHT"}]}

        with mock.patch.object(H, "post_json", post):
            self.assertIsNone(H.canonical_hash(self.CFG, "11", 100, "CUT"))


class CursorUnreadableClassTest(unittest.TestCase):
    def test_not_compared_not_stock(self):
        self.assertEqual(H.outcome_class({"class": "cursor-unreadable"}), "not-compared")
        self.assertEqual(H.outcome_class({"class": "oracle-fault"}), "stock-unavailable")
        self.assertNotIn("not-compared", H.COMPARED)
