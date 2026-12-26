"""Tests for the v2 shadow verdict of scripts/hourly_check.py and the T5 carried items:
stock 400 on our cursor, the item-level re-check guard, stock failing on the re-check."""
import importlib.machinery
import io
import importlib.util
import collections
import itertools
import json
import os
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

import hourly_check as H  # noqa: E402

WRAP = os.path.join(os.path.dirname(os.path.dirname(HERE)), "packaging", "sbin", "kdx-hourly-wrap")
_loader = importlib.machinery.SourceFileLoader("kdx_hourly_wrap_v2", WRAP)
W = importlib.util.module_from_spec(importlib.util.spec_from_loader("kdx_hourly_wrap_v2", _loader))
_loader.exec_module(W)

T0 = 1_795_780_800_000  # 2026-11-27T12:00:00Z

COMPARE = """
pairs = [["compat", "peer"], ["compat", "cwd"], ["compat", "node"], ["gql", "gpeer"],
         ["gql", "oracle"], ["gql", "native"], ["bal", "nl"], ["compat", "kt"], ["compat", "odd"],
         ["cwd", "node"], ["cwd", "native"], ["oracle", "nl"], ["kt", "bal"], ["gql", "nl"],
         ["bal", "gql"]]
[targets.compat]
kind = "kda_indexer_compat"
[targets.peer]
kind = "kda_indexer_compat"
[targets.cwd]
kind = "chainweb_data"
[targets.kt]
kind = "kda_txs"
[targets.gql]
kind = "kda_indexer_graphql"
[targets.gpeer]
kind = "kda_indexer_graphql"
[targets.oracle]
kind = "graphql_oracle"
[targets.native]
kind = "kda_indexer_native"
[targets.bal]
kind = "kda_indexer_native"
[targets.nl]
kind = "node_local"
[targets.odd]
kind = "something_new"
"""
ROLES = {"compat/peer": "replica", "compat/cwd": "stock", "compat/node": "node", "gql/gpeer": "replica",
         "gql/oracle": "stock", "gql/native": "internal", "bal/nl": "node", "compat/kt": "stock",
         "compat/odd": None, "cwd/node": None, "cwd/native": None, "oracle/nl": None, "kt/bal": None,
         "gql/nl": "node", "bal/gql": None}
V2_PAIRS = sorted(p for p, r in ROLES.items() if r in H.V2_ROLES)
FAILING = ("unexplained", "ours-error", "config-error")
NOT_PASSING = FAILING + ("unattributed",)


def tagged(i, *pairs):
    return {"id": str(i), "skip": None,
            "outcomes": [{"pair": p, "class": c, "allowlist": []} for p, c in pairs]}


def untagged(i, *classes):
    return {"id": str(i), "skip": None, "outcomes": [{"class": c, "allowlist": []} for c in classes]}


def rest(uri, route):
    return dict(t=T0 + 1000, listener="compat", method="GET", uri=uri, route=route, status=200, ms=3.0)


GOOD_FOLLOW = {"chains": {"0": {"ours": 10, "node": 10, "lag": 0, "hash_ok": True}}, "errors": []}


class Hour:
    """One hour of `n` distinct /txs/tx requests replayed through a fake kda-compare:
    `answer(i, again)` gives the pairs of item i (`again`: the re-check)."""

    def __init__(self, n, answer, compare=COMPARE, dry=False, drop=(), probe=None, cfg=None, extra=(),
                 golden=None, cut_again=()):
        self.n, self.answer, self.compare, self.dry, self.drop = n, answer, compare, dry, set(drop)
        # Items the re-check never answers: the deadline cuts it (kda-compare times out).
        self.cut_again = set(cut_again)
        self.extra = list(extra)  # more request log lines
        # `probe(cmd)`: the stdout of a `probe-batch` run; default 20 clean blocks.
        self.probe, self.cfg = probe or good_probes, cfg or {}
        self.probe_cmds = []
        # `golden(cmd)`: the stdout of a `golden replay` run; default 60 matching entries.
        self.golden, self.golden_cmds = golden or good_golden, []

    def __enter__(self):
        self.d = tempfile.TemporaryDirectory()
        d = self.d.name
        log = os.path.join(d, "r.jsonl")
        with open(log, "w") as f:
            for i in range(self.n):
                f.write(json.dumps(rest("/txs/tx?requestkey=k%05d" % i, "/txs/tx")) + "\n")
            for e in self.extra:
                f.write(json.dumps(e) + "\n")
        os.utime(log, (T0 / 1000 + 60, T0 / 1000 + 60))
        conf = os.path.join(d, "compare.toml")
        if self.compare is not None:
            with open(conf, "w") as f:
                f.write(self.compare)
        self.calls = []

        def fake_run(cmd, input, capture_output, text, timeout):  # noqa: A002
            if "golden" in cmd:
                self.golden_cmds.append(cmd)
                r = self.golden(cmd)
                return r if isinstance(r, subprocess.CompletedProcess) else subprocess.CompletedProcess(cmd, 0, r, "")
            if "probe-batch" in cmd:
                self.probe_cmds.append(cmd)
                return subprocess.CompletedProcess(cmd, 0, self.probe(cmd), "")
            again = bool(self.calls)
            self.calls.append(1)
            out, cut = "", False
            for x in input.splitlines():
                it = json.loads(x)
                i = int(it["path"].rsplit("k", 1)[1])
                if i in self.drop:
                    continue
                if again and i in self.cut_again:
                    cut = True
                    continue
                line = self.answer(i, again)
                out += json.dumps(dict(line, id=it["id"])) + "\n"
            if cut:
                raise subprocess.TimeoutExpired(cmd, timeout, output=out)
            return subprocess.CompletedProcess(cmd, 0, out, "")

        self.patches = [mock.patch.object(H.subprocess, "run", fake_run),
                        mock.patch.object(H.time, "sleep", lambda s: None),
                        mock.patch.object(H, "chain_follow", lambda cfg: json.loads(json.dumps(GOOD_FOLLOW))),
                        mock.patch.object(H, "get_text", lambda url: "")]
        for p in self.patches:
            p.start()
        cfg = dict(H.DEFAULTS, log=log, compare_bin="fake", compare_config=conf, out_dir=d,
                   recheck_delay_s=0, golden_dir=os.path.join(d, "golden"))
        cfg.update(self.cfg)
        self.rep = H.run(cfg, "2026-11-27T12", T0, T0 + 3_600_000, self.dry)
        return self.rep

    def __exit__(self, *a):
        for p in self.patches:
            p.stop()
        self.d.cleanup()


def probe_stats(pair, cl, queries=5, asked=None, **extra):
    """A probe outcome's stats: a node-diff names its differing query `/q/<pair>`."""
    st = {"queries": queries, "differed": ["/q/" + pair] if cl in ("node-diff", "a-error") else []}
    if asked is not None:
        st["asked"] = asked
    st.update(extra)
    return st


def probe_line(c, h, *pairs, queries=5, skip=None, block=None, stats=None):
    return {"id": "probe:%d:%d" % (c, h), "family": "probe", "chain": c, "height": h,
            "block": block or "B%d" % h, "skip": skip,
            "outcomes": [{"pair": p, "class": cl, "allowlist": [],
                          "probe": (stats or {}).get(p) or probe_stats(p, cl, queries)} for p, cl in pairs]}


def rechecks_of(cmd):
    """The --recheck plans of a probe-batch command."""
    return [json.loads(cmd[i + 1]) for i, x in enumerate(cmd) if x == "--recheck"]


def golden_line(i, cl="match", pair="compat/golden", **record):
    o = {"pair": pair, "class": cl, "allowlist": []}
    if record:
        o["record"] = record
    return {"id": "golden:g%04d" % i, "family": "golden", "skip": None, "outcomes": [o]}


def golden_out(*lines, n=None):
    """A `golden replay` stdout: the lines, then the slice summary."""
    return "".join(json.dumps(x) + "\n" for x in lines) + json.dumps(
        {"id": "golden:slice", "family": "golden", "skip": "summary",
         "slice": {"index": 0, "slices": 3, "size": n if n is not None else len(lines), "corpus": 300}}) + "\n"


def good_golden(cmd, n=60):
    return golden_out(*[golden_line(i) for i in range(n)])


def good_probes(cmd, n=20):
    return "".join(json.dumps(probe_line(i % 20, 1000 + i, ("compat/node", "match"), ("gql/nl", "match")))
                   + "\n" for i in range(n))


def all_good(*extra):
    return lambda i, again: tagged(i, ("compat/peer", "match"), ("compat/node", "match"), *extra)


def codes(rep):
    return {r.split(":", 1)[0] for r in rep["v2"]["reasons"]}


class PairRoles(unittest.TestCase):
    def test_roles_from_the_compare_config(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "c.toml")
            with open(p, "w") as f:
                f.write(COMPARE)
            self.assertEqual(H.pair_roles(p), ROLES)
            self.assertIsNone(H.pair_roles(os.path.join(d, "missing.toml")))
            with open(p, "w") as f:
                f.write("pairs = [[")
            self.assertIsNone(H.pair_roles(p))

    def test_a_pair_string_two_pairs_share_with_different_roles_has_none(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "c.toml")
            with open(p, "w") as f:
                f.write('pairs = [["a/b", "c"], ["a", "b/c"]]\n[targets."a/b"]\nkind = "kda_indexer_compat"\n'
                        '[targets.c]\nkind = "chainweb_data"\n[targets.a]\nkind = "kda_indexer_compat"\n'
                        '[targets."b/c"]\nkind = "kda_indexer_compat"\n')
            self.assertEqual(H.pair_roles(p), {"a/b/c": None})


    def test_only_our_a_side_counts_toward_ours(self):
        """M1: node, replica and internal need A to be one of our kinds, for every kind pairing."""
        kinds = sorted(H.STOCK_KINDS | H.OUR_KINDS | {"node_local", "something_new"})
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "c.toml")
            for ka, kb in itertools.product(kinds, kinds + ["NODE"]):
                b = "node" if kb == "NODE" else "b"
                body = 'pairs = [["a", "%s"]]\n[targets.a]\nkind = "%s"\n' % (b, ka)
                if kb != "NODE":
                    body += '[targets.b]\nkind = "%s"\n' % kb
                with open(p, "w") as f:
                    f.write(body)
                role = H.pair_roles(p)["a/" + b]
                if role in H.V2_ROLES:
                    self.assertIn(ka, H.OUR_KINDS, (ka, kb, role))
                if ka in H.OUR_KINDS and kb in ("NODE", "node_local"):
                    self.assertEqual(role, "node", (ka, kb))
                if ka in H.OUR_KINDS and kb == "kda_indexer_native":
                    self.assertEqual(role, "internal", (ka, kb))
                if ka in H.OUR_PEER_KINDS and kb == ka:
                    self.assertEqual(role, "replica", (ka, kb))


class GraphqlNodeChecks(unittest.TestCase):
    """T6a: the GraphQL node pair's classes in v2, counted toward node coverage only when A
    is ours."""

    CONF = COMPARE.replace('["bal", "gql"]]', '["bal", "gql"], ["gql", "node"], ["oracle", "node"]]')

    def test_roles(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "c.toml")
            with open(p, "w") as f:
                f.write(self.CONF)
            roles = H.pair_roles(p)
        self.assertEqual(roles["gql/node"], "node")
        self.assertIsNone(roles["oracle/node"])

    def test_classes_in_v2(self):
        roles = {"gql/node": "node", "oracle/node": None}
        out = lambda c, pair="gql/node": H.v2_outcome_class({"pair": pair, "class": c}, roles)  # noqa: E731
        self.assertEqual(out("node-diff"), "unexplained")
        self.assertEqual(out("node-unreachable"), "not-compared")
        self.assertEqual(out("node-unprovable"), "not-compared")
        self.assertEqual(out("skew"), "timing")
        self.assertEqual(out("match"), "equal")
        # A stock A side never counts toward ours: unattributed, a difference unexplained.
        self.assertEqual(out("match", "oracle/node"), "unattributed")
        self.assertEqual(out("node-diff", "oracle/node"), "unexplained")

    def test_hour(self):
        def ans(c):
            return lambda i, again: tagged(i, ("compat/peer", "match"), ("gql/node", c))
        with Hour(300, ans("node-diff"), compare=self.CONF) as rep:
            self.assertEqual(rep["v2"]["status"], "FAIL")
        with Hour(300, ans("match"), compare=self.CONF) as rep:
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"])
            self.assertEqual(rep["v2"]["families"]["node"]["compared"], 300)
        for c in ("node-unreachable", "node-unprovable"):
            with Hour(300, ans(c), compare=self.CONF) as rep:
                n = rep["v2"]["families"]["node"]
                self.assertEqual((n["attempted"], n["compared"]), (300, 0), c)
                self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE", c)
                self.assertIn("floor-node", codes(rep), c)


class StockVsNodeNeverCountsTowardOurs(unittest.TestCase):
    """M1 (review case): 300 `cwd/node` matches with ours never compared must not pass."""

    def test_stock_vs_node_and_stock_vs_native(self):
        for pair in ("cwd/node", "cwd/native", "oracle/nl", "kt/bal"):
            probe = (lambda cmd, pair=pair: "".join(json.dumps(probe_line(i % 20, 1000 + i, (pair, "match"))) + "\n"
                                                    for i in range(20)))
            with Hour(300, lambda i, again, pair=pair: tagged(i, (pair, "match")), probe=probe,
                      golden=lambda cmd: golden_out()) as rep:
                self.assertNotEqual(rep["v2"]["status"], "PASS", (pair, rep["v2"]))
                fam = rep["v2"]["families"]
                self.assertEqual((fam["node"]["compared"], fam["internal"]["compared"]), (0, 0), pair)
                self.assertEqual(rep["v2"]["total"]["compared"], 0, pair)
                self.assertIn("unattributed", codes(rep), pair)
        # With ours compared too, the stock-vs-node pair adds nothing: its outcomes are
        # unattributed, so the hour stays INCONCLUSIVE.
        with Hour(300, all_good(("cwd/node", "match"))) as rep:
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE")
            self.assertIn("unattributed", codes(rep))


class ReplicaPeerUnavailable(unittest.TestCase):
    """M2: a replica peer that does not answer (REST `b-error`/`oracle-fault`, GraphQL
    `peer-error`) is `peer-error`, counted by the peer-unavailable gate."""

    def test_outcome_class(self):
        for pair in ("compat/peer", "gql/gpeer"):
            for cls in ("b-error", "oracle-fault", "peer-error"):
                self.assertEqual(H.v2_outcome_class({"pair": pair, "class": cls}, ROLES), "peer-error",
                                 (pair, cls))
            self.assertEqual(H.v2_outcome_class({"pair": pair, "class": "a-error"}, ROLES), "ours-error")
        for pair in ("compat/node", "gql/native", "bal/nl"):
            self.assertEqual(H.v2_outcome_class({"pair": pair, "class": "b-error"}, ROLES), "not-compared")

    def test_rest_and_graphql_peer_down_is_inconclusive(self):
        for pair, other, cls in (("compat/peer", "compat/node", "b-error"),
                                 ("compat/peer", "compat/node", "oracle-fault"),
                                 ("gql/gpeer", "gql/nl", "peer-error"),
                                 ("gql/gpeer", "gql/nl", "b-error")):
            def ans(k, pair=pair, other=other, cls=cls):
                return lambda i, again: tagged(i, (pair, cls if i < k else "match"), (other, "match"))
            with Hour(250, ans(25)) as rep:   # 25 of 250: 10%
                d = rep["v2"]["families"]["differential"]
                self.assertEqual(d["peer_error"], 25, (pair, cls))
                self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE", (pair, cls))
                self.assertEqual(codes(rep), {"peer-unavailable"}, (pair, cls))
            with Hour(250, ans(24)) as rep:   # under 10%
                self.assertEqual(rep["v2"]["status"], "PASS", (pair, cls, rep["v2"]["reasons"]))


class V2Outcomes(unittest.TestCase):
    """Each v2 outcome, through the whole hourly run (fake kda-compare, follow checks clean)."""

    def test_stock_pairs_are_ignored_and_a_clean_hour_passes(self):
        with Hour(250, all_good(("compat/cwd", "diff"), ("compat/kt", "b-error"))) as rep:
            self.assertEqual(rep["status"], "FAIL", "v1 still fails on the stock difference")
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])
            self.assertEqual(rep["v2"]["classes"], {"equal": 250})
            self.assertEqual(rep["v2"]["families"]["differential"]["compared"], 250)
            self.assertEqual(rep["v2"]["families"]["node"]["compared"], 250)
            pf = rep["v2"]["families"]["probe"]
            self.assertEqual((pf["implemented"], pf["attempted"], pf["compared"], pf["queries"]), (True, 20, 20, 200))
            gf = rep["v2"]["families"]["golden"]
            self.assertEqual((gf["implemented"], gf["attempted"], gf["compared"]), (True, 60, 60))
            self.assertIn("v2=PASS unexplained=0", H.summary_text(rep))

    def test_each_referee_or_replica_difference_fails(self):
        for cls in ("host-divergence:a", "host-divergence:peer", "node-undecided", "replica-both-fault",
                    "replica-diff", "replica-tip-unsettled", "peer-not-our-build", "diff"):
            def ans(i, again, cls=cls):
                return tagged(i, ("compat/peer", cls if i == 7 else "match"), ("compat/node", "match"))
            with Hour(250, ans) as rep:
                self.assertEqual(rep["v2"]["status"], "FAIL", cls)
                self.assertEqual(rep["v2"]["classes"].get("unexplained"), 1, cls)
                self.assertIn("unexplained", codes(rep), cls)
        for pair in ("compat/node", "gql/native", "bal/nl", "gql/gpeer"):
            def ans(i, again, pair=pair):
                return tagged(i, ("compat/peer", "match"), ("compat/node", "match"),
                              (pair, "diff" if i == 3 else "match"))
            with Hour(250, ans) as rep:
                self.assertEqual(rep["v2"]["status"], "FAIL", pair)

    def test_config_errors_fail(self):
        for cls in ("replica-identity-unread", "replica-same-instance"):
            def ans(i, again, cls=cls):
                return tagged(i, ("compat/peer", cls if i == 0 else "match"), ("compat/node", "match"))
            with Hour(250, ans) as rep:
                self.assertEqual(rep["v2"]["status"], "FAIL", cls)
                self.assertIn("config-error", codes(rep))

    def test_ours_failing_on_a_stock_pair_still_fails(self):
        def ans(i, again):
            return tagged(i, ("compat/peer", "match"), ("compat/node", "match"),
                          ("compat/cwd", "a-error" if i == 0 else "match"))
        with Hour(250, ans) as rep:
            self.assertEqual(rep["v2"]["status"], "FAIL")
            self.assertIn("ours-error", codes(rep))

    def test_ours_throttled_is_its_own_class_not_ours_error(self):
        # kda-compare's `a-throttled`: ours' per-client Pact throttle still on after the
        # retries. Not compared and not a pass of the request, never ours-error; counted on
        # the summary line. On a stock pair it stays visible too.
        # Transient: throttled on the first pass only (the re-check answers), so it stays
        # throttled, and two items are under the cover cap.
        def ans(i, again):
            return tagged(i, ("compat/peer", "match"),
                          ("compat/node", "a-throttled" if i == 0 and not again else "match"),
                          ("compat/cwd", "a-throttled" if i == 1 and not again else "match"))
        with Hour(250, ans) as rep:
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])
            self.assertEqual(rep["status"], "PASS", rep.get("reasons"))
            self.assertEqual(rep["v2"]["classes"].get("throttled"), 2, rep["v2"]["classes"])
            self.assertNotIn("ours-error", rep["v2"]["classes"])
            self.assertNotIn("ours-error", codes(rep))
            self.assertIn(" throttled=2 ", H.v2_line(rep))
        self.assertEqual(H.outcome_class({"class": "a-throttled"}), "throttled")
        self.assertNotIn("throttled", H.COMPARED)
        self.assertNotIn("throttled", H.V2_COMPARED)
        # A difference elsewhere in the item still wins.
        line = tagged(0, ("compat/peer", "replica-diff"), ("compat/node", "a-throttled"))
        self.assertEqual(H.v2_item_class(line, ROLES), "unexplained")
        line = tagged(0, ("compat/peer", "match"), ("compat/node", "a-throttled"))
        self.assertEqual(H.v2_item_class(line, ROLES), "throttled")
        self.assertEqual(H.item_class(line), "throttled")

    def test_ours_node_read_incomplete_takes_the_throttled_recheck_path(self):
        # kda-compare's `a-node-incomplete`: ours still flagged nodeReadIncomplete on the last
        # round, data equal to the peer's. Not a pass and asked again, but never ours-error,
        # even when still flagged on the re-check: it stays throttled for the cover gate.
        self.assertEqual(H.outcome_class({"class": "a-node-incomplete"}), "throttled")
        line = tagged(0, ("compat/peer", "match"), ("compat/node", "a-node-incomplete"))
        self.assertTrue(H.has_throttled(line))
        self.assertEqual(H.v2_item_class(line, ROLES), "throttled")

        def transient(i, again):
            return tagged(i, ("compat/peer", "match"),
                          ("compat/node", "a-node-incomplete" if i == 0 and not again else "match"))
        with Hour(250, transient) as rep:
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])
            self.assertNotIn("ours-error", rep["v2"]["classes"])

        def persistent(i, again):
            return tagged(i, ("compat/peer", "match"),
                          ("compat/node", "a-node-incomplete" if i == 0 else "match"))
        with Hour(250, persistent) as rep:
            self.assertEqual(rep["status"], "PASS", rep.get("reasons"))
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])
            self.assertNotIn("ours-error", rep["v2"]["classes"])
            self.assertNotIn("ours-error", rep["replay"]["classes"])
            self.assertEqual(rep["v2"]["classes"].get("throttled"), 1, rep["v2"]["classes"])

        def many(i, again):
            return tagged(i, ("compat/peer", "match"),
                          ("compat/node", "a-node-incomplete" if i < 8 else "match"))
        with Hour(250, many) as rep:
            # Still counted by the cover gate: 8 > max(5, 2% of 258).
            self.assertEqual(rep["status"], "INCONCLUSIVE", rep.get("reasons"))
            self.assertNotIn("ours-error", rep["v2"]["classes"])

    def test_search_gate_refusal_is_throttled_never_ours_error(self):
        # kda-compare's `a-search-busy`: ours' search gate refused the replayed search (503
        # "too many searches in flight", 429, 504 with their exact bodies). Load shedding, not
        # a fault: throttled, asked again, and never ours-error, even still refused on the
        # re-check. Any other 5xx of ours (`a-error`) still FAILs.
        self.assertEqual(H.outcome_class({"class": "a-search-busy"}), "throttled")
        line = tagged(0, ("compat/peer", "a-search-busy"), ("compat/node", "a-search-busy"))
        self.assertTrue(H.has_throttled(line))
        self.assertFalse(H.has_own_throttle(line))
        self.assertEqual(H.v2_item_class(line, ROLES), "throttled")
        self.assertEqual(H.item_class(line), "throttled")
        self.assertEqual(H.throttle_words({"a-search-busy": 2}), "search-busy")

        def busy(i, again):
            c = "a-search-busy" if i == 0 else "match"
            return tagged(i, ("compat/peer", c), ("compat/node", c))
        with Hour(250, busy) as rep:
            self.assertEqual(rep["status"], "PASS", rep.get("reasons"))
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])
            self.assertNotIn("ours-error", rep["replay"]["classes"])
            self.assertNotIn("ours-error", rep["v2"]["classes"])
            self.assertEqual(rep["v2"]["classes"].get("throttled"), 1, rep["v2"]["classes"])

        def real_5xx(i, again):
            c = "a-error" if i == 0 else "match"
            return tagged(i, ("compat/peer", c), ("compat/node", c))
        with Hour(250, real_5xx) as rep:
            self.assertEqual(rep["status"], "FAIL", rep.get("reasons"))
            self.assertEqual(rep["v2"]["status"], "FAIL", rep["v2"]["reasons"])
            self.assertIn("ours-error", codes(rep))

    @staticmethod
    def refused(i, *pairs):
        """A verdict line whose `pairs` all hold kda-compare's complexity refusal hit."""
        line = tagged(i, *((p, "allowlisted") for p in pairs))
        for o in line["outcomes"]:
            o["allowlist"] = ["graphql-stock-complexity-refusal"]
        return line

    def test_a_refusal_as_stock_passes_but_is_not_compared(self):
        line = self.refused(0, "gql/gpeer", "gql/oracle")
        self.assertEqual(H.item_class(line), "refused-as-stock")
        self.assertEqual(H.v2_item_class(line, ROLES), "refused-as-stock")
        self.assertNotIn("refused-as-stock", H.COMPARED)
        self.assertNotIn("refused-as-stock", H.V2_COMPARED)
        # Another allowlist id, alone or beside it, is an allowlisted compare as before.
        for ids in ([], ["x"], ["graphql-stock-complexity-refusal", "x"]):
            self.assertEqual(H.outcome_class({"class": "allowlisted", "allowlist": ids}), "allowlisted")
        # The id explains only the allowlisted class.
        for cls, want in (("a-error", "ours-error"), ("diff", "unexplained")):
            o = {"class": cls, "allowlist": ["graphql-stock-complexity-refusal"]}
            self.assertEqual(H.outcome_class(o), want)
        # It never hides another pair's failure, nor clears a difference on the re-check.
        for cls, want in (("a-error", "ours-error"), ("node-undecided", "unexplained")):
            worse = self.refused(0, "gql/gpeer")
            worse["outcomes"] += tagged(0, ("gql/nl", cls))["outcomes"]
            self.assertEqual(H.item_class(worse), want)
            self.assertEqual(H.v2_item_class(worse, ROLES), want)
        first = tagged(0, ("gql/gpeer", "node-undecided"))
        self.assertFalse(H.recheck_clears(first, self.refused(0, "gql/gpeer")))

        def two(i, again):
            if i < 2:
                return self.refused(i, "gql/gpeer")
            return tagged(i, ("gql/gpeer", "match"), ("gql/nl", "match"))
        with Hour(250, two) as rep:
            self.assertEqual(rep["status"], "PASS", rep.get("reasons"))
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])
            self.assertEqual(rep["replay"]["classes"].get("refused-as-stock"), 2)
            self.assertEqual(rep["v2"]["classes"].get("refused-as-stock"), 2)
            d = rep["v2"]["families"]["differential"]
            self.assertEqual((d["attempted"], d["compared"]), (250, 248))
            fam = rep["v2"]["families"]
            self.assertEqual(rep["v2"]["total"]["compared"],
                             248 + fam["probe"]["compared"] + fam["golden"]["compared"])
            self.assertEqual((rep["coverage"]["compared"], rep["coverage"]["not_compared"]), (248, 2))
            self.assertIn("refused-as-stock=2", H.summary_text(rep))

    def test_an_hour_of_refusals_never_passes(self):
        def ans(i, again):
            return self.refused(i, "gql/gpeer")
        with Hour(250, ans) as rep:
            self.assertEqual(rep["status"], "INCONCLUSIVE", rep.get("reasons"))
            self.assertIn("refused-as-stock 250", " ".join(rep["reasons"]))
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE", rep["v2"]["reasons"])
            self.assertIn("floor-differential", codes(rep))

    @staticmethod
    def over_cap(i, *pairs):
        """A verdict line whose `pairs` all hold kda-compare's response cap refusal hit."""
        line = tagged(i, *((p, "allowlisted") for p in pairs))
        for o in line["outcomes"]:
            o["allowlist"] = ["search-response-cap-refusal"]
        return line

    def test_a_confirmed_response_cap_refusal_passes_visibly(self):
        # Live 2026-12-25 hour 21Z: `/txs/search` answered 503 over ours' 8 MB cap. The class
        # and the hour's own 503 lines both failed the hour.
        line = self.over_cap(0, "compat/peer", "compat/node")
        self.assertEqual(H.item_class(line), "refused-over-cap")
        self.assertEqual(H.v2_item_class(line, ROLES), "refused-over-cap")
        self.assertNotIn("refused-over-cap", H.COMPARED)
        self.assertNotIn("refused-over-cap", H.V2_COMPARED)
        for cls in ("a-error", "diff"):
            o = {"class": cls, "allowlist": ["search-response-cap-refusal"]}
            self.assertIn(H.outcome_class(o), ("ours-error", "unexplained"))
        first = tagged(0, ("compat/peer", "node-undecided"))
        self.assertFalse(H.recheck_clears(first, self.over_cap(0, "compat/peer")))
        self.assertIn("refused-over-cap", H.V2_ORDER)

        path = "/txs/search?search=k00250"
        lines = [dict(rest(path, "/txs/search"), status=503, ms=250.0) for _ in range(3)]

        def ans(i, again):
            if i == 250:
                return self.over_cap(i, "compat/peer", "compat/node")
            return tagged(i, ("compat/peer", "match"), ("compat/node", "match"))
        with Hour(250, ans, extra=lines) as rep:
            self.assertEqual(rep["status"], "PASS", rep.get("reasons"))
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])
            self.assertEqual(rep["replay"]["classes"].get("refused-over-cap"), 1)
            self.assertEqual(rep["v2"]["classes"].get("refused-over-cap"), 1)
            s = rep["served"]["compat /txs/search"]
            self.assertEqual((s["5xx"], s["refused_over_cap"]), (3, 3), "still counted, visibly")
            self.assertIn("refused-over-cap=1", H.summary_text(rep))

    def test_other_served_5xx_still_fail_beside_a_cap_refusal(self):
        path = "/txs/search?search=k00250"
        other = "/txs/search?search=k00251"

        def ans(i, again):
            if i == 250:
                return self.over_cap(i, "compat/peer", "compat/node")
            return tagged(i, ("compat/peer", "match"), ("compat/node", "match"))

        def line(p, status):
            return dict(rest(p, "/txs/search"), status=status, ms=250.0)
        for extra in (
                # Another request's 503s; the same request's other 5xx.
                [line(path, 503)] + [line(other, 503)] * 2,
                [line(path, 503)] + [line(path, 500)] * 2,
        ):
            with Hour(250, ans, extra=extra) as rep:
                self.assertEqual(rep["status"], "FAIL")
                self.assertIn("5xx", codes(rep))
                self.assertIn("compat /txs/search: 2 of 3 answers 5xx", " ".join(rep["reasons"]))

        # One pair not confirming the refusal: ours-error, and its 503s count.
        def half(i, again):
            if i == 250:
                line = self.over_cap(i, "compat/node")
                line["outcomes"] += tagged(i, ("compat/peer", "a-error"))["outcomes"]
                return line
            return tagged(i, ("compat/peer", "match"), ("compat/node", "match"))
        with Hour(250, half, extra=[line(path, 503)] * 2) as rep:
            self.assertEqual(rep["status"], "FAIL")
            self.assertTrue({"5xx", "ours-error"} <= set(codes(rep)))

    def test_a_limiter_503_of_a_confirmed_request_still_counts(self):
        # The review's case: one confirmed cap refusal, and 40 lines of the same request that
        # ours' limiters refused. Also 503s the log cannot tie to a built 8 MB answer.
        path = "/txs/search?search=k00250"

        def ans(i, again):
            if i == 250:
                return self.over_cap(i, "compat/peer", "compat/node")
            return tagged(i, ("compat/peer", "match"), ("compat/node", "match"))
        cap = dict(rest(path, "/txs/search"), status=503, ms=250.0)
        for why in ({"reject": "in_flight"}, {"reject": "search_global"}, {"reject": "a_new_limiter"},
                    {"ms": 0.4}, {"ms": 0}):
            with Hour(250, ans, extra=[cap] + [dict(cap, **why)] * 40) as rep:
                self.assertEqual(rep["status"], "FAIL", why)
                self.assertIn("5xx", codes(rep), why)
                self.assertEqual(rep["served"]["compat /txs/search"]["refused_over_cap"], 1, why)
                self.assertIn("compat /txs/search: 40 of 41 answers 5xx", " ".join(rep["reasons"]))

    def test_replica_identity_unread_is_split_by_side(self):
        # Ours' tip unread (its own read cut during a storage stall) is not compared, never
        # timing (timing counts as compared); the peer's is peer-error (v1: not compared);
        # neither FAILs the hour. The old class, and the same instance, stay config errors
        # (test_config_errors_fail).
        ours = tagged(0, ("gql/gpeer", "replica-identity-unread-ours"))
        self.assertEqual(H.outcome_class({"class": "replica-identity-unread-ours"}), "not-compared")
        self.assertEqual(H.item_class(ours), "not-compared")
        self.assertEqual(H.v2_item_class(ours, ROLES), "not-compared")
        peer = tagged(0, ("gql/gpeer", "replica-identity-unread-peer"))
        self.assertEqual(H.item_class(peer), "not-compared")
        self.assertEqual(H.v2_item_class(peer, ROLES), "peer-error")
        self.assertEqual(H.item_class(tagged(0, ("gql/gpeer", "replica-identity-unread"))),
                         "config-error")
        for cls in ("replica-identity-unread-ours", "replica-identity-unread-peer"):
            def ans(i, again, cls=cls):
                return tagged(i, ("compat/peer", cls if i == 0 else "match"), ("compat/node", "match"))
            with Hour(250, ans) as rep:
                self.assertEqual(rep["status"], "PASS", (cls, rep.get("reasons")))
                self.assertEqual(rep["v2"]["status"], "PASS", (cls, rep["v2"]["reasons"]))
                self.assertNotIn("config-error", rep["v2"]["classes"], cls)

    def test_many_ours_unread_tips_are_not_compared_and_never_pass(self):
        # A lasting fault of ours' tip read (a 200 with another error, a dropped
        # `lastBlockHeight`, a 4xx from a moved route) gives every replica item
        # `replica-identity-unread-ours`. Counted as compared, the hour would pass with no
        # replica comparison at all; not compared, it misses the differential floor.
        def ans(i, again):
            return tagged(i, ("gql/gpeer", "replica-identity-unread-ours"), ("compat/node", "match"))
        with Hour(250, ans) as rep:
            self.assertEqual(rep["v2"]["families"]["differential"]["compared"], 0)
            self.assertNotIn("timing", rep["v2"]["classes"])
            self.assertNotIn("timing", rep["replay"]["classes"])
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE", rep["v2"]["reasons"])
            self.assertIn("floor-differential", codes(rep))
            self.assertNotIn("config-error", rep["v2"]["classes"])
            self.assertNotIn("ours-error", rep["v2"]["classes"])
            # v1 has no replica floor: the node pair compared each item, as with a peer down.
            self.assertEqual(rep["status"], "PASS", rep.get("reasons"))
        # The replica pair the only comparison: v1 misses its compared floor too.
        def only(i, again):
            return tagged(i, ("gql/gpeer", "replica-identity-unread-ours"))
        with Hour(250, only) as rep:
            self.assertEqual(rep["replay"]["classes"].get("not-compared"), 250, rep["replay"]["classes"])
            self.assertEqual(rep["status"], "INCONCLUSIVE", rep.get("reasons"))
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE", rep["v2"]["reasons"])
        # A single one only costs that item's replica comparison.
        def one(i, again):
            return tagged(i, ("gql/gpeer", "replica-identity-unread-ours" if i == 0 else "match"),
                          ("compat/node", "match"))
        with Hour(250, one) as rep:
            self.assertEqual(rep["status"], "PASS", rep.get("reasons"))
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])
            self.assertEqual(rep["v2"]["families"]["differential"]["compared"], 249)

    def test_many_search_gate_refusals_are_inconclusive_never_ours_error(self):
        # Ours' search gate refusing many replayed searches on both passes: load shedding,
        # never ours-error, but too much of the hour went uncompared to PASS.
        def ans(i, again):
            c = "a-search-busy" if i < 8 else "match"
            return tagged(i, ("compat/peer", c), ("compat/node", c))
        with Hour(250, ans) as rep:
            self.assertEqual(rep["v2"]["classes"].get("throttled"), 8, rep["v2"]["classes"])
            self.assertNotIn("ours-error", rep["v2"]["classes"])
            self.assertNotIn("ours-error", rep["replay"]["classes"])
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE", rep["v2"]["reasons"])
            self.assertEqual(codes(rep), {"throttle-cover"})
            self.assertEqual(rep["status"], "INCONCLUSIVE", rep.get("reasons"))

    def test_own_throttle_on_both_passes_is_still_ours_error(self):
        def throttled(i, again):
            return tagged(i, ("compat/peer", "match"),
                          ("compat/node", "a-throttled" if i == 0 else "match"))
        with Hour(250, throttled) as rep:
            self.assertEqual(rep["status"], "FAIL", rep.get("reasons"))
            self.assertEqual(rep["v2"]["classes"].get("ours-error"), 1, rep["v2"]["classes"])

        def mixed(i, again):
            # Node read incomplete first, then ours' own throttle on the re-check: not the same
            # throttle twice, so not ours-error; the item stays throttled.
            c = ("a-throttled" if again else "a-node-incomplete") if i == 0 else "match"
            return tagged(i, ("compat/peer", "match"), ("compat/node", c))
        with Hour(250, mixed) as rep:
            self.assertNotIn("ours-error", rep["v2"]["classes"])

    def test_reasons_name_the_cause_of_a_throttle_cover_gate(self):
        # The same gate, the same verdicts: only the words follow the class the items ended with.
        # No cause known (or `a-throttled`) reads as a throttle, as before.
        self.assertEqual(H.throttle_words(None), "throttled")
        self.assertEqual(H.throttle_words({"a-throttled": 2}), "throttled")
        self.assertEqual(H.throttle_words({"a-node-incomplete": 2}), "node-read-incomplete")
        self.assertEqual(H.throttle_words({"a-throttled": 1, "a-node-incomplete": 1}),
                         "node-read-incomplete or throttled")
        classes = {"throttled": 8, "equal": 250}
        self.assertIn("8 of 258 sampled items throttled by ours after retries, cap 6",
                      H.throttle_cover(classes, {}, 258) or "")
        why = H.throttle_cover(classes, {}, 258, {"a-node-incomplete": 8})
        self.assertIn("8 of 258 sampled items answered by ours with the node read still incomplete "
                      "after retries, cap 6", why or "")
        self.assertNotIn("throttled", why)
        why = H.throttle_cover({"throttled": 2}, {"compat:/txs/events": {"throttled": 2}}, 2,
                               {"a-node-incomplete": 2})
        self.assertIn("every sampled item node-read-incomplete on compat:/txs/events", why or "")

        def ans(i, again):
            return tagged(i, ("compat/peer", "match"),
                          ("compat/node", "a-node-incomplete" if i < 2 and not again else "match"))
        with Hour(250, ans, cut_again={0, 1}) as rep:
            self.assertEqual(rep["replay"]["throttle_causes"], {"a-node-incomplete": 2})
            self.assertEqual(rep["status"], "INCONCLUSIVE", rep.get("reasons"))
            self.assertTrue(any("2 node-read-incomplete item(s) not re-checked" in r for r in rep["reasons"]),
                            rep["reasons"])

    def test_ours_still_throttled_on_the_recheck_is_ours_error(self):
        # A bucket that never refills (or a rate key every client shares, or a burst below a
        # full request): ours still throttled ~30 s later on the re-check is a real fault.
        def ans(i, again):
            return tagged(i, ("compat/peer", "match"),
                          ("compat/node", "a-throttled" if i == 0 else "match"))
        with Hour(250, ans) as rep:
            self.assertEqual(rep["v2"]["status"], "FAIL")
            self.assertIn("ours-error", codes(rep))
            self.assertEqual(rep["v2"]["classes"].get("ours-error"), 1, rep["v2"]["classes"])
            self.assertNotIn("throttled", rep["v2"]["classes"])
            self.assertEqual(rep["status"], "FAIL")
            self.assertEqual(rep["replay"]["classes"].get("ours-error"), 1)

    def test_throttled_then_a_difference_on_the_recheck_fails(self):
        # The re-check is the only comparison a throttled item got: its difference is never
        # dropped as throttled, in v1 or v2, and the example comes from the re-check.
        def ans(i, again):
            if i != 0:
                return tagged(i, ("compat/peer", "match"), ("compat/node", "match"))
            if not again:
                return tagged(i, ("compat/peer", "match"), ("compat/node", "a-throttled"))
            line = tagged(i, ("compat/peer", "match"), ("compat/node", "diff"))
            line["outcomes"][1]["record"] = {"diff": [{"path": "/result/height", "kind": "value"}]}
            return line
        with Hour(250, ans) as rep:
            self.assertEqual(rep["status"], "FAIL", rep.get("reasons"))
            self.assertEqual(rep["replay"]["classes"].get("unexplained"), 1, rep["replay"]["classes"])
            self.assertNotIn("throttled", rep["replay"]["classes"])
            self.assertEqual(rep["v2"]["status"], "FAIL")
            self.assertEqual(rep["v2"]["classes"].get("unexplained"), 1, rep["v2"]["classes"])
            self.assertNotIn("throttled", rep["v2"]["classes"])
            ex = rep["replay"]["examples"]
            self.assertEqual(len(ex), 1)
            self.assertIn("/result/height value", ex[0]["signature"])
        # On a stock pair: v1 takes the difference, v2 ignores the stock pair (stays throttled).
        def ans2(i, again):
            cwd = "match" if i != 0 else "diff" if again else "a-throttled"
            return tagged(i, ("compat/peer", "match"), ("compat/node", "match"), ("compat/cwd", cwd))
        with Hour(250, ans2) as rep:
            self.assertEqual(rep["status"], "FAIL")
            self.assertEqual(rep["replay"]["classes"].get("unexplained"), 1, rep["replay"]["classes"])
            self.assertEqual(rep["v2"]["classes"].get("throttled"), 1, rep["v2"]["classes"])

    def test_throttled_then_a_config_error_on_the_recheck_fails(self):
        # The worse re-check class wins, as for an unexplained one: a replica peer that cannot
        # be told apart from ours, seen only on the re-check, is the item's class in v1 and in
        # v2, never `throttled`.
        def ans(i, again):
            if i != 0:
                return tagged(i, ("compat/peer", "match"), ("compat/node", "match"))
            if not again:
                return tagged(i, ("compat/peer", "match"), ("compat/node", "a-throttled"))
            return tagged(i, ("compat/peer", "replica-same-instance"), ("compat/node", "match"))
        with Hour(250, ans) as rep:
            self.assertEqual(rep["status"], "FAIL", rep.get("reasons"))
            self.assertEqual(rep["replay"]["classes"].get("config-error"), 1, rep["replay"]["classes"])
            self.assertNotIn("throttled", rep["replay"]["classes"])
            self.assertNotIn("ours-error", rep["replay"]["classes"])
            self.assertEqual(rep["v2"]["status"], "FAIL", rep["v2"]["reasons"])
            self.assertEqual(rep["v2"]["classes"].get("config-error"), 1, rep["v2"]["classes"])
            self.assertNotIn("throttled", rep["v2"]["classes"])
            self.assertNotIn("ours-error", rep["v2"]["classes"])
            self.assertIn("config-error", codes(rep))
            self.assertNotIn("throttle-cover", codes(rep))

    def test_throttled_then_an_unattributed_outcome_on_the_recheck_is_inconclusive_in_v2(self):
        # v2 only: an outcome of a pair with no role, seen only on the re-check, ranks above
        # throttled, so the item is unattributed (INCONCLUSIVE), not a clean throttled item.
        # v1 reads no role: the re-check there is equal, so the item stays throttled and passes.
        def ans(i, again):
            if i != 0:
                return tagged(i, ("compat/peer", "match"), ("compat/node", "match"))
            if not again:
                return tagged(i, ("compat/peer", "match"), ("compat/node", "a-throttled"))
            return tagged(i, ("compat/peer", "match"), ("compat/node", "match"), ("cwd/node", "match"))
        with Hour(250, ans) as rep:
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE", rep["v2"]["reasons"])
            self.assertEqual(rep["v2"]["classes"].get("unattributed"), 1, rep["v2"]["classes"])
            self.assertNotIn("throttled", rep["v2"]["classes"])
            self.assertEqual(codes(rep), {"unattributed"})
            self.assertEqual(rep["replay"]["classes"].get("throttled"), 1, rep["replay"]["classes"])
            self.assertEqual(rep["status"], "PASS", rep.get("reasons"))

    def test_throttled_items_the_deadline_kept_from_the_recheck_never_pass(self):
        # Under the cover cap and above the floors, but never asked again: a limiter that never
        # refills looks the same. v1 is INCONCLUSIVE like v2 (`deadline`).
        def ans(i, again):
            return tagged(i, ("compat/peer", "match"), ("compat/node", "a-throttled" if i < 2 else "match"))
        with Hour(250, ans, cut_again={0, 1}) as rep:
            self.assertTrue(rep["replay"]["deadline_hit"])
            self.assertEqual(rep["replay"]["classes"].get("throttled"), 2, rep["replay"]["classes"])
            self.assertEqual(rep["replay"]["throttled_unchecked"], 2)
            self.assertEqual(rep["status"], "INCONCLUSIVE", rep.get("reasons"))
            self.assertTrue(any("2 throttled item(s) not re-checked" in r for r in rep["reasons"]), rep["reasons"])
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE")
            self.assertIn("deadline", codes(rep))
        # Re-checked one of the two: only the other counts.
        with Hour(250, ans, cut_again={1}) as rep:
            self.assertEqual(rep["replay"]["throttled_unchecked"], 1)
            self.assertEqual(rep["replay"]["classes"].get("ours-error"), 1)
            self.assertEqual(rep["status"], "FAIL")

    def test_many_throttled_items_are_inconclusive(self):
        # Transient each time, but more than the cap: too much of the hour went uncompared.
        def ans(i, again):
            return tagged(i, ("compat/peer", "match"),
                          ("compat/node", "a-throttled" if i < 6 and not again else "match"))
        with Hour(250, ans) as rep:
            self.assertEqual(rep["v2"]["classes"].get("throttled"), 6)
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE", rep["v2"]["reasons"])
            self.assertEqual(codes(rep), {"throttle-cover"})
            self.assertEqual(rep["status"], "INCONCLUSIVE")
        self.assertIn("throttle-cover", H.V2_INCONCLUSIVE_CODES)

    def test_a_route_with_every_item_throttled_is_inconclusive(self):
        # One route wholly throttled (transiently, under the cap) while the global floors pass.
        extra = [rest("/txs/events?search=k%05d" % (900 + i), "/txs/events") for i in range(3)]

        def ans(i, again):
            return tagged(i, ("compat/peer", "match"),
                          ("compat/node", "a-throttled" if i >= 900 and not again else "match"))
        with Hour(250, ans, extra=extra) as rep:
            self.assertEqual(rep["v2"]["classes"].get("throttled"), 3, rep["v2"]["classes"])
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE", rep["v2"]["reasons"])
            self.assertEqual(codes(rep), {"throttle-cover"})
            self.assertTrue(any("every sampled item throttled on" in r and "/txs/events" in r
                                for r in rep["v2"]["reasons"]), rep["v2"]["reasons"])
            self.assertEqual(rep["status"], "INCONCLUSIVE")
        # Items not compared for another reason do not hide a wholly throttled route.
        for other in ("not-compared", "ignored"):
            why = H.throttle_cover({"throttled": 2, other: 3, "equal": 250},
                                   {"compat:/txs/events": {"throttled": 2, other: 3}}, 255)
            self.assertIn("every sampled item throttled on compat:/txs/events", why or "", other)
        # A route with one item compared is not wholly throttled.
        self.assertIsNone(H.throttle_cover({"throttled": 3, "equal": 250},
                                           {"compat:/txs/events": {"throttled": 3, "equal": 1}}, 253))

    def test_peer_error_and_lagging_are_counted_and_many_are_inconclusive(self):
        def ans(k_err, k_lag):
            def f(i, again):
                peer = "peer-error" if i < k_err else "peer-lagging" if i < k_err + k_lag else "match"
                return tagged(i, ("compat/peer", peer), ("compat/node", "match"))
            return f
        with Hour(250, ans(10, 14)) as rep:   # 24 of 250: under 10%
            d = rep["v2"]["families"]["differential"]
            self.assertEqual((d["peer_error"], d["peer_lagging"]), (10, 14))
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])
            self.assertIn("peer-error=10 peer-lagging=14", H.v2_line(rep))
        with Hour(250, ans(10, 15)) as rep:   # 25 of 250: 10%
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE")
            self.assertEqual(codes(rep), {"peer-unavailable"})
        with Hour(250, ans(0, 25)) as rep:    # lagging alone
            self.assertEqual(codes(rep), {"peer-unavailable"})

    def test_below_each_floor_is_inconclusive(self):
        # No replica pair at all: differential floor.
        with Hour(250, lambda i, again: tagged(i, ("compat/node", "match"))) as rep:
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE")
            self.assertIn("floor-differential", codes(rep))
        # Replica compared on 149 of 250 (< 150; the rest skipped): differential floor.
        with Hour(250, lambda i, again: dict(tagged(i, ("compat/peer", "match"), ("compat/node", "match")),
                                             skip="x" if i >= 149 else None)) as rep:
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE")
            self.assertIn("floor-differential", codes(rep))
        # The node failing on most items: node floor min(100, 250).
        with Hour(250, lambda i, again: tagged(i, ("compat/peer", "match"),
                                               ("compat/node", "b-error" if i < 151 else "match"))) as rep:
            self.assertEqual(rep["v2"]["families"]["node"]["compared"], 99)
            self.assertEqual(codes(rep), {"floor-node"})
        # A quiet hour: total floor, no acceptance path (150 sampled + 20 probe blocks + 29
        # golden entries = 199; the golden floor is missed too).
        with Hour(150, all_good(), golden=lambda cmd: good_golden(cmd, 29)) as rep:
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE")
            self.assertEqual(codes(rep), {"floor-total", "floor-golden"})
        # The same hour topped up by a full golden slice (150 + 20 + 60) passes.
        with Hour(150, all_good()) as rep:
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])

    def test_unknown_roles_and_unattributed_outcomes_never_pass(self):
        with Hour(250, all_good(), compare=None) as rep:
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE")
            self.assertTrue({"roles", "unattributed"} <= codes(rep), codes(rep))
        with Hour(250, all_good(("compat/odd", "match"))) as rep:
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE")
            self.assertIn("unattributed", codes(rep))
        # A difference on a pair of no known role, or on an untagged line, fails.
        with Hour(250, all_good(("compat/odd", "diff"))) as rep:
            self.assertEqual(rep["v2"]["status"], "FAIL")
        with Hour(250, lambda i, again: untagged(i, "match", "diff" if i == 0 else "match")) as rep:
            self.assertEqual(rep["v2"]["status"], "FAIL")

    def test_deadline_and_dry_run_are_inconclusive(self):
        with Hour(250, all_good(), drop={1, 2}) as rep:
            self.assertEqual(rep["v2"]["classes"].get("not-run"), 2)
            self.assertIn("deadline", codes(rep))
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE")
        with Hour(250, all_good(), dry=True) as rep:
            self.assertEqual(rep["status"], "PASS")
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE")
            self.assertEqual(codes(rep), {"dry-run"})

    def test_recheck_on_the_v2_pairs(self):
        def ans(again_pairs):
            def f(i, again):
                if i != 0:
                    return tagged(i, ("compat/peer", "match"), ("compat/node", "match"))
                if not again:
                    return tagged(i, ("compat/peer", "host-divergence:peer"), ("compat/node", "match"),
                                  ("compat/cwd", "match"))
                return tagged(i, *again_pairs)
            return f
        ok = (("compat/peer", "match"), ("compat/node", "match"), ("compat/cwd", "match"))
        with Hour(250, ans(ok)) as rep:
            self.assertEqual(rep["v2"]["classes"].get("timing"), 1)
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])
        # Stock differing on the re-check does not block the v2 clear (stock is ignored), but
        # v1 keeps it unexplained.
        with Hour(250, ans((("compat/peer", "match"), ("compat/node", "match"), ("compat/cwd", "diff")))) as rep:
            self.assertEqual(rep["v2"]["status"], "PASS")
            self.assertEqual(rep["replay"]["classes"].get("unexplained"), 1)
        for again_pairs, want in (
                ((("compat/peer", "peer-error"), ("compat/node", "match")), "unexplained"),
                ((("compat/peer", "peer-lagging"), ("compat/node", "match")), "unexplained"),
                ((("compat/node", "match"),), "unexplained"),
                ((("compat/peer", "match"), ("compat/node", "diff")), "unexplained"),
                ((("compat/peer", "match"), ("compat/node", "a-error")), "ours-error"),
                ((("compat/peer", "match"), ("compat/node", "match"), ("compat/cwd", "a-error")), "ours-error")):
            with Hour(250, ans(again_pairs)) as rep:
                self.assertEqual(rep["v2"]["status"], "FAIL", again_pairs)
                self.assertEqual(rep["v2"]["classes"].get(want), 1, (again_pairs, rep["v2"]["classes"]))


class V2NeverHidesADifference(unittest.TestCase):
    """Every difference on a v2 pair (or on no known pair) ends FAIL, whatever the re-check
    says, unless the re-check finds that pair and every other v2 pair equal or allowlisted."""

    DIFFS = ("diff", "replica-diff", "host-divergence:a", "host-divergence:peer", "node-undecided",
             "replica-both-fault", "replica-tip-unsettled", "peer-not-our-build", "legacy-cmd",
             "a-class-kda-compare-adds-later")
    ANY = DIFFS + ("match", "allowlisted", "known-gap", "skew", "replica-settled", "b-error", "oracle-fault",
                   "no-oracle", "gen-error", "peer-error", "peer-lagging", "a-error",
                   "replica-identity-unread", "replica-same-instance")
    CLEARS = ("match", "allowlisted")

    def test_exhaustive(self):
        n = 0
        for pair, other in (("compat/peer", "compat/node"), ("compat/node", "compat/peer"),
                            ("gql/native", "gql/gpeer"), ("compat/odd", "compat/node")):
            for d in self.DIFFS:
                first = tagged(0, (pair, d), (other, "match"), ("compat/cwd", "match"))
                self.assertIn(H.v2_final_class(first, ROLES), NOT_PASSING, (pair, d))
                for a, b, s in itertools.product(self.ANY + (None,), self.ANY + (None,),
                                                 ("match", "diff", "b-error", "a-error")):
                    pairs = [(p, c) for p, c in ((pair, a), (other, b), ("compat/cwd", s)) if c]
                    again = tagged(0, *pairs)
                    got = H.v2_final_class(H.with_recheck(first, again, ROLES), ROLES)
                    n += 1
                    key = (pair, d, a, b, s)
                    if a in self.CLEARS and b in self.CLEARS and s != "a-error" and ROLES[pair]:
                        self.assertEqual(got, "timing", key)
                    elif got == "timing":
                        # Safety: a clear needs the pair that differed equal now, no other
                        # pair differing or failing on ours' side.
                        self.assertIn(a, self.CLEARS, key)
                        self.assertNotIn(H.outcome_class({"class": b}) if b else None, FAILING, key)
                        self.assertNotEqual(s, "a-error", key)
                    else:
                        self.assertIn(got, NOT_PASSING, key)
        self.assertGreater(n, 30000)

    def test_untagged_differences_never_pass(self):
        for d in self.DIFFS:
            first = untagged(0, d, "match")
            for a in self.ANY:
                got = H.v2_final_class(H.with_recheck(first, untagged(0, a, "match"), ROLES), ROLES)
                if a in self.CLEARS:
                    # The difference clears, but untagged outcomes have no known pair: the
                    # item stays unattributed (INCONCLUSIVE), never PASS.
                    self.assertEqual(got, "unattributed")
                else:
                    self.assertIn(got, NOT_PASSING, (d, a))

    def test_the_verdict_never_passes_with_any_failing_or_unattributed_class(self):
        fam, tot = H.v2_families([("equal", {"replica": {"equal"}, "node": {"equal"}})] * 300, 300)
        fam["golden"] = H.golden_family({str(i): golden_line(i) for i in range(60)},
                                        {"compat/golden": "golden"})[0]
        base = {"replay": {"classes": {}}, "follow": GOOD_FOLLOW, "served_lag_max": 0, "served": {},
                "lines": 300, "sampled": 300}
        rep = dict(base, v2={"classes": {"equal": 300}, "families": fam, "total": tot, "roles": ROLES})
        self.assertEqual(H.v2_verdict(rep, H.DEFAULTS)[0], "PASS")
        for c in NOT_PASSING:
            r = dict(base, v2=dict(rep["v2"], classes={"equal": 299, c: 1}))
            self.assertNotEqual(H.v2_verdict(r, H.DEFAULTS)[0], "PASS", c)
        for c in FAILING:
            r = dict(base, v2=dict(rep["v2"], classes={"equal": 299, c: 1}))
            self.assertEqual(H.v2_verdict(r, H.DEFAULTS)[0], "FAIL", c)


class V2ClassSpace(unittest.TestCase):
    """m3: a seeded sample of the whole class space (every pair's first pass varied, mixed
    tagged and untagged outcomes, duplicate outcomes, skipped re-checks, empty roles), judged
    by an oracle that reads the hand-written ROLES, while the code reads the roles that
    `pair_roles` derives from COMPARE: a wrong role assignment shows as a miss."""

    ANY = V2NeverHidesADifference.ANY
    PAIRS = sorted(ROLES)
    N = 60000

    def setUp(self):
        self.d = tempfile.TemporaryDirectory()
        p = os.path.join(self.d.name, "c.toml")
        with open(p, "w") as f:
            f.write(COMPARE)
        self.impl_roles = H.pair_roles(p)

    def tearDown(self):
        self.d.cleanup()

    @staticmethod
    def outcome(rng, pair, cls):
        o = {"pair": pair, "class": cls, "allowlist": []}
        if rng.random() < 0.05:
            del o["pair"]                                   # untagged, mixed with tagged ones
        return o

    def case(self, rng):
        k = rng.randint(1, 4)
        pairs = rng.sample(self.PAIRS, k)
        if rng.random() < 0.7:                              # one v2 (or unknown) pair differs
            first = [(pairs[0], rng.choice(V2NeverHidesADifference.DIFFS))]
            pairs = pairs[1:]
        else:
            first = []
        first += [(p, rng.choice(self.ANY)) for p in pairs]
        fo = [self.outcome(rng, p, c) for p, c in first]
        ao = []
        for p, _ in first:
            for _ in range(rng.choice((0, 1, 1, 1, 1, 2))):  # missing, once, or a duplicate
                ao.append(self.outcome(rng, p, rng.choice(self.ANY)))
        if rng.random() < 0.1:
            ao.append(self.outcome(rng, rng.choice(self.PAIRS), rng.choice(self.ANY)))
        f = {"id": "0", "skip": None, "outcomes": fo}
        a = {"id": "0", "skip": "x" if rng.random() < 0.05 else None, "outcomes": ao}
        return f, a

    @staticmethod
    def oracle(first, again, roles, got):
        """Checks the v2 final class `got` of `first` re-checked by `again`."""
        def role(o):
            return roles.get(o["pair"]) if roles and isinstance(o.get("pair"), str) else None

        def cls(o):
            return H.outcome_class(o)
        fo, ao = first["outcomes"], again["outcomes"]
        hard = ("ours-error", "config-error")
        if any(cls(o) in hard for o in fo):
            return got in hard
        bad = [o for o in fo if cls(o) == "unexplained" and role(o) != "stock"]
        if not bad:
            if any(cls(o) in hard for o in ao) and not again.get("skip"):
                return got in hard
            if any(role(o) is None for o in fo):
                return got in NOT_PASSING
            # Nothing differed on ours: the first pass stands (timing only from its own skew).
            return got not in ("unexplained", "unattributed") and (
                got != "timing" or any(cls(o) == "timing" and role(o) in H.V2_ROLES for o in fo))
        clears = ("equal", "allowlisted")
        unknown = any(role(o) is None for o in fo + ao)
        # The re-check v2 reads: every outcome when any is untagged or of no role, else the
        # v2 pairs. It clears when nothing in it differs or fails (its worst class is equal or
        # allowlisted) and every non-stock pair that differed is back, equal or allowlisted;
        # without a tag on every outcome pairs cannot be told apart, so all of it must clear.
        scope = ao if unknown else [o for o in ao if role(o) in H.V2_ROLES]
        worst = next((c for c in H.ORDER if any(cls(o) == c for o in scope)), None)
        tags = all(isinstance(o.get("pair"), str) for o in fo + ao)
        if unknown:   # stock included
            bad = [o for o in fo if cls(o) == "unexplained"]
        cleared = (not again.get("skip") and scope and worst in clears
                   and not any(cls(o) in hard for o in ao)
                   and (all(any(x["pair"] == o["pair"] and cls(x) in clears for x in ao)
                            and all(cls(x) in clears for x in ao if x["pair"] == o["pair"]) for o in bad)
                        if tags else all(cls(o) in clears for o in scope)))
        if not cleared:
            return got in NOT_PASSING
        # n1: an outcome of no known pair keeps the item unattributed, its own cleared
        # difference included.
        if any(role(o) is None for o in fo):
            return got == "unattributed"
        return got == "timing"

    def test_sampled_class_space(self):
        import random
        rng = random.Random(117)
        seen = collections.Counter()
        for n in range(self.N):
            first, again = self.case(rng)
            r = rng.random()
            oracle_roles, impl_roles = (ROLES, self.impl_roles) if r < 0.9 else ({}, {}) if r < 0.95 else (None, None)
            got = H.v2_final_class(H.with_recheck(first, again, impl_roles), impl_roles)
            seen[got] += 1
            self.assertTrue(self.oracle(first, again, oracle_roles, got), (n, first, again, oracle_roles, got))
        # The sample reaches every kind of answer.
        for c in ("timing", "unexplained", "unattributed", "ours-error", "config-error", "equal",
                  "peer-error", "not-compared"):
            self.assertGreater(seen[c], 0, (c, seen))

    def test_the_same_sample_through_run(self):
        import random
        rng = random.Random(1170)
        cases = [self.case(rng) for _ in range(250)]

        def ans(i, again):
            f, a = cases[i]
            return a if again else f
        want = collections.Counter()
        for f, a in cases:
            v = H.with_recheck(f, a, self.impl_roles) if H.item_class(f) == "unexplained" else f
            got = H.v2_final_class(v, self.impl_roles)
            self.assertTrue(self.oracle(f, a, ROLES, got) or H.item_class(f) != "unexplained", (f, a, got))
            want[got] += 1
        with Hour(len(cases), ans) as rep:
            self.assertEqual(rep["sampled"], len(cases))
            self.assertEqual(rep["v2"]["classes"], dict(want))
            self.assertNotEqual(rep["v2"]["status"], "PASS")


class RecheckItemGuard(unittest.TestCase):
    """#116 re-review: the pair that differed is now equal, but another pair now differs or
    answers a-error: never a clear."""

    def test_another_pair_going_bad_on_the_recheck_never_clears(self):
        a = tagged(0, ("compat/cwd", "diff"), ("compat/node", "match"))
        for bad in ("diff", "a-error", "replica-identity-unread", "host-divergence:a"):
            b = tagged(0, ("compat/cwd", "match"), ("compat/node", bad))
            self.assertFalse(H.recheck_clears(a, b), bad)
        self.assertTrue(H.recheck_clears(a, tagged(0, ("compat/cwd", "match"), ("compat/node", "match"))))

    def test_run_gives_unexplained_and_ours_error(self):
        def ans(i, again):
            if not again:
                return tagged(i, ("compat/cwd", "diff"), ("compat/node", "match"))
            return tagged(i, ("compat/cwd", "match"), ("compat/node", "diff" if i == 0 else "a-error"))
        with Hour(2, ans) as rep:
            self.assertEqual(rep["replay"]["classes"], {"unexplained": 1, "ours-error": 1})
            self.assertEqual(rep["status"], "FAIL")


class StockUnconfirmed(unittest.TestCase):
    """Stock failing on the re-check of a difference that was only against stock: v1
    INCONCLUSIVE (`stock-unconfirmed`), never PASS; ours' own error is never softened."""

    def test_rule(self):
        a = tagged(0, ("compat/cwd", "diff"), ("compat/node", "match"))
        for fault in ("b-error", "oracle-fault"):
            self.assertTrue(H.stock_recheck_unconfirmed(
                a, tagged(0, ("compat/cwd", fault), ("compat/node", "match")), ROLES), fault)
        self.assertTrue(H.stock_recheck_unconfirmed(
            tagged(0, ("gql/oracle", "diff")), tagged(0, ("gql/oracle", "oracle-fault")), ROLES))
        no = [
            (a, tagged(0, ("compat/cwd", "b-error"), ("compat/node", "diff"))),          # node differs now
            (a, tagged(0, ("compat/cwd", "b-error"), ("compat/node", "a-error"))),       # ours fails
            (a, tagged(0, ("compat/cwd", "a-error"), ("compat/node", "match"))),         # ours fails
            (a, tagged(0, ("compat/cwd", "diff"), ("compat/node", "match"))),            # still differs
            (a, tagged(0, ("compat/cwd", "b-error"), ("compat/peer", "replica-same-instance"))),
            (a, tagged(0, ("compat/node", "match"))),                                    # pair missing
            (a, tagged(0, ("compat/cwd", "b-error"), ("compat/cwd", "diff"))),           # one of two
            (a, dict(tagged(0, ("compat/cwd", "b-error")), skip="x")),
            (tagged(0, ("compat/cwd", "diff"), ("compat/node", "diff")),                 # node differed too
             tagged(0, ("compat/cwd", "b-error"), ("compat/node", "match"))),
            (tagged(0, ("compat/peer", "diff")), tagged(0, ("compat/peer", "peer-error"))),  # not stock
            (tagged(0, ("compat/odd", "diff")), tagged(0, ("compat/odd", "b-error"))),       # no role
            (tagged(0, ("compat/cwd", "a-error")), tagged(0, ("compat/cwd", "b-error"))),    # was ours-error
            (untagged(0, "diff", "match"), untagged(0, "b-error", "match")),             # untagged
        ]
        for first, again in no:
            self.assertFalse(H.stock_recheck_unconfirmed(first, again, ROLES), (first, again))
        self.assertFalse(H.stock_recheck_unconfirmed(
            a, tagged(0, ("compat/cwd", "b-error"), ("compat/node", "match")), None))

    def test_run_and_verdict(self):
        def ans(i, again):
            if i == 0:
                return tagged(i, ("compat/cwd", "b-error" if again else "diff"), ("compat/node", "match"),
                              ("compat/peer", "match"))
            return tagged(i, ("compat/cwd", "match"), ("compat/node", "match"), ("compat/peer", "match"))
        with Hour(250, ans) as rep:
            self.assertEqual(rep["replay"]["classes"], {"equal": 249, H.UNCONFIRMED: 1})
            self.assertEqual(rep["status"], "INCONCLUSIVE")
            self.assertEqual(len(rep["reasons"]), 1)
            self.assertIn("not re-confirmed", rep["reasons"][0])
            self.assertIn("stock-unconfirmed=1", H.summary_text(rep))
            # m2: it leaves a trace for triage: an example, marked, and its signature (i1: in
            # its own list, not among the unexplained examples).
            self.assertEqual(rep["replay"]["examples"], [])
            ex = rep["replay"]["unconfirmed_examples"]
            self.assertEqual(len(ex), 1)
            route = ex[0]["route"]
            self.assertEqual(ex[0]["class"], H.UNCONFIRMED)
            self.assertTrue(ex[0]["signature"].startswith(route + " :: "), ex[0])
            text = H.summary_text(rep)
            self.assertIn("NEW stock-unconfirmed " + route, text)
            self.assertIn("\n  INC  " + route + " ", text)
            self.assertEqual(rep["v2"]["status"], "PASS")
            # The wrapper never accepts it.
            self.assertEqual(W.decide(rep), (None, "INCONCLUSIVE kept: not only the coverage floor"))

    def test_verdict_with_the_floor_and_with_a_failure(self):
        base = {"replay": {"classes": {"equal": 300, H.UNCONFIRMED: 2}}, "follow": GOOD_FOLLOW,
                "served_lag_max": 0, "served": {}, "lines": 10, "sampled": 302}
        self.assertEqual(H.verdict(base, H.DEFAULTS)[0], "INCONCLUSIVE")
        b = dict(base, replay={"classes": {"equal": 100, H.UNCONFIRMED: 2}}, sampled=102)
        st, why = H.verdict(b, H.DEFAULTS)
        self.assertEqual((st, len(why)), ("INCONCLUSIVE", 2))
        self.assertIn("below the floor", why[0])
        self.assertEqual(W.decide(dict(b, status=st, reasons=why))[0], None)
        b = dict(base, replay={"classes": {"equal": 300, H.UNCONFIRMED: 2, "unexplained": 1}})
        self.assertEqual(H.verdict(b, H.DEFAULTS)[0], "FAIL")


class StockBadCursor(unittest.TestCase):
    """kda-compare's `oracle-fault` (now also stock 400 without data on our cursor) is
    stock-unavailable in v1 and ignored in v2; never equal."""

    def test_classes(self):
        line = tagged(0, ("compat/cwd", "oracle-fault"))
        self.assertEqual(H.item_class(line), "stock-unavailable")
        self.assertEqual(H.v2_item_class(line, ROLES), "ignored")
        line = tagged(0, ("compat/cwd", "oracle-fault"), ("compat/peer", "match"))
        self.assertEqual(H.v2_item_class(line, ROLES), "equal")


if __name__ == "__main__":
    unittest.main()


def unconfirmed_or_real(n_unconfirmed):
    """Items below `n_unconfirmed` are stock-unconfirmed, item `n_unconfirmed` is a real
    unexplained difference on the node pair, the rest equal. All differences share one
    signature (no record)."""
    def ans(i, again):
        if i < n_unconfirmed:
            return tagged(i, ("compat/cwd", "b-error" if again else "diff"), ("compat/node", "match"),
                          ("compat/peer", "match"))
        if i == n_unconfirmed:
            return tagged(i, ("compat/cwd", "match"), ("compat/node", "diff"), ("compat/peer", "match"))
        return tagged(i, ("compat/cwd", "match"), ("compat/node", "match"), ("compat/peer", "match"))
    return ans


class UnconfirmedExamplesApart(unittest.TestCase):
    """i1: stock-unconfirmed examples have their own cap and their own saved signatures."""

    def test_a_burst_never_pushes_out_a_real_example(self):
        with Hour(60, unconfirmed_or_real(30)) as rep:
            self.assertEqual(rep["replay"]["classes"].get(H.UNCONFIRMED), 30)
            real = rep["replay"]["examples"]
            self.assertEqual(len(real), 1)
            self.assertEqual(real[0]["class"], "unexplained")
            self.assertEqual(len(rep["replay"]["unconfirmed_examples"]), H.UNCONFIRMED_EXAMPLES_KEPT)
            text = H.summary_text(rep)
            self.assertIn("\n  NEW " + real[0]["route"] + " ", text)

    def test_their_signatures_never_mark_a_real_one_seen(self):
        # The unconfirmed item comes first and has the same signature as the real one.
        with Hour(5, unconfirmed_or_real(1)) as rep:
            sig = rep["replay"]["examples"][0]["signature"]
            self.assertEqual(rep["replay"]["unconfirmed_examples"][0]["signature"], sig)
            self.assertTrue(rep["replay"]["examples"][0]["new"])
            self.assertTrue(rep["replay"]["unconfirmed_examples"][0]["new"])

    def test_saved_apart(self):
        h = Hour(5, unconfirmed_or_real(1))
        with h:
            with open(os.path.join(h.d.name, "hourly-state.json")) as f:
                state = json.load(f)
            sig = h.rep["replay"]["examples"][0]["signature"]
            self.assertEqual(state["signatures"], [sig])
            self.assertEqual(state["unconfirmed_signatures"], [sig])


class UntaggedClearedStaysUnattributed(unittest.TestCase):
    """n1: an untagged item whose only outcome is a difference that clears is unattributed."""

    def test_rule(self):
        for first, again in [(untagged(0, "diff"), untagged(0, "match")),
                             (tagged(0, ("compat/odd", "diff")), tagged(0, ("compat/odd", "match")))]:
            v = H.with_recheck(first, again, ROLES)
            self.assertTrue(v["recheck_v2_clears"])
            self.assertEqual(H.v2_final_class(v, ROLES), "unattributed")
        # A tagged v2 pair that clears is still timing.
        v = H.with_recheck(tagged(0, ("compat/node", "diff")), tagged(0, ("compat/node", "match")), ROLES)
        self.assertEqual(H.v2_final_class(v, ROLES), "timing")

    def test_hour(self):
        with Hour(250, lambda i, again: untagged(i, "match" if (again or i) else "diff")) as rep:
            self.assertEqual(rep["v2"]["classes"].get("unattributed"), 250)
            self.assertNotIn("timing", rep["v2"]["classes"])


def node_rows_outcome(cls, **rows):
    return {"pair": "compat/node", "class": cls, "allowlist": [], "rows": rows}


class NodeRowChecks(unittest.TestCase):
    """T6b: the node pair's row-check classes and their row stats."""

    def test_classes(self):
        for cls, v1, v2 in [("node-unreachable", "not-compared", "not-compared"),
                            ("node-unprovable", "not-compared", "not-compared"),
                            ("node-diff", "unexplained", "unexplained"),
                            ("match", "equal", "equal")]:
            o = node_rows_outcome(cls, listed=3)
            self.assertEqual(H.outcome_class(o), v1, cls)
            self.assertEqual(H.v2_outcome_class(o, ROLES), v2, cls)
        # Not compared on a node pair: no node coverage; the item does not count as compared.
        fam, tot = H.v2_families([("not-compared", {"node": {"not-compared"}})], 1)
        self.assertEqual((fam["node"]["attempted"], fam["node"]["compared"], tot["compared"]), (1, 0, 0))

    def test_stats_summed_on_node_pairs_only(self):
        def ans(i, again):
            line = tagged(i, ("compat/peer", "match"))
            line["outcomes"].append(node_rows_outcome("match", listed=40, sampled=25, checked=24, unchecked=1))
            # A stock-vs-node pair's stats never count (no role).
            line["outcomes"].append(dict(node_rows_outcome("match", listed=99, checked=99), pair="cwd/node"))
            return line
        with Hour(250, ans) as rep:
            rows = rep["v2"]["families"]["node"]["rows"]
            self.assertEqual(rows["total"]["listed"], 250 * 40)
            self.assertEqual(rows["total"]["checked"], 250 * 24)
            self.assertEqual(rows["total"]["unchecked"], 250)
            self.assertIn("v2 node rows: checked 6000 of 10000 listed", H.summary_text(rep))

    def test_window_outcomes_budget_and_ours_status_are_counted(self):
        windows = ["checked", "tip", "tip", "cap", "budget", "none", "wide", "unavailable", "odd", None]

        def ans(i, again):
            line = tagged(i, ("compat/peer", "match"))
            w = windows[i % len(windows)]
            rows = dict(listed=5, sampled=5, checked=4, budget=1)
            if w:
                rows["window"] = w
            if i % 10 == 9:
                rows["ours_status"] = 404
            line["outcomes"].append(node_rows_outcome("match", **rows))
            return line
        with Hour(250, ans) as rep:
            tot = rep["v2"]["families"]["node"]["rows"]["total"]
            self.assertEqual(tot["budget"], 250)
            self.assertEqual((tot["window_checked"], tot["window_tip"], tot["window_cap"],
                              tot["window_budget"], tot["window_none"], tot["window_wide"],
                              tot["window_unavailable"], tot["window_other"]),
                             (25, 50, 25, 25, 25, 25, 25, 25))
            self.assertEqual(tot["ours_not_2xx"], 25)
            text = H.summary_text(rep)
            self.assertIn("v2 recent window: ran 25 (blocks 0, missing 0), skipped near the tip 50, "
                          "skipped otherwise 150 (none 25 wide 25 cap 25 budget 25 unavailable 25)", text)
            self.assertIn("budget 250", text)
            self.assertIn("ours not 2xx 25", text)

    def test_unavailable_hour_is_not_a_pass_on_node(self):
        def ans(i, again):
            return tagged(i, ("compat/peer", "match"), ("compat/node", "node-unreachable"))
        with Hour(250, ans) as rep:
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE")
            self.assertIn("floor-node", codes(rep))

    def test_row_diff_fails_both(self):
        def ans(i, again):
            c = "node-diff" if i == 0 else "match"
            return tagged(i, ("compat/peer", "match"), ("compat/node", c))
        with Hour(250, ans) as rep:
            self.assertEqual(rep["status"], "FAIL")
            self.assertEqual(rep["v2"]["status"], "FAIL")


class V2FileAndComparison(unittest.TestCase):
    """T5 carry-over: `hourly-v2-<hour>.json` beside the hourly JSON, and v1 against v2 per
    hour in the report text."""

    def test_compare_reads_earlier_hours(self):
        with tempfile.TemporaryDirectory() as d:
            for hour, v1, v2 in [("2026-11-27T10", "PASS", "PASS"), ("2026-11-27T11", "PASS", "INCONCLUSIVE"),
                                 ("2026-11-27T09", "FAIL", None)]:
                with open(os.path.join(d, "hourly-%s.json" % hour), "w") as f:
                    json.dump({"status": v1}, f)
                if v2:
                    with open(os.path.join(d, "hourly-v2-%s.json" % hour), "w") as f:
                        json.dump({"status": v2}, f)
            rep = {"hour": "2026-11-27T12", "status": "FAIL", "v2": {"status": "FAIL"}}
            cmp = H.v1_v2_compare(d, rep)
            self.assertEqual([r["hour"] for r in cmp["hours"]],
                             ["2026-11-27T12", "2026-11-27T11", "2026-11-27T10", "2026-11-27T09"])
            self.assertEqual((cmp["agree"], cmp["differ"], cmp["v1_only"]), (2, 1, 1))
            text = H.v1_v2_text(cmp)
            self.assertIn("v1/v2 last 4 hour(s): agree 2, differ 1, no v2 1", text)
            self.assertIn("2026-11-27T11  v1 PASS  v2 INCONCLUSIVE", text)
            self.assertNotIn("2026-11-27T10  v1", text)
            self.assertEqual(len(H.v1_v2_compare(d, rep, hours=2)["hours"]), 2)

    def test_main_writes_both_files(self):
        with tempfile.TemporaryDirectory() as d:
            conf = os.path.join(d, "h.toml")
            with open(conf, "w") as f:
                f.write('log = "x"\ncompare_config = "c"\nout_dir = %s\n' % json.dumps(d))
            rep = {"hour": "2026-11-27T12", "status": "PASS", "sampled": 3, "lines": 3, "skipped_local": 0,
                   "replay": {"classes": {}, "per_route": {}, "examples": [], "not_run": 0},
                   "follow": {"chains": {}}, "served_lag_max": 0, "reasons": [],
                   "v2": {"status": "INCONCLUSIVE", "classes": {}, "reasons": ["floor-total: x"],
                          "families": {"node": {}, "differential": {}}, "total": {"compared": 0}}}
            with open(os.path.join(d, "hourly-2026-11-27T11.json"), "w") as f:
                json.dump({"status": "PASS"}, f)
            out = io.StringIO()
            with mock.patch.object(H, "run", lambda *a, **k: json.loads(json.dumps(rep))), \
                    mock.patch.object(H, "hour_window", lambda h: (0, 1, "2026-11-27T12")), \
                    mock.patch("sys.stdout", out):
                self.assertEqual(H.main(["--config", conf]), 0)
            with open(os.path.join(d, "hourly-v2-2026-11-27T12.json")) as f:
                v2 = json.load(f)
            self.assertEqual((v2["hour"], v2["status"], v2["v1_status"]), ("2026-11-27T12", "INCONCLUSIVE", "PASS"))
            with open(os.path.join(d, "hourly-2026-11-27T12.json")) as f:
                self.assertEqual(json.load(f)["v1_v2"]["differ"], 1)
            self.assertIn("v1/v2 last 2 hour(s): agree 0, differ 1, no v2 1", out.getvalue())
            self.assertIn("2026-11-27T12  v1 PASS  v2 INCONCLUSIVE", out.getvalue())


def probes_of(classes, queries=5, pair="compat/node"):
    """A probe-batch fake: block i has class classes(i, again); `again` when --block is given."""
    def run(cmd):
        if "--recheck" in cmd:
            out = ""
            for plan in rechecks_of(cmd):
                cl = classes(plan["height"] - 1000, True)
                out += json.dumps(probe_line(plan["chain"], plan["height"], *[(p, cl) for p in plan["pairs"]],
                                             stats={p: probe_stats(p, cl, queries, asked=k)
                                                    for p, k in plan["pairs"].items()})) + "\n"
            return out
        return "".join(json.dumps(probe_line(i % 20, 1000 + i, (pair, classes(i, False)), queries=queries)) + "\n"
                       for i in range(20))
    return run


class Probes(unittest.TestCase):
    """T7: the node-forward probe family in v2."""

    def test_probe_diff_fails_v2_and_is_rechecked_by_block(self):
        h = Hour(250, all_good(), probe=probes_of(lambda i, again: "node-diff" if i == 3 else "match"))
        with h as rep:
            self.assertEqual(rep["v2"]["status"], "FAIL", rep["v2"]["reasons"])
            self.assertIn("unexplained", codes(rep))
            pf = rep["v2"]["families"]["probe"]
            self.assertEqual((pf["classes"].get("unexplained"), pf["compared"]), (1, 20))
            self.assertEqual(rep["v2"]["classes"], {"equal": 250}, "probe blocks are not sampled items")
            self.assertEqual(len(h.probe_cmds), 2)
            self.assertEqual(rechecks_of(h.probe_cmds[1]),
                             [{"chain": 3, "height": 1003, "block": "B1003", "pairs": {"compat/node": ["/q/compat/node"]}}])
            self.assertEqual(rep["v2"]["probe_examples"][0]["id"], "probe:3:1003")
            self.assertIn("v2 probes: 20 of 20 block(s) compared", H.summary_text(rep))
            self.assertIn("probe unexplained probe:3:1003", H.summary_text(rep))
        self.assertEqual(rep["status"], "PASS", "v1 does not read the probes")

    def test_probe_diff_that_clears_on_the_recheck_is_timing(self):
        with Hour(250, all_good(), probe=probes_of(lambda i, again: "node-diff" if i == 3 and not again
                                                   else "match")) as rep:
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])
            self.assertEqual(rep["v2"]["families"]["probe"]["classes"], {"equal": 19, "timing": 1})

    def test_ours_error_fails(self):
        with Hour(250, all_good(), probe=probes_of(lambda i, again: "a-error" if i == 0 else "match")) as rep:
            self.assertEqual(rep["v2"]["status"], "FAIL")
            self.assertIn("ours-error", codes(rep))

    def test_node_unreachable_or_unprovable_is_not_compared(self):
        for c in ("node-unreachable", "node-unprovable"):
            with Hour(250, all_good(), probe=probes_of(lambda i, again, c=c: c if i < 6 else "match")) as rep:
                pf = rep["v2"]["families"]["probe"]
                self.assertEqual((pf["attempted"], pf["compared"], pf["not_compared"]), (20, 14, 6), c)
                self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE", c)
                self.assertEqual(codes(rep), {"floor-probe"}, c)
            with Hour(250, all_good(), probe=probes_of(lambda i, again, c=c: c if i < 5 else "match")) as rep:
                self.assertEqual(rep["v2"]["status"], "PASS", (c, rep["v2"]["reasons"]))

    def test_only_pairs_whose_a_is_ours_count(self):
        for pair in ("cwd/node", "compat/cwd", "nosuch/node"):
            with Hour(250, all_good(), probe=probes_of(lambda i, again: "match", pair=pair)) as rep:
                pf = rep["v2"]["families"]["probe"]
                self.assertEqual((pf["attempted"], pf["compared"]), (0, 0), pair)
                self.assertIn("floor-probe", codes(rep), pair)

    def test_query_floor(self):
        with Hour(250, all_good(), probe=probes_of(lambda i, again: "match", queries=2)) as rep:
            self.assertEqual(rep["v2"]["families"]["probe"]["queries"], 40)
            self.assertIn("floor-probe", codes(rep))
        with Hour(250, all_good(), probe=probes_of(lambda i, again: "match", queries=3)) as rep:
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])

    def test_skips_and_errors_are_reported(self):
        def run(cmd):
            out = good_probes(cmd, 14)
            out += json.dumps(probe_line(1, 5, skip="budget")) + "\n"
            return out
        with Hour(250, all_good(), probe=run) as rep:
            pf = rep["v2"]["families"]["probe"]
            self.assertEqual((pf["compared"], pf["skipped"]), (14, {"budget": 1}))
            self.assertIn("floor-probe", codes(rep))

    def test_probes_off_never_pass(self):
        h = Hour(250, all_good(), cfg={"probe_blocks": 0})
        with h as rep:
            self.assertEqual(h.probe_cmds, [])
            self.assertIn("floor-probe", codes(rep))
            self.assertIn("probes off", " ".join(rep["v2"]["reasons"]))

    def test_command_seed_and_budget(self):
        h = Hour(250, all_good(), cfg={"probe_blocks": 25, "probe_max_node_reads": 70, "probe_max_queries": 300})
        with h as rep:
            cmd = h.probe_cmds[0]
            self.assertEqual(cmd[3], "probe-batch")
            arg = {cmd[i]: cmd[i + 1] for i in range(4, len(cmd) - 1, 2)}
            self.assertEqual((arg["--blocks"], arg["--max-node-reads"], arg["--max-queries"]), ("25", "70", "300"))
            self.assertEqual(arg["--seed"], str(H.probe_seed("2026-11-27T12")))
        self.assertNotEqual(H.probe_seed("2026-11-27T12"), H.probe_seed("2026-11-27T13"))
        self.assertEqual(rep["v2"]["status"], "PASS")

    def test_dry_run_runs_no_probe(self):
        h = Hour(250, all_good(), dry=True)
        with h as rep:
            self.assertEqual(h.probe_cmds, [])
            self.assertEqual(rep["v2"]["families"]["probe"], {"implemented": True, "dry_run": True})


class ProbeFixRound1(unittest.TestCase):
    """PR #120 fix round 1: re-checks ask exactly what differed, incomplete blocks are not
    compared, and probe traffic stays out of v1's 5xx."""

    def recheck_hour(self, again_outcomes, block="B1003"):
        """Block 3 differs on compat/node (gql/nl matches); the re-check answers
        `again_outcomes` [(pair, class, stats)] for block `block`."""
        cmds = []

        def run(cmd):
            cmds.append(cmd)
            if "--recheck" in cmd:
                line = probe_line(3, 1003, *[(p, c) for p, c, _ in again_outcomes], block=block,
                                  stats={p: st for p, _, st in again_outcomes})
                return json.dumps(line) + "\n"
            return "".join(json.dumps(probe_line(i % 20, 1000 + i, ("compat/node", "node-diff" if i == 3 else "match"),
                                                 ("gql/nl", "match"))) + "\n" for i in range(20))
        h = Hour(250, all_good(), probe=run)
        with h as rep:
            return rep, cmds

    def test_recheck_asks_exactly_the_differing_queries(self):
        ok = probe_stats("compat/node", "match", asked=["/q/compat/node"])
        rep, cmds = self.recheck_hour([("compat/node", "match", ok)])
        self.assertEqual(rechecks_of(cmds[1]), [{"chain": 3, "height": 1003, "block": "B1003",
                                                 "pairs": {"compat/node": ["/q/compat/node"]}}])
        self.assertNotIn("--blocks", cmds[1][cmds[1].index("--recheck"):])
        self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])
        self.assertEqual(rep["v2"]["families"]["probe"]["classes"].get("timing"), 1)

    def test_another_pair_matching_never_clears(self):
        refused = probe_stats("compat/node", "node-unprovable", asked=["/q/compat/node"], refused=1)
        good = probe_stats("gql/nl", "match")
        rep, _ = self.recheck_hour([("compat/node", "node-unprovable", refused), ("gql/nl", "match", good)])
        self.assertEqual(rep["v2"]["status"], "FAIL", rep["v2"]["reasons"])
        self.assertEqual(rep["v2"]["families"]["probe"]["classes"].get("unexplained"), 1)
        # The differing pair gone from the re-check, another pair matching: no clear either.
        rep, _ = self.recheck_hour([("gql/nl", "match", good)])
        self.assertEqual(rep["v2"]["status"], "FAIL", rep["v2"]["reasons"])

    def test_recheck_that_did_not_ask_the_same_queries_or_block_never_clears(self):
        cases = [
            probe_stats("compat/node", "match", asked=[]),                      # asked nothing
            probe_stats("compat/node", "match", asked=["/q/other"]),            # asked another query
            probe_stats("compat/node", "match", asked=["/q/compat/node"], partial=1),
            probe_stats("compat/node", "match", asked=["/q/compat/node"], shed=1),
            probe_stats("compat/node", "match", asked=["/q/compat/node"], unasked=1),
            probe_stats("compat/node", "match", asked=["/q/compat/node"], budget=True),
            probe_stats("compat/node", "match"),                                # no `asked`
        ]
        for st in cases:
            rep, _ = self.recheck_hour([("compat/node", "match", st)])
            self.assertEqual(rep["v2"]["status"], "FAIL", (st, rep["v2"]["reasons"]))
        ok = probe_stats("compat/node", "match", asked=["/q/compat/node"])
        rep, _ = self.recheck_hour([("compat/node", "match", ok)], block="another")
        self.assertEqual(rep["v2"]["status"], "FAIL", "the node's block changed")

    def test_diff_without_query_keys_is_not_rechecked(self):
        def run(cmd):
            self.assertNotIn("--recheck", cmd)
            line = probe_line(3, 1003, ("compat/node", "node-diff"), stats={"compat/node": {"queries": 5}})
            return good_probes(cmd, 19) + json.dumps(line) + "\n"
        with Hour(250, all_good(), probe=run) as rep:
            self.assertEqual(rep["v2"]["status"], "FAIL")

    def test_incomplete_blocks_are_not_compared_nor_in_the_floor(self):
        for k, v in (("refused", 1), ("shed", 1), ("partial", 1), ("capped", 3), ("unasked", 1), ("budget", True)):
            def run(cmd, k=k, v=v):
                out = good_probes(cmd, 14)
                for i in range(6):
                    out += json.dumps(probe_line(i, 2000 + i, ("compat/node", "match"),
                                                 stats={"compat/node": probe_stats("compat/node", "match", **{k: v})})) + "\n"
                return out
            with Hour(250, all_good(), probe=run) as rep:
                pf = rep["v2"]["families"]["probe"]
                self.assertEqual((pf["attempted"], pf["compared"], pf["incomplete"], pf["not_compared"]),
                                 (20, 14, 6, 6), k)
                self.assertEqual(codes(rep), {"floor-probe"}, k)
                self.assertIn("incomplete 6", " ".join(rep["v2"]["reasons"]), k)
        # A diff in an incomplete block still FAILs.
        def run(cmd):
            line = probe_line(3, 1003, ("compat/node", "node-diff"),
                              stats={"compat/node": probe_stats("compat/node", "node-diff", refused=1)})
            return good_probes(cmd, 19) + json.dumps(line) + "\n"
        with Hour(250, all_good(), probe=run) as rep:
            self.assertEqual(rep["v2"]["status"], "FAIL")

    def test_local_probe_5xx_never_reach_v1(self):
        # The probe's heavy-pool 503s as the request log writes them.
        shed = [dict(rest("/txs/tx?requestkey=k%05d" % (9000 + j), "/txs/tx"), status=503) for j in range(20)]
        with Hour(250, all_good(), extra=[dict(e, local=True) for e in shed]) as rep:
            self.assertEqual(rep["skipped_local"], 20)
            self.assertFalse(any("answers 5xx" in r for r in rep["reasons"]), rep["reasons"])
            self.assertEqual(rep["status"], "PASS", rep["reasons"])
        # Logged as client traffic (no `internal_clients` entry for the probing host), they would.
        with Hour(250, all_good(), extra=shed) as rep:
            self.assertTrue(any("answers 5xx" in r for r in rep["reasons"]), rep["reasons"])

    def test_no_compare_config_says_why(self):
        with Hour(250, all_good(), compare=None, cfg={"compare_config": None}) as rep:
            self.assertIn("no compare_config", (rep["v2"]["families"]["probe"].get("error") or ""))

    def test_lag_note_on_examples(self):
        # Block 0 (chain 0, height 1000) differs; ours' chain 0 is at 10 in GOOD_FOLLOW: lag, still a FAIL.
        with Hour(250, all_good(), probe=probes_of(lambda i, again: "node-diff" if i in (0, 3) else "match")) as rep:
            ex = {e["id"]: e for e in rep["v2"]["probe_examples"]}
            self.assertEqual(ex["probe:0:1000"].get("lag"), "ours' chain 0 tip 10 is below height 1000")
            self.assertNotIn("lag", ex["probe:3:1003"], "no follow row for chain 3")
            self.assertEqual(rep["v2"]["status"], "FAIL")
            self.assertIn("(ours' chain 0 tip 10 is below height 1000)", H.summary_text(rep))


class Golden(unittest.TestCase):
    """T8: the golden replay family in v2."""

    def run_golden(self, golden, **cfg):
        return Hour(250, all_good(), golden=golden, cfg=cfg)

    def test_a_clean_slice_passes_and_the_command_names_the_corpus_and_slot(self):
        h = self.run_golden(None)
        with h as rep:
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])
            gf = rep["v2"]["families"]["golden"]
            self.assertEqual((gf["attempted"], gf["compared"], gf["floor"]), (60, 60, 50))
            self.assertEqual(gf["slice"]["corpus"], 300)
            self.assertIn("v2 golden: 60 of 60 entries compared (slice 0 of 3, corpus 300)", H.summary_text(rep))
        cmd = h.golden_cmds[0]
        self.assertEqual(cmd[cmd.index("--slot") + 1], str(H.golden_slot("2026-11-27T12")))
        self.assertEqual(cmd[cmd.index("--slice") + 1], "100")
        self.assertTrue(cmd[cmd.index("--corpus") + 1].endswith("golden"))
        self.assertEqual(rep["status"], "PASS", "v1 does not read the golden family")

    def test_rotation_slot_is_the_hour_since_the_epoch(self):
        self.assertEqual(H.golden_slot("2026-11-27T12"), T0 // 3_600_000)
        self.assertEqual(H.golden_slot("2026-11-27T13") - H.golden_slot("2026-11-27T12"), 1)

    def test_a_golden_diff_is_unexplained_and_fails(self):
        for cl in ("golden-diff", "shape-diff"):
            lines = [golden_line(i) for i in range(59)] + [golden_line(59, cl, note="status 200 -> 200",
                                                                       golden_sha256="a" * 64, new_sha256="b" * 64)]
            with self.run_golden(lambda cmd, lines=lines: golden_out(*lines)) as rep:
                self.assertEqual(rep["v2"]["status"], "FAIL", cl)
                self.assertIn("unexplained", codes(rep), cl)
                ex = rep["v2"]["golden_examples"][0]
                self.assertEqual((ex["id"], ex["new_sha256"]), ("golden:g0059", "b" * 64))
                self.assertIn("golden %s golden:g0059" % cl, H.summary_text(rep))

    def test_ours_error_fails_and_shedding_is_not_compared(self):
        lines = [golden_line(i, "a-error" if i == 0 else "match") for i in range(60)]
        with self.run_golden(lambda cmd: golden_out(*lines)) as rep:
            self.assertEqual(rep["v2"]["status"], "FAIL")
            self.assertIn("ours-error", codes(rep))
        lines = [golden_line(i, "golden-shed" if i < 11 else "match") for i in range(60)]
        with self.run_golden(lambda cmd: golden_out(*lines)) as rep:
            gf = rep["v2"]["families"]["golden"]
            self.assertEqual((gf["compared"], gf["not_compared"]), (49, 11))
            self.assertEqual(codes(rep), {"floor-golden"})

    def test_a_reviewed_update_is_allowlisted(self):
        lines = [golden_line(i, "allowlisted" if i == 0 else "match") for i in range(60)]
        with self.run_golden(lambda cmd: golden_out(*lines)) as rep:
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])

    def test_corpus_or_manifest_error_is_a_config_fail(self):
        line = {"id": "golden", "family": "golden", "skip": None, "outcomes": [
            {"pair": "golden/config", "class": "golden-config", "allowlist": [],
             "record": {"note": ["corpus.jsonl: sha256 differs from the manifest"]}}]}
        with self.run_golden(lambda cmd: json.dumps(line) + "\n") as rep:
            self.assertEqual(rep["v2"]["status"], "FAIL")
            self.assertIn("config-error", codes(rep))
            self.assertTrue(any("sha256 differs" in r for r in rep["v2"]["reasons"]), rep["v2"]["reasons"])
        # An update that would apply across builds is the same config error.
        lines = [golden_line(i) for i in range(59)] + [golden_line(59, "golden-config", note="other build")]
        with self.run_golden(lambda cmd: golden_out(*lines)) as rep:
            self.assertEqual(rep["v2"]["status"], "FAIL")
            self.assertIn("config-error", codes(rep))

    def test_floor_of_50(self):
        with self.run_golden(lambda cmd: good_golden(cmd, 49)) as rep:
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE")
            self.assertEqual(codes(rep), {"floor-golden"})
        with self.run_golden(lambda cmd: good_golden(cmd, 50)) as rep:
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])

    def test_off_or_failing_is_inconclusive(self):
        with Hour(250, all_good(), cfg={"golden_dir": None}) as rep:
            self.assertEqual(codes(rep), {"floor-golden"})
            self.assertIn("no golden_dir", rep["v2"]["families"]["golden"]["error"])
        self.assertIsNone(H.DEFAULTS["golden_dir"], "no default corpus location")

    def test_only_outcomes_whose_a_is_ours_count(self):
        for pair in ("cwd/golden", "nosuch/golden", "compat/node"):
            lines = [golden_line(i, pair=pair) for i in range(60)]
            with self.run_golden(lambda cmd, lines=lines: golden_out(*lines)) as rep:
                gf = rep["v2"]["families"]["golden"]
                self.assertEqual((gf["attempted"], gf["compared"]), (0, 0), pair)
                self.assertNotEqual(rep["v2"]["status"], "PASS", pair)
                self.assertTrue({"floor-golden", "unattributed"} <= codes(rep), (pair, codes(rep)))

    def test_the_local_ours_targets_are_named_never_a_peer(self):
        # M2: `peer` and `gpeer` share ours' kinds; only the A of the `[<ours>, "node"]` pair
        # is replayed, named explicitly.
        h = self.run_golden(None)
        with h as rep:
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])
        cmd = h.golden_cmds[0]
        self.assertEqual(cmd[cmd.index("--rest-ours") + 1], "compat")
        self.assertNotIn("--gql-ours", cmd, "gql has no [gql, \"node\"] pair here")
        self.assertNotIn("peer", cmd)
        with tempfile.TemporaryDirectory() as d:
            conf = os.path.join(d, "c.toml")
            with open(conf, "w") as f:
                f.write(COMPARE.replace('["gql", "nl"]', '["gql", "node"]'))
            self.assertEqual(H.golden_ours(conf), ({"--rest-ours": "compat", "--gql-ours": "gql"}, None))
            # Two ours targets with a node pair for one API: refused, not picked by name.
            with open(conf, "w") as f:
                f.write(COMPARE.replace('["cwd", "node"]', '["peer", "node"]'))
            ours, why = H.golden_ours(conf)
            self.assertIsNone(ours)
            self.assertIn("several ours targets", why)

    def test_no_or_ambiguous_ours_target_runs_nothing_and_says_why(self):
        for compare in (COMPARE.replace('["compat", "node"]', '["compat", "kt"]'),
                        COMPARE.replace('["cwd", "node"]', '["peer", "node"]')):
            h = Hour(250, all_good(), compare=compare)
            with h as rep:
                self.assertEqual(h.golden_cmds, [])
                self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE")
                self.assertIn("golden-replay-error", codes(rep))

    def test_a_replay_that_fails_to_run_is_inconclusive_with_a_named_reason(self):
        # L4: a nonzero exit with no lines (a missing target, an unreadable config).
        fail = lambda cmd: subprocess.CompletedProcess(cmd, 1, "", "Error: no target compat in the config")  # noqa: E731
        with self.run_golden(fail) as rep:
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE")
            self.assertEqual(codes(rep), {"golden-replay-error", "floor-golden"})
            r = [x for x in rep["v2"]["reasons"] if x.startswith("golden-replay-error")]
            self.assertTrue(r and "no target compat" in r[0], rep["v2"]["reasons"])
            self.assertTrue(rep["v2"]["families"]["golden"]["failed"])
        # A nonzero exit after a diff still FAILs on the diff.
        lines = [golden_line(0, "golden-diff", golden_sha256="a" * 64, new_sha256="b" * 64)]
        crash = lambda cmd: subprocess.CompletedProcess(cmd, 101, golden_out(*lines), "panic")  # noqa: E731
        with self.run_golden(crash) as rep:
            self.assertEqual(rep["v2"]["status"], "FAIL")
            self.assertIn("unexplained", codes(rep))
        # Off (no golden_dir) is not a failure to run.
        with Hour(250, all_good(), cfg={"golden_dir": None}) as rep:
            self.assertNotIn("golden-replay-error", codes(rep))

    def test_golden_slice_below_the_floor_is_refused_at_config_load(self):
        # L3
        for bad in (49, 0, -1, "100", 100.0, True, None):
            self.assertTrue(H.config_errors(dict(H.DEFAULTS, golden_slice=bad)), bad)
        self.assertEqual(H.config_errors(dict(H.DEFAULTS, golden_slice=50)), [])
        self.assertEqual(H.config_errors(dict(H.DEFAULTS)), [])
        with tempfile.TemporaryDirectory() as d:
            conf = os.path.join(d, "h.toml")
            with open(conf, "w") as f:
                f.write('log = "x"\ncompare_config = "y"\nout_dir = "%s"\ngolden_slice = 10\n' % d)
            err = io.StringIO()
            with mock.patch.object(H.sys, "stderr", err):
                self.assertEqual(H.main(["--config", conf]), 2)
            self.assertIn("golden_slice", err.getvalue())

    def test_dry_run_runs_no_golden(self):
        h = Hour(250, all_good(), dry=True)
        with h as rep:
            self.assertEqual(rep["v2"]["families"]["golden"], {"implemented": True, "dry_run": True})
        self.assertEqual(h.golden_cmds, [])
