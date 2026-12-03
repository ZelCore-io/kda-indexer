"""Tests for the v2 shadow verdict of scripts/hourly_check.py and the T5 carried items:
stock 400 on our cursor, the item-level re-check guard, stock failing on the re-check."""
import importlib.machinery
import importlib.util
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
         ["gql", "oracle"], ["gql", "native"], ["bal", "nl"], ["compat", "kt"], ["compat", "odd"]]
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
         "compat/odd": None}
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

    def __init__(self, n, answer, compare=COMPARE, dry=False, drop=()):
        self.n, self.answer, self.compare, self.dry, self.drop = n, answer, compare, dry, set(drop)

    def __enter__(self):
        self.d = tempfile.TemporaryDirectory()
        d = self.d.name
        log = os.path.join(d, "r.jsonl")
        with open(log, "w") as f:
            for i in range(self.n):
                f.write(json.dumps(rest("/txs/tx?requestkey=k%05d" % i, "/txs/tx")) + "\n")
        os.utime(log, (T0 / 1000 + 60, T0 / 1000 + 60))
        conf = os.path.join(d, "compare.toml")
        if self.compare is not None:
            with open(conf, "w") as f:
                f.write(self.compare)
        self.calls = []

        def fake_run(cmd, input, capture_output, text, timeout):  # noqa: A002
            again = bool(self.calls)
            self.calls.append(1)
            out = ""
            for x in input.splitlines():
                it = json.loads(x)
                i = int(it["path"].rsplit("k", 1)[1])
                if i in self.drop:
                    continue
                line = self.answer(i, again)
                out += json.dumps(dict(line, id=it["id"])) + "\n"
            return subprocess.CompletedProcess(cmd, 0, out, "")

        self.patches = [mock.patch.object(H.subprocess, "run", fake_run),
                        mock.patch.object(H.time, "sleep", lambda s: None),
                        mock.patch.object(H, "chain_follow", lambda cfg: json.loads(json.dumps(GOOD_FOLLOW))),
                        mock.patch.object(H, "get_text", lambda url: "")]
        for p in self.patches:
            p.start()
        cfg = dict(H.DEFAULTS, log=log, compare_bin="fake", compare_config=conf, out_dir=d,
                   recheck_delay_s=0)
        self.rep = H.run(cfg, "2026-11-27T12", T0, T0 + 3_600_000, self.dry)
        return self.rep

    def __exit__(self, *a):
        for p in self.patches:
            p.stop()
        self.d.cleanup()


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


class V2Outcomes(unittest.TestCase):
    """Each v2 outcome, through the whole hourly run (fake kda-compare, follow checks clean)."""

    def test_stock_pairs_are_ignored_and_a_clean_hour_passes(self):
        with Hour(250, all_good(("compat/cwd", "diff"), ("compat/kt", "b-error"))) as rep:
            self.assertEqual(rep["status"], "FAIL", "v1 still fails on the stock difference")
            self.assertEqual(rep["v2"]["status"], "PASS", rep["v2"]["reasons"])
            self.assertEqual(rep["v2"]["classes"], {"equal": 250})
            self.assertEqual(rep["v2"]["families"]["differential"]["compared"], 250)
            self.assertEqual(rep["v2"]["families"]["node"]["compared"], 250)
            self.assertEqual(rep["v2"]["families"]["probe"], {"implemented": False})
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
        # A quiet hour: total floor, no acceptance path.
        with Hour(150, all_good()) as rep:
            self.assertEqual(rep["v2"]["status"], "INCONCLUSIVE")
            self.assertEqual(codes(rep), {"floor-total"})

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
                    self.assertEqual(got, "timing")
                else:
                    self.assertIn(got, NOT_PASSING, (d, a))

    def test_the_verdict_never_passes_with_any_failing_or_unattributed_class(self):
        fam, tot = H.v2_families([("equal", {"replica": {"equal"}, "node": {"equal"}})] * 300, 300)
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
