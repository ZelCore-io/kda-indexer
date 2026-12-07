"""Tests for the `gate` switch of scripts/hourly_check.py (which verdict sets the status and
the exit code) and the wrapper under gate v2: hours with no stock pair at all, a lagging peer,
tip skew between the hosts."""
import contextlib
import copy
import io
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.dirname(HERE))
import hourly_check as H  # noqa: E402
import test_hourly_v2 as V  # noqa: E402
import test_hourly_wrap as TW  # noqa: E402

# Ours, a peer host of our build, and the node: no chainweb_data, kda_txs or graphql_oracle.
NO_STOCK = """
pairs = [["compat", "peer"], ["compat", "node"], ["gql", "gpeer"], ["gql", "nl"]]
[targets.compat]
kind = "kda_indexer_compat"
[targets.peer]
kind = "kda_indexer_compat"
[targets.gql]
kind = "kda_indexer_graphql"
[targets.gpeer]
kind = "kda_indexer_graphql"
[targets.nl]
kind = "node_local"
"""
V2 = {"gate": "v2"}


def ours_peer_node(peer="match", gpeer="match", node="match"):
    return lambda i, again: V.tagged(i, ("compat/peer", peer), ("compat/node", node),
                                     ("gql/gpeer", gpeer), ("gql/nl", "match"))


class NoStockGateV2(unittest.TestCase):
    def test_roles_have_no_stock_pair(self):
        with tempfile.NamedTemporaryFile("w", suffix=".toml", delete=False) as f:
            f.write(NO_STOCK)
        try:
            self.assertEqual(set(H.pair_roles(f.name).values()), {"replica", "node"})
        finally:
            os.unlink(f.name)

    def test_clean_hour_passes_and_v1_is_the_shadow(self):
        with V.Hour(250, ours_peer_node(), compare=NO_STOCK, cfg=V2) as rep:
            self.assertEqual((rep["gate"], rep["status"], rep["pass"]), ("v2", "PASS", True), rep["reasons"])
            self.assertEqual(rep["v1"]["status"], "PASS", "v1 needs no stock pair either")
            self.assertEqual(H.EXIT[rep["status"]], 0)
            self.assertEqual(H.v2_report(rep)["gate"], "v2")
            self.assertIn("gate v2 (v1 shadow PASS)", H.summary_text(rep).splitlines()[0])
            self.assertIn("v2 (gating): classes", H.summary_text(rep))

    def test_ours_wrong_by_the_node_fails(self):
        def ans(i, again):
            return ours_peer_node(peer="host-divergence:a" if i < 3 else "match")(i, again)
        with V.Hour(250, ans, compare=NO_STOCK, cfg=V2) as rep:
            self.assertEqual(rep["status"], "FAIL")
            self.assertEqual(H.EXIT[rep["status"]], 1)
            self.assertTrue(any(r.startswith("unexplained:") for r in rep["reasons"]), rep["reasons"])

    def test_peer_lagging_all_hour_is_inconclusive_never_a_difference(self):
        with V.Hour(250, ours_peer_node(peer="b-error", gpeer="peer-lagging"), compare=NO_STOCK, cfg=V2) as rep:
            self.assertEqual(rep["status"], "INCONCLUSIVE", rep["reasons"])
            self.assertEqual(H.EXIT[rep["status"]], 3)
            self.assertEqual(V.codes(rep), {"floor-differential", "peer-unavailable"})
            self.assertFalse(rep["v2"]["classes"].get("unexplained"))
            d = rep["v2"]["families"]["differential"]
            self.assertEqual((d["compared"], d["peer_lagging"], d["peer_error"]), (0, 250, 250))

    def test_a_few_lagging_items_are_not_compared_and_the_hour_passes(self):
        def ans(i, again):
            return ours_peer_node(gpeer="peer-lagging" if i < 10 else "match")(i, again)
        with V.Hour(250, ans, compare=NO_STOCK, cfg=V2) as rep:
            self.assertEqual(rep["status"], "PASS", rep["reasons"])
            self.assertEqual(rep["v2"]["families"]["differential"]["peer_lagging"], 10)
            self.assertFalse(rep["v2"]["classes"].get("unexplained"))

    def test_tip_skew_between_the_hosts_is_timing_not_a_failure(self):
        for cls in ("replica-tip-skew", "replica-settled"):
            with V.Hour(250, ours_peer_node(gpeer=cls), compare=NO_STOCK, cfg=V2) as rep:
                self.assertEqual(rep["status"], "PASS", (cls, rep["reasons"]))
                self.assertEqual(rep["v2"]["classes"].get("timing"), 250, cls)
                self.assertEqual(rep["v2"]["families"]["differential"]["compared"], 250, cls)

    def test_no_peer_pair_is_inconclusive(self):
        only_node = NO_STOCK.replace('["compat", "peer"], ', "").replace('["gql", "gpeer"], ', "")
        with V.Hour(250, lambda i, a: V.tagged(i, ("compat/node", "match"), ("gql/nl", "match")),
                    compare=only_node, cfg=V2) as rep:
            self.assertEqual(rep["status"], "INCONCLUSIVE")
            self.assertIn("floor-differential", V.codes(rep))


class GateV1Unchanged(unittest.TestCase):
    def test_v1_gates_by_default_and_v2_stays_the_shadow(self):
        with V.Hour(250, V.all_good(("compat/cwd", "diff"))) as rep:
            self.assertEqual((rep["gate"], rep["status"], rep["v1"]["status"]), ("v1", "FAIL", "FAIL"))
            self.assertEqual(rep["v2"]["status"], "PASS")
            self.assertNotIn("gate v2", H.summary_text(rep))
            self.assertIn("v2 shadow (not gating)", H.summary_text(rep))

    def test_gate_v2_on_the_same_hour_passes_and_keeps_v1(self):
        with V.Hour(250, V.all_good(("compat/cwd", "diff")), cfg=V2) as rep:
            self.assertEqual((rep["status"], rep["v1"]["status"]), ("PASS", "FAIL"))
            self.assertTrue(rep["v1"]["reasons"])
            self.assertIn("v1 shadow reason:", H.summary_text(rep))

    def test_v1_v2_compare_reads_v1_from_either_report_shape(self):
        self.assertEqual(H.v1_status({"status": "FAIL"}), "FAIL")
        self.assertEqual(H.v1_status({"status": "PASS", "v1": {"status": "FAIL"}}), "FAIL")
        with tempfile.TemporaryDirectory() as d:
            for hour, rep, v2 in (("2026-11-27T10", {"status": "PASS"}, "PASS"),
                                  ("2026-11-27T11", {"status": "PASS", "v1": {"status": "FAIL"}}, "PASS")):
                with open(os.path.join(d, "hourly-%s.json" % hour), "w") as f:
                    json.dump(rep, f)
                with open(os.path.join(d, "hourly-v2-%s.json" % hour), "w") as f:
                    json.dump({"status": v2}, f)
            cur = {"hour": "2026-11-27T12", "status": "INCONCLUSIVE", "gate": "v2",
                   "v1": {"status": "PASS"}, "v2": {"status": "INCONCLUSIVE"}}
            rows = {r["hour"]: (r["v1"], r["v2"]) for r in H.v1_v2_compare(d, cur)["hours"]}
            self.assertEqual(rows, {"2026-11-27T12": ("PASS", "INCONCLUSIVE"),
                                    "2026-11-27T11": ("FAIL", "PASS"), "2026-11-27T10": ("PASS", "PASS")})


class GateConfig(unittest.TestCase):
    def test_values(self):
        self.assertEqual(H.DEFAULTS["gate"], "v1")
        for g in ("v1", "v2"):
            self.assertEqual(H.config_errors(dict(H.DEFAULTS, gate=g)), [])
        for g in ("v3", "V2", "", None, 2, True):
            errs = H.config_errors(dict(H.DEFAULTS, gate=g))
            self.assertEqual(len(errs), 1, g)
            self.assertIn("gate must be one of", errs[0])

    def test_unknown_gate_exits_2(self):
        with tempfile.TemporaryDirectory() as d:
            conf = os.path.join(d, "hourly.toml")
            with open(conf, "w") as f:
                f.write('log = "x"\nout_dir = "%s"\ngate = "stock"\n' % d)
            err = io.StringIO()
            with contextlib.redirect_stderr(err):
                self.assertEqual(H.main(["--config", conf, "--dry-run"]), 2)
            self.assertIn("gate must be one of", err.getvalue())


class WrapperGateV2(unittest.TestCase):
    def run_wrap(self, report, rc, gate):
        real_open = open

        def fake_open(path, *a, **kw):
            f = real_open(path, *a, **kw)
            if str(path).endswith("hourly-check.toml") and "w" in (a[0] if a else kw.get("mode", "r")):
                f.write('gate = "%s"\n' % gate)
            return f
        with mock.patch("builtins.open", fake_open):
            return TW.Main.run_wrap(self, report, rc)

    def test_no_acceptance_under_gate_v2(self):
        r = dict(copy.deepcopy(TW.GOOD), gate="v2")
        self.assertEqual(TW.W.decide(r), (None, "INCONCLUSIVE kept: gate v2, no acceptance rule"))
        code, lines = self.run_wrap(r, 3, "v2")
        self.assertEqual(code, 3)
        self.assertRegex(lines[0], r" rc=3 INCONCLUSIVE INCONCLUSIVE kept: gate v2, no acceptance rule "
                                   r"v2=NONE gate=v2$")
        # A report without the key (written before the switch) follows the config.
        code, lines = self.run_wrap(copy.deepcopy(TW.GOOD), 3, "v2")
        self.assertEqual(code, 3)

    def test_other_codes_pass_through_with_the_gate_token(self):
        for rc, name in ((0, "PASS"), (1, "FAIL"), (2, "NOT-RUN")):
            code, lines = self.run_wrap(TW.GOOD, rc, "v2")
            self.assertEqual(code, rc)
            self.assertRegex(lines[0], r" rc=%d %s v2=NONE gate=v2$" % (rc, name))

    def test_gate_v1_line_is_unchanged(self):
        code, lines = self.run_wrap(TW.GOOD, 3, "v1")
        self.assertEqual(code, 0)
        self.assertTrue(lines[0].endswith("coverage floor only) v2=NONE"), lines[0])


if __name__ == "__main__":
    unittest.main()
