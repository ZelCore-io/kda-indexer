"""Tests for packaging/sbin/kdx-hourly-wrap: when a below-floor INCONCLUSIVE hour is ACCEPTED."""
import copy
import importlib.machinery
import importlib.util
import json
import os
import stat
import sys
import tempfile
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
WRAP = os.path.join(os.path.dirname(os.path.dirname(HERE)), "packaging", "sbin", "kdx-hourly-wrap")

loader = importlib.machinery.SourceFileLoader("kdx_hourly_wrap", WRAP)
spec = importlib.util.spec_from_loader("kdx_hourly_wrap", loader)
W = importlib.util.module_from_spec(spec)
loader.exec_module(W)

GOOD = {
    "status": "INCONCLUSIVE",
    "reasons": ["95 of 95 sampled requests compared, below the floor of 200 (stock-unavailable 0, "
                "not-compared 0, not-run 0); by family: compat 95/95 compared"],
    "replay": {"classes": {"equal": 95}, "not_run": 0, "deadline_hit": False},
    "follow": {"chains": {"0": {"ours": 10, "lag": 1, "hash_ok": True}}, "errors": []},
    "coverage": {"sampled": 95, "compared": 95, "not_compared": 0, "not_run": 0, "deadline_hit": False,
                 "families": {"compat": {"sampled": 95, "compared": 95, "not_compared": 0, "not_run": 0}}},
}


def rep(**kw):
    r = copy.deepcopy(GOOD)
    r.update(kw)
    return r


class Decide(unittest.TestCase):
    def test_quiet_hour_with_every_family_compared_is_accepted(self):
        self.assertEqual(W.decide(GOOD), (0, W.ACCEPTED))
        two = copy.deepcopy(GOOD)
        two["coverage"]["families"]["graphql"] = {"sampled": 5, "compared": 5, "not_compared": 0, "not_run": 0}
        self.assertEqual(W.decide(two)[0], 0)

    def test_a_family_with_samples_and_nothing_compared_is_not_accepted(self):
        r = copy.deepcopy(GOOD)
        r["coverage"]["families"]["graphql"] = {"sampled": 60, "compared": 0, "not_compared": 60, "not_run": 0}
        self.assertEqual(W.decide(r), (None, "INCONCLUSIVE NOT-ACCEPTED (graphql sampled 60 compared 0)"))

    def test_a_family_with_no_samples_is_fine(self):
        r = copy.deepcopy(GOOD)
        r["coverage"]["families"]["graphql"] = {"sampled": 0, "compared": 0, "not_compared": 0, "not_run": 0}
        self.assertEqual(W.decide(r)[0], 0)

    def test_deadline_hit_is_not_accepted(self):
        r = copy.deepcopy(GOOD)
        r["coverage"]["deadline_hit"] = True
        self.assertEqual(W.decide(r), (None, "INCONCLUSIVE NOT-ACCEPTED (deadline hit)"))
        r = copy.deepcopy(GOOD)
        r["replay"]["deadline_hit"] = True
        self.assertEqual(W.decide(r)[0], None)

    def test_not_run_is_not_accepted(self):
        r = copy.deepcopy(GOOD)
        r["coverage"]["not_run"] = 12
        self.assertEqual(W.decide(r), (None, "INCONCLUSIVE NOT-ACCEPTED (not_run 12)"))
        r = copy.deepcopy(GOOD)
        r["replay"]["not_run"] = 3
        self.assertEqual(W.decide(r), (None, "INCONCLUSIVE NOT-ACCEPTED (not_run 3)"))

    def test_reasons_are_joined(self):
        r = copy.deepcopy(GOOD)
        r["coverage"]["deadline_hit"] = True
        r["coverage"]["not_run"] = 12
        r["coverage"]["families"]["graphql"] = {"sampled": 4, "compared": 0, "not_compared": 0, "not_run": 4}
        self.assertEqual(W.decide(r)[1],
                         "INCONCLUSIVE NOT-ACCEPTED (deadline hit, not_run 12, graphql sampled 4 compared 0)")

    def test_nothing_compared_at_all_is_not_accepted(self):
        r = copy.deepcopy(GOOD)
        r["coverage"] = {"sampled": 0, "compared": 0, "not_compared": 0, "not_run": 0, "deadline_hit": False,
                         "families": {}}
        self.assertEqual(W.decide(r), (None, "INCONCLUSIVE NOT-ACCEPTED (nothing compared)"))

    def test_report_without_coverage_fails_closed(self):
        r = copy.deepcopy(GOOD)
        del r["coverage"]
        self.assertEqual(W.decide(r), (None, "INCONCLUSIVE NOT-ACCEPTED (no coverage data in the report)"))

    def test_stock_unconfirmed_is_never_accepted_whatever_the_reasons_say(self):
        # The reasons carry only the floor text; the class count alone must refuse it.
        for n in (1, 7):
            r = rep(replay={"classes": {"equal": 95, "stock-unconfirmed": n}, "not_run": 0,
                            "deadline_hit": False})
            self.assertEqual(W.decide(r), (None, "INCONCLUSIVE kept: not only the coverage floor"), n)
        r = rep(replay={"classes": {"equal": 95, "stock-unconfirmed": 0}, "not_run": 0, "deadline_hit": False})
        self.assertEqual(W.decide(r), (0, W.ACCEPTED))

    def test_the_old_conditions_still_hold(self):
        kept = "INCONCLUSIVE kept: not only the coverage floor"
        cases = [
            rep(reasons=["something else", GOOD["reasons"][0]]),
            rep(reasons=["95 of 95 sampled requests compared"]),
            rep(status="FAIL"),
            rep(restarts="NRestarts 0 -> 1"),
            rep(follow={"chains": {"0": {"halted": True}}, "errors": []}),
            rep(follow={"chains": {"0": {"hash_ok": False}}, "errors": []}),
            rep(follow={"chains": {}, "errors": ["metrics: refused"]}),
            rep(replay={"classes": {"unexplained": 1}, "not_run": 0}),
            rep(replay={"classes": {"ours-error": 1}, "not_run": 0}),
        ]
        for r in cases:
            self.assertEqual(W.decide(r), (None, kept), r)
        self.assertEqual(W.decide({}), (None, kept))


FAKE_CHECK = r'''#!/usr/bin/env python3
import json, os, sys
out = os.environ["FAKE_OUT"]
with open(os.path.join(out, "hourly-2026-11-27T12.json"), "w") as f:
    json.dump(json.loads(os.environ["FAKE_REPORT"]), f)
print("summary")
print(os.environ.get("FAKE_STDOUT", ""))
sys.exit(int(os.environ["FAKE_RC"]))
'''


class Main(unittest.TestCase):
    def run_wrap(self, report, rc, stdout=""):
        with tempfile.TemporaryDirectory() as d:
            fake = os.path.join(d, "hourly_check.py")
            with open(fake, "w") as f:
                f.write(FAKE_CHECK)
            os.chmod(fake, os.stat(fake).st_mode | stat.S_IEXEC)
            cfg = os.path.join(d, "hourly-check.toml")
            with open(cfg, "w") as f:
                f.write('out_dir = "%s"\n' % d)
            env = {"FAKE_OUT": d, "FAKE_REPORT": json.dumps(report), "FAKE_RC": str(rc), "FAKE_STDOUT": stdout}
            with mock.patch.dict(os.environ, env), mock.patch.object(W, "CHECK", fake), \
                    mock.patch.object(sys, "stdout"), mock.patch.object(sys, "stderr"):
                code = W.main(["--config", cfg])
            with open(os.path.join(d, "hourly-verdicts.log")) as f:
                return code, f.read().splitlines()

    def test_accepted_line_and_exit(self):
        code, lines = self.run_wrap(GOOD, 3)
        self.assertEqual(code, 0)
        self.assertEqual(len(lines), 1)
        self.assertRegex(lines[0], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ rc=3 INCONCLUSIVE ACCEPTED \(owner ruling "
                                   r"2026-11-28: coverage floor only\) v2=NONE$")

    def test_not_accepted_line_keeps_exit_3(self):
        r = copy.deepcopy(GOOD)
        r["coverage"]["families"]["graphql"] = {"sampled": 60, "compared": 0, "not_compared": 60, "not_run": 0}
        code, lines = self.run_wrap(r, 3)
        self.assertEqual(code, 3)
        self.assertRegex(lines[0], r" rc=3 INCONCLUSIVE INCONCLUSIVE NOT-ACCEPTED \(graphql sampled 60 compared 0\) v2=NONE$")

    def test_other_exit_codes_pass_through(self):
        for rc, name in ((0, "PASS"), (1, "FAIL"), (2, "NOT-RUN"), (7, "rc7")):
            code, lines = self.run_wrap(GOOD, rc)
            self.assertEqual(code, rc)
            self.assertRegex(lines[0], r" rc=%d %s v2=NONE$" % (rc, name))

    def test_v2_line_is_logged_and_never_changes_the_exit(self):
        v2 = ("v2=FAIL unexplained=2 ours-error=0 config-error=0 unattributed=0 peer-error=1 "
              "peer-lagging=3 compared=250/300 differential=200/300 node=40/40 codes=unexplained")
        for rc, name, v2s in ((0, "PASS", v2), (1, "FAIL", v2.replace("FAIL", "PASS", 1))):
            code, lines = self.run_wrap(GOOD, rc, stdout="v2 shadow (not gating): x\n" + v2s)
            self.assertEqual(code, rc)
            self.assertTrue(lines[0].endswith(" rc=%d %s %s" % (rc, name, v2s)), lines[0])
        # The ACCEPTED rule of v1 is unchanged by a v2 INCONCLUSIVE or FAIL.
        code, lines = self.run_wrap(GOOD, 3, stdout="v2=INCONCLUSIVE codes=floor-total")
        self.assertEqual(code, 0)
        self.assertTrue(lines[0].endswith("coverage floor only) v2=INCONCLUSIVE codes=floor-total"), lines[0])
        self.assertEqual(W.v2_note("x\nv2=A\nv2=B " + "y" * 900), ("v2=B " + "y" * 900)[:400])
        self.assertEqual(W.v2_note(None), "v2=NONE")
        self.assertEqual(W.v2_note("  v2=indented is not ours"), "v2=NONE")


if __name__ == "__main__":
    unittest.main()
