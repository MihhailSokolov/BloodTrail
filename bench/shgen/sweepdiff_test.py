# SPDX-License-Identifier: Apache-2.0
"""Tests for sweepdiff.py: what it did not compare must not look like a query
that did fine. Standard library only:

    python3 -m unittest discover -s bench/shgen -p '*_test.py'
"""
import json
import os
import subprocess
import sys
import tempfile
import unittest

SWEEPDIFF = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sweepdiff.py")


def ok(query, size=3, p50=10.0, **extra):
    return dict({"name": f"name of {query}", "query": query, "status": "ok" if size else "empty",
                 "p50_ms": p50, "min_ms": p50, "max_ms": p50, "result_size": size}, **extra)


def failed(query, status="http_500"):
    return {"name": f"name of {query}", "query": query, "status": status}


def sweepdiff(base, other):
    """Runs sweepdiff.py on two reports; returns (exit status, stdout)."""
    with tempfile.TemporaryDirectory() as d:
        paths = []
        for label, results in (("stock-pg", base), ("bloodtrail", other)):
            path = os.path.join(d, label + ".json")
            with open(path, "w") as fh:
                json.dump({"label": label, "results": results}, fh)
            paths.append(path)
        done = subprocess.run([sys.executable, SWEEPDIFF] + paths, capture_output=True, text=True, timeout=60)
    if done.stderr:
        raise AssertionError(done.stderr)
    return done.returncode, done.stdout


class SweepdiffTest(unittest.TestCase):
    def test_the_same_answers_at_different_speeds(self):
        code, out = sweepdiff([ok("q1", p50=10.0), ok("q2", p50=300.0), ok("q3", size=0)],
                              [ok("q1", p50=30.0), ok("q2", p50=3.0), ok("q3", size=0)])
        self.assertEqual(code, 0, out)
        self.assertIn("queries compared: 3\n", out)
        self.assertRegex(out, r"3\.0x slower .*name of q1")
        self.assertRegex(out, r"100\.0x faster .*name of q2")

    def test_a_query_only_one_report_holds_is_named(self):
        for base, other, lacking in (([ok("q1"), ok("q2")], [ok("q1")], "bloodtrail"),
                                     ([ok("q1")], [ok("q1"), ok("q2")], "stock-pg")):
            code, out = sweepdiff(base, other)
            self.assertEqual(code, 1, out)
            self.assertIn("queries compared: 1\n", out)
            self.assertIn(f"name of q2: missing from {lacking}", out)

    def test_a_query_that_failed_alike_on_both_is_named_but_is_no_difference(self):
        code, out = sweepdiff([ok("q1"), failed("q2")], [ok("q1"), failed("q2")])
        self.assertEqual(code, 0, out)
        self.assertIn("queries compared: 1\n", out)
        self.assertIn("name of q2: http_500", out)

    def test_another_size_or_status_is_a_failure(self):
        for other in (ok("q1", size=4), ok("q1", size=0), failed("q1", "timeout")):
            code, out = sweepdiff([ok("q1")], [other])
            self.assertEqual(code, 1, out)
            self.assertIn("name of q1: stock-pg=", out)

    def test_repeats_that_disagreed_are_a_failure(self):
        flagged = ok("q1", repeats_disagree=True, repeat_sizes=[3, 3, 5])
        for base, other, where in ((flagged, ok("q1"), "stock-pg"), (ok("q1"), flagged, "bloodtrail")):
            code, out = sweepdiff([base], [other])
            self.assertEqual(code, 1, out)
            self.assertIn(f"name of q1: {where}=[3, 3, 5]", out)


if __name__ == "__main__":
    unittest.main()
