"""命令行参考客户端 ctl 的冒烟测试（直接调用 ctl.main，走真实 HTTP）。"""
from __future__ import annotations

import io
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _util import OperatorHarness, StationHarness  # noqa: E402
from emalliance import ctl  # noqa: E402


class CliTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.s1 = StationHarness(self.tmp, "S1", 1000)
        self.s2 = StationHarness(self.tmp, "S2", 500)
        self.s3 = StationHarness(self.tmp, "S3", 300)
        self.op = OperatorHarness(self.tmp, [self.s1, self.s2, self.s3])

    def tearDown(self):
        self.op.stop()
        for s in (self.s1, self.s2, self.s3):
            s.stop()
        self._tmp.cleanup()

    def _run(self, argv):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            rc = ctl.main(argv)
        return rc, out.getvalue(), err.getvalue()

    def test_cli_full_flow(self):
        rc, out, _ = self._run(["station-account", "--url", self.s1.url])
        self.assertEqual(rc, 0)
        self.assertIn('"available_minutes": 1000', out)

        rc, out, _ = self._run(["station-experiment", "--url", self.s1.url,
                                "--id", "EXP-CLI", "--minutes", "10"])
        self.assertEqual(rc, 0)
        self.assertIn('"registered_minutes": 10', out)

        rc, out, _ = self._run(["order-create", "--operator", self.op.url,
                                "--id", "T-CLI", "--rows", "S1:S2:10,S2:S3:10"])
        self.assertEqual(rc, 0)
        self.assertIn('"status": "CREATED"', out)

        # 同号同内容再建：幂等
        rc, out, _ = self._run(["order-create", "--operator", self.op.url,
                                "--id", "T-CLI", "--rows", "S1:S2:10,S2:S3:10"])
        self.assertEqual(rc, 0)
        self.assertIn('"duplicate": true', out)

        rc, out, _ = self._run(["order-advance", "--operator", self.op.url, "--id", "T-CLI"])
        self.assertEqual(rc, 0)
        self.assertIn('"status": "COMPLETED"', out)

        rc, out, _ = self._run(["order-list", "--operator", self.op.url])
        self.assertEqual(rc, 0)
        self.assertIn("T-CLI", out)

        # 终态后撤销 -> 业务错误 rc=2
        rc, out, _ = self._run(["order-cancel", "--operator", self.op.url, "--id", "T-CLI"])
        self.assertEqual(rc, 2)
        self.assertIn("ORDER_APPROVED_IRREVERSIBLE", out)

    def test_cli_business_rejection_and_transport(self):
        rc, out, _ = self._run(["station-experiment", "--url", self.s1.url,
                                "--id", "EXP-BIG", "--minutes", "99999"])
        self.assertEqual(rc, 2)
        self.assertIn("INSUFFICIENT_MINUTES", out)

        self.s3.stop()
        rc, _out, err = self._run(["station-account", "--url", self.s3.url])
        self.assertEqual(rc, 3)  # TRANSPORT_UNCERTAIN
        self.assertIn("TRANSPORT_UNCERTAIN", err)

    def test_cli_reconcile_flow(self):
        rc, out, _ = self._run(["reconcile-start", "--operator", self.op.url, "--id", "R-CLI"])
        self.assertEqual(rc, 0)
        self.assertIn('"status": "COMPLETED"', out)
        self.assertIn('"identity_holds": true', out)
        rc, out, _ = self._run(["reconcile-get", "--operator", self.op.url, "--id", "R-CLI"])
        self.assertEqual(rc, 0)
        self.assertIn('"reconciliation_id": "R-CLI"', out)
        rc, out, _ = self._run(["reconcile-list", "--operator", self.op.url])
        self.assertEqual(rc, 0)
        self.assertIn("R-CLI", out)
        rc, out, _ = self._run(["reconcile-get", "--operator", self.op.url, "--id", "NO-SUCH"])
        self.assertEqual(rc, 2)
        self.assertIn("RECONCILIATION_NOT_FOUND", out)


if __name__ == "__main__":
    unittest.main(verbosity=2)
