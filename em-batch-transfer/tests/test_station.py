"""站端台账与 HTTP 接口测试：实验幂等、不足拒绝、调拨四动作、
响应丢失重试、迟到消息守卫、停机重启持久化。"""
from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from emalliance.client import ApiError, TransportError  # noqa: E402
from _util import StationHarness  # noqa: E402


class StationExperimentTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.st = StationHarness(self.tmp, "S1", initial_minutes=1000)

    def tearDown(self):
        self.st.stop()
        self._tmp.cleanup()

    def test_experiment_happy_idempotent_and_conflict(self):
        c = self.st.client
        r1 = c.register_experiment("EXP-001", 60)
        self.assertFalse(r1["duplicate"])
        self.assertEqual(r1["available_minutes"], 940)
        self.assertEqual(r1["registered_minutes"], 60)

        # 同编号同内容重试：不重复产生效果
        r2 = c.register_experiment("EXP-001", 60)
        self.assertTrue(r2["duplicate"])
        self.assertEqual(r2["available_minutes"], 940)
        self.assertEqual(r2["registered_minutes"], 60)

        acc = c.account()
        self.assertEqual(acc["available_minutes"], 940)
        self.assertEqual(acc["registered_minutes"], 60)

        # 同编号改内容：拒绝
        with self.assertRaises(ApiError) as cm:
            c.register_experiment("EXP-001", 70)
        self.assertEqual(cm.exception.status, 409)
        self.assertEqual(cm.exception.code, "EXPERIMENT_ID_CONFLICT")

        # 被拒的改内容不得落账
        self.assertEqual(c.account()["registered_minutes"], 60)

    def test_insufficient_experiment_rejected(self):
        with self.assertRaises(ApiError) as cm:
            self.st.client.register_experiment("EXP-BIG", 99999)
        self.assertEqual(cm.exception.code, "INSUFFICIENT_MINUTES")
        acc = self.st.client.account()
        self.assertEqual(acc["available_minutes"], 1000)
        self.assertEqual(acc["registered_minutes"], 0)

    def test_invalid_minutes_rejected(self):
        for bad in (0, -5, 1.5, "10", True):
            with self.assertRaises(ApiError) as cm:
                self.st.client.register_experiment("EXP-X", bad)  # type: ignore[arg-type]
            self.assertEqual(cm.exception.status, 400, msg=f"bad={bad!r}")

    def test_experiment_response_drop_then_retry_idempotent(self):
        c = self.st.client
        c.fault_control(drop_next=1, match="experiments")
        with self.assertRaises(TransportError):
            c.register_experiment("EXP-DROP", 30)
        # 响应丢失但登记已持久化
        acc = c.account()
        self.assertEqual(acc["available_minutes"], 970)
        self.assertEqual(acc["registered_minutes"], 30)
        # 同编号同内容重试：幂等，不重复记账
        r = c.register_experiment("EXP-DROP", 30)
        self.assertTrue(r["duplicate"])
        acc = c.account()
        self.assertEqual(acc["available_minutes"], 970)
        self.assertEqual(acc["registered_minutes"], 30)


class StationTransferLifecycleTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.st = StationHarness(self.tmp, "S1", initial_minutes=1000)

    def tearDown(self):
        self.st.stop()
        self._tmp.cleanup()

    def test_commit_release_settle_post_in_and_idempotency(self):
        c = self.st.client

        # 承诺净转出 120：available 冻结，committed 增加
        r = c.commit("T-1", 120)
        self.assertFalse(r["duplicate"])
        acc = c.account()
        self.assertEqual(acc["available_minutes"], 880)
        self.assertEqual(acc["committed_minutes"], 120)

        # 同号同额重试：幂等，不重复冻结
        r = c.commit("T-1", 120)
        self.assertTrue(r["duplicate"])
        acc = c.account()
        self.assertEqual(acc["available_minutes"], 880)
        self.assertEqual(acc["committed_minutes"], 120)

        # 同号不同额：内容冲突拒绝
        with self.assertRaises(ApiError) as cm:
            c.commit("T-1", 121)
        self.assertEqual(cm.exception.code, "ORDER_CONTENT_MISMATCH")

        # 收回：冻结额度退回
        r = c.release("T-1", 120)
        self.assertFalse(r["duplicate"])
        self.assertEqual(r["recovered_minutes"], 120)
        acc = c.account()
        self.assertEqual(acc["available_minutes"], 1000)
        self.assertEqual(acc["committed_minutes"], 0)

        # 收回重试幂等
        r = c.release("T-1", 120)
        self.assertTrue(r["duplicate"])

    def test_commit_then_settle_irreversible(self):
        c = self.st.client
        c.commit("T-2", 200)
        r = c.settle("T-2", 200)
        self.assertFalse(r["duplicate"])
        acc = c.account()
        self.assertEqual(acc["available_minutes"], 800)
        self.assertEqual(acc["committed_minutes"], 0)
        self.assertEqual(acc["transferred_out_minutes"], 200)

        # settle 重试幂等
        c.settle("T-2", 200)
        self.assertEqual(c.account()["transferred_out_minutes"], 200)

        # 已结算（获准不可逆）后再 release 必须拒绝
        with self.assertRaises(ApiError) as cm:
            c.release("T-2", 200)
        self.assertEqual(cm.exception.code, "ORDER_SETTLED_IRREVERSIBLE")
        # 账上分钟不变
        acc = c.account()
        self.assertEqual(acc["available_minutes"], 800)
        self.assertEqual(acc["transferred_out_minutes"], 200)

    def test_release_fence_blocks_late_commit(self):
        """收回先到（承诺请求丢失/晚到）：落 released 栅栏；迟到 commit 不得复活。"""
        c = self.st.client
        r = c.release("T-3", 50)  # 本站此前无承诺
        self.assertTrue(r.get("fence"))
        self.assertEqual(c.account()["available_minutes"], 1000)

        # 迟到的同号 commit 到达：被守卫拒绝，额度不被冻结
        with self.assertRaises(ApiError) as cm:
            c.commit("T-3", 50)
        self.assertEqual(cm.exception.code, "COMMITMENT_RELEASED")
        acc = c.account()
        self.assertEqual(acc["available_minutes"], 1000)
        self.assertEqual(acc["committed_minutes"], 0)

        # release 重试仍幂等
        self.assertTrue(c.release("T-3", 50)["duplicate"])

    def test_commit_insufficient_is_explicit_rejection(self):
        with self.assertRaises(ApiError) as cm:
            self.st.client.commit("T-BIG", 5000)
        self.assertEqual(cm.exception.code, "INSUFFICIENT_AVAILABLE")
        acc = self.st.client.account()
        self.assertEqual(acc["available_minutes"], 1000)
        self.assertEqual(acc["committed_minutes"], 0)

    def test_post_in_idempotent_and_not_early(self):
        c = self.st.client
        r = c.post_in("T-4", 300)
        self.assertFalse(r["duplicate"])
        self.assertEqual(c.account()["available_minutes"], 1300)
        r2 = c.post_in("T-4", 300)
        self.assertTrue(r2["duplicate"])
        self.assertEqual(c.account()["available_minutes"], 1300)
        with self.assertRaises(ApiError) as cm:
            c.post_in("T-4", 301)
        self.assertEqual(cm.exception.code, "ORDER_CONTENT_MISMATCH")

    def test_response_dropped_after_commit_then_retry_converges(self):
        """一次执行成功但响应丢失：客户端看到 TransportError；同号重试幂等收敛。"""
        c = self.st.client
        c.fault_control(drop_next=1, match="commit")
        with self.assertRaises(TransportError):
            c.commit("T-5", 150)

        # 服务端效果已持久化（响应虽丢，承诺已成立）
        acc = c.account()
        self.assertEqual(acc["available_minutes"], 850)
        self.assertEqual(acc["committed_minutes"], 150)
        state = c.order_state("T-5")
        self.assertEqual(state["out_state"], "committed")

        # 同号同内容重试：拿到幂等成功，不重复冻结
        r = c.commit("T-5", 150)
        self.assertTrue(r["duplicate"])
        acc = c.account()
        self.assertEqual(acc["available_minutes"], 850)
        self.assertEqual(acc["committed_minutes"], 150)

    def test_restart_preserves_ledger_and_continues(self):
        c = self.st.client
        c.register_experiment("EXP-R", 40)
        c.commit("T-R", 100)
        self.st.restart()  # 新进程语义：新 HTTP 服务 + 同一 SQLite 文件
        c = self.st.client

        acc = c.account()
        self.assertEqual(acc["available_minutes"], 860)   # 1000-40-100
        self.assertEqual(acc["registered_minutes"], 40)
        self.assertEqual(acc["committed_minutes"], 100)

        # 重启后同号 release 仍可收回
        c.release("T-R", 100)
        acc = c.account()
        self.assertEqual(acc["available_minutes"], 960)  # 860+100
        self.assertEqual(acc["committed_minutes"], 0)
        # 实验登记历史仍在且不可撤销
        self.assertEqual(len(c.experiments()["experiments"]), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
