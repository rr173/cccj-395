"""运营员整单编排测试：轧差、两阶段承诺/补偿、撤销边界、
获准后离线目标续兑现、响应丢失收敛、双端重启续办、幂等与隔离。"""
from __future__ import annotations

import sys
import tempfile
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from emalliance.client import ApiError, TransportError  # noqa: E402
from _util import OperatorHarness, StationHarness, poll_until  # noqa: E402


def rows_chain():
    # S1->S2 100, S2->S3 100 => 净差 S1=-100, S2=0, S3=+100
    return [{"from": "S1", "to": "S2", "minutes": 100},
            {"from": "S2", "to": "S3", "minutes": 100}]


class OperatorFlowTests(unittest.TestCase):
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

    def _create(self, oid="T-1", rows=None):
        status, body = self.op.client.create_order(oid, rows or rows_chain())
        self.assertIn(status, (200, 201))
        return body

    def test_happy_path_netting_net_zero_station_and_final_accounts(self):
        body = self._create()
        self.assertFalse(body["duplicate"])
        snap = self.op.client.advance_order("T-1")
        self.assertEqual(snap["status"], "COMPLETED")

        by = {s["station_id"]: s for s in snap["stations"]}
        self.assertEqual(by["S1"]["direction"], "out")
        self.assertEqual(by["S1"]["amount"], 100)
        self.assertEqual(by["S1"]["commit_status"], "committed")
        self.assertEqual(by["S1"]["settle_status"], "settled")
        self.assertEqual(by["S2"]["direction"], "zero")
        self.assertEqual(by["S2"]["amount"], 0)
        self.assertEqual(by["S2"]["post_status"], "skipped")
        self.assertEqual(by["S3"]["direction"], "in")
        self.assertEqual(by["S3"]["post_status"], "posted")

        # 各站账上分钟核对
        a1 = self.s1.client.account()
        self.assertEqual((a1["available_minutes"], a1["committed_minutes"],
                          a1["registered_minutes"], a1["transferred_out_minutes"]),
                         (900, 0, 0, 100))
        a2 = self.s2.client.account()  # 净差为零：一分不动
        self.assertEqual((a2["available_minutes"], a2["committed_minutes"]), (500, 0))
        a3 = self.s3.client.account()
        self.assertEqual((a3["available_minutes"], a3["posted_in_minutes"]), (400, 100))

        # 重复推进不产生重复效果
        again = self.op.client.advance_order("T-1")
        self.assertEqual(again["status"], "COMPLETED")
        self.assertEqual(self.s3.client.account()["available_minutes"], 400)

    def test_create_order_idempotent_same_content_rejects_changed(self):
        b1 = self._create("T-DUP")
        status2, b2 = self.op.client.create_order("T-DUP", rows_chain())
        self.assertEqual(status2, 200)
        self.assertTrue(b2["duplicate"])
        self.assertEqual(b2["status"], b1["status"])

        changed = [{"from": "S1", "to": "S2", "minutes": 101},
                   {"from": "S2", "to": "S3", "minutes": 100}]
        with self.assertRaises(ApiError) as cm:
            self.op.client.create_order("T-DUP", changed)
        self.assertEqual(cm.exception.code, "ORDER_ID_CONTENT_CONFLICT")

        # 非法行：转出=转入、非正整数、未知站点
        with self.assertRaises(ApiError):
            self.op.client.create_order("T-BAD1", [{"from": "S1", "to": "S1", "minutes": 10}])
        with self.assertRaises(ApiError):
            self.op.client.create_order("T-BAD2", [{"from": "S1", "to": "S2", "minutes": 0}])
        with self.assertRaises(ApiError):
            self.op.client.create_order("T-BAD3", [{"from": "SX", "to": "S2", "minutes": 10}])

    def test_explicit_insufficient_rejects_order_and_compensates(self):
        # S2 先承诺 100，S1 再承诺 5000（远超可用）-> 整单拒发，S2 的承诺必须收回
        rows = [{"from": "S2", "to": "S3", "minutes": 100},
                {"from": "S1", "to": "S3", "minutes": 5000}]
        self._create("T-REJ", rows)
        snap = self.op.client.advance_order("T-REJ")
        self.assertEqual(snap["status"], "REJECTED")
        by = {s["station_id"]: s for s in snap["stations"]}
        self.assertEqual(by["S2"]["commit_status"], "committed")
        self.assertEqual(by["S2"]["release_status"], "released")
        self.assertEqual(by["S1"]["commit_status"], "failed")
        self.assertEqual(by["S1"]["release_status"], "released")  # 补偿栅栏
        self.assertEqual(by["S3"]["post_status"], "skipped")  # 拒发后转入不再待入账

        self.assertEqual(self.s2.client.account()["available_minutes"], 500)
        self.assertEqual(self.s2.client.account()["committed_minutes"], 0)
        self.assertEqual(self.s1.client.account()["available_minutes"], 1000)
        self.assertEqual(self.s3.client.account()["available_minutes"], 300)  # 无转入

        # 终态后再推进/撤销都不翻转
        self.assertEqual(self.op.client.advance_order("T-REJ")["status"], "REJECTED")
        self.assertEqual(self.op.client.cancel_order("T-REJ")["status"], "REJECTED")

    def test_cancel_before_approval_with_offline_source_then_recover(self):
        # T-CAN: S2 -80, S3 -40, S1 +120
        rows = [{"from": "S2", "to": "S1", "minutes": 80},
                {"from": "S3", "to": "S1", "minutes": 40}]
        self._create("T-CAN", rows)

        # S3 离线（进程停止语义）：S2 承诺成功，S3 不确定
        self.s3.stop()
        snap = self.op.client.advance_order("T-CAN")
        self.assertEqual(snap["status"], "COMMITTING")
        by = {s["station_id"]: s for s in snap["stations"]}
        self.assertEqual(by["S2"]["commit_status"], "committed")
        self.assertEqual(by["S3"]["commit_status"], "unknown")
        self.assertEqual(self.s2.client.account()["committed_minutes"], 80)
        self.assertEqual(self.s2.client.account()["available_minutes"], 420)  # 500-80

        # 承诺未决期间，本站其余可用分钟照常登记实验；被冻结的 80 不能用
        exp = self.s2.client.register_experiment("EXP-LOCAL", 300)
        self.assertEqual(exp["available_minutes"], 120)  # 420-300
        with self.assertRaises(ApiError) as cm:
            self.s2.client.register_experiment("EXP-LOCKED", 121)  # 仅剩 120 可用
        self.assertEqual(cm.exception.code, "INSUFFICIENT_MINUTES")

        # 运营员受理撤销：S2 立即收回；S3 离线 -> release pending
        cancel = self.op.client.cancel_order("T-CAN")
        self.assertEqual(cancel["status"], "CANCELING")
        by = {s["station_id"]: s for s in cancel["stations"]}
        self.assertEqual(by["S2"]["release_status"], "released")
        self.assertEqual(by["S3"]["release_status"], "pending")
        self.assertEqual(self.s2.client.account()["available_minutes"], 200)  # 120+80
        self.assertEqual(self.s2.client.account()["committed_minutes"], 0)
        # S1 从未收到转入
        self.assertEqual(self.s1.client.account()["available_minutes"], 1000)

        # S3 恢复（同一数据库重启），凭原单号继续撤销补偿
        self.s3.restart()
        snap = self.op.client.advance_order("T-CAN")
        self.assertEqual(snap["status"], "CANCELED")
        by = {s["station_id"]: s for s in snap["stations"]}
        self.assertEqual(by["S3"]["release_status"], "released")
        self.assertEqual(by["S1"]["post_status"], "skipped")  # 撤销后转入行不再待入账
        self.assertTrue(by["S3"].get("last_error", "") == "")

        # S3 账不变（承诺从未落地，release 落栅栏）；S1 仍无转入
        self.assertEqual(self.s3.client.account()["available_minutes"], 300)
        self.assertEqual(self.s3.client.account()["committed_minutes"], 0)
        self.assertEqual(self.s1.client.account()["available_minutes"], 1000)

        # 撤销同号重试幂等
        self.assertEqual(self.op.client.cancel_order("T-CAN")["status"], "CANCELED")

        # 晚到的 S3 commit 被站端栅栏拒绝，不能颠倒撤销结果
        with self.assertRaises(ApiError) as cm:
            self.s3.client.commit("T-CAN", 40)
        self.assertEqual(cm.exception.code, "COMMITMENT_RELEASED")
        self.assertEqual(self.s3.client.account()["available_minutes"], 300)

    def test_cancel_after_approval_rejected_and_target_offline_then_posted(self):
        # T-FUL: S1 -100 -> S2 +100；先让目标 S2 离线
        rows = [{"from": "S1", "to": "S2", "minutes": 100}]
        self._create("T-FUL", rows)
        self.s2.stop()

        snap = self.op.client.advance_order("T-FUL")
        self.assertEqual(snap["status"], "APPROVED")  # 已获准（不可逆点已持久化）
        by = {s["station_id"]: s for s in snap["stations"]}
        self.assertEqual(by["S1"]["commit_status"], "committed")
        self.assertEqual(by["S1"]["settle_status"], "settled")
        self.assertEqual(by["S2"]["post_status"], "pending")

        # 已获准：撤销必须被拒绝
        with self.assertRaises(ApiError) as cm:
            self.op.client.cancel_order("T-FUL")
        self.assertEqual(cm.exception.code, "ORDER_APPROVED_IRREVERSIBLE")

        # 运营员重启（订单库持久化），查询仍显示已获准、S2 待入账
        self.op.restart()
        got = self.op.client.get_order("T-FUL")
        self.assertEqual(got["status"], "APPROVED")
        self.assertEqual({s["station_id"]: s for s in got["stations"]}["S2"]["post_status"],
                         "pending")

        # S2 恢复并重启；继续推进 -> 入账一次
        self.s2.restart()
        snap = self.op.client.advance_order("T-FUL")
        self.assertEqual(snap["status"], "COMPLETED")
        self.assertEqual({s["station_id"]: s for s in snap["stations"]}["S2"]["post_status"],
                         "posted")
        self.assertEqual(self.s2.client.account()["available_minutes"], 600)
        # 源站 S1 已正式转出 100
        self.assertEqual(self.s1.client.account()["available_minutes"], 900)
        self.assertEqual(self.s1.client.account()["transferred_out_minutes"], 100)

        # 再推进/再撤销都不能改变结局，入账不重复
        self.op.client.advance_order("T-FUL")
        with self.assertRaises(ApiError):
            self.op.client.cancel_order("T-FUL")
        self.assertEqual(self.s2.client.account()["available_minutes"], 600)

    def test_response_loss_then_same_id_retry_converges(self):
        rows = [{"from": "S1", "to": "S3", "minutes": 250}]
        self._create("T-LOSS", rows)
        # S1 的 commit 执行业务后丢响应
        self.s1.client.fault_control(drop_next=1, match="commit")

        snap = self.op.client.advance_order("T-LOSS")
        self.assertEqual(snap["status"], "COMMITTING")
        by = {s["station_id"]: s for s in snap["stations"]}
        self.assertEqual(by["S1"]["commit_status"], "unknown")
        # 站端效果已发生
        self.assertEqual(self.s1.client.account()["committed_minutes"], 250)
        self.assertEqual(self.s1.client.account()["available_minutes"], 750)

        # 同单号继续推进：幂等承诺 -> 获准 -> 结算 -> S3 入账 -> 办结
        snap = self.op.client.advance_order("T-LOSS")
        self.assertEqual(snap["status"], "COMPLETED")
        self.assertEqual(self.s1.client.account()["available_minutes"], 750)  # 冻结转转出，可用不变
        self.assertEqual(self.s1.client.account()["transferred_out_minutes"], 250)
        self.assertEqual(self.s3.client.account()["available_minutes"], 550)

    def test_station_isolation_one_down_others_serve(self):
        # S3 停机期间，S1/S2 的实验登记与查询完全不受影响
        self.s3.stop()
        r1 = self.s1.client.register_experiment("EXP-ISO-1", 10)
        r2 = self.s2.client.register_experiment("EXP-ISO-2", 20)
        self.assertEqual(r1["available_minutes"], 990)
        self.assertEqual(r2["available_minutes"], 480)
        self.assertEqual(self.s1.client.account()["registered_minutes"], 10)
        self.assertEqual(self.s2.client.account()["registered_minutes"], 20)
        # S3 确实不可达
        with self.assertRaises(TransportError):
            self.s3.client.account()

    def test_all_net_zero_order_completes_without_movement(self):
        rows = [{"from": "S1", "to": "S2", "minutes": 100},
                {"from": "S2", "to": "S1", "minutes": 100}]
        self._create("T-ZERO", rows)
        snap = self.op.client.advance_order("T-ZERO")
        self.assertEqual(snap["status"], "COMPLETED")
        for s in snap["stations"]:
            self.assertEqual(s["direction"], "zero")
            self.assertEqual(s["amount"], 0)
        self.assertEqual(self.s1.client.account()["available_minutes"], 1000)
        self.assertEqual(self.s2.client.account()["available_minutes"], 500)

    def test_unknown_order_404(self):
        with self.assertRaises(ApiError) as cm:
            self.op.client.get_order("NO-SUCH")
        self.assertEqual(cm.exception.code, "ORDER_NOT_FOUND")

    def test_advance_all_reconciles_multiple_orders(self):
        self._create("T-A", [{"from": "S1", "to": "S2", "minutes": 10}])
        self._create("T-B", [{"from": "S2", "to": "S3", "minutes": 20}])
        snaps = self.op.client.advance_all()
        statuses = {s["order_id"]: s["status"] for s in snaps["orders"]}
        self.assertEqual(statuses, {"T-A": "COMPLETED", "T-B": "COMPLETED"})
        self.assertEqual(self.s2.client.account()["available_minutes"], 490)  # +10-20


if __name__ == "__main__":
    unittest.main(verbosity=2)
