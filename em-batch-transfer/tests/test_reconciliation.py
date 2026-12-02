"""联盟对账测试：覆盖范围、恒等式、三类在途、失联等待、重启续办、同号幂等。"""
from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from emalliance.client import ApiError  # noqa: E402
from _util import OperatorHarness, StationHarness  # noqa: E402


class ReconciliationTests(unittest.TestCase):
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
            try:
                s.stop()
            except Exception:  # noqa: BLE001
                pass
        self._tmp.cleanup()

    def _advance(self, oid, rows):
        self.op.client.create_order(oid, rows)
        return self.op.client.advance_order(oid)

    # ---------- 1. 完整对账单 ----------
    def test_completed_statement_covers_all_parties_and_identity(self):
        self.s1.client.register_experiment("EXP-1", 60)
        self.s2.client.register_experiment("EXP-2", 50)
        self._advance("T-1", [{"from": "S1", "to": "S2", "minutes": 100},
                              {"from": "S2", "to": "S3", "minutes": 100}])
        r = self.op.client.reconcile_start("R-1")
        self.assertEqual(r["status"], "COMPLETED")
        st = r["statement"]
        self.assertEqual(st["covers"]["stations"], ["S1", "S2", "S3"])
        self.assertTrue(st["covers"]["operator"])
        by = {x["station_id"]: x for x in st["stations"]}
        self.assertEqual(by["S1"]["available_minutes"], 840)
        self.assertEqual(by["S1"]["registered_minutes"], 60)
        self.assertEqual(by["S2"]["registered_minutes"], 50)
        self.assertEqual(by["S3"]["available_minutes"], 400)
        for sid in ("S1", "S2", "S3"):
            self.assertIsInstance(by[sid]["covered_seq"], int)
        t = st["totals"]
        self.assertEqual(t["initial_minutes"], 1800)
        self.assertEqual(t["inflight_minutes"], 0)
        self.assertTrue(t["identity_holds"])
        self.assertEqual(t["available_minutes"] + t["registered_minutes"], 1800)
        self.assertEqual(st["inflight"]["pending_frozen"], [])
        self.assertEqual(st["inflight"]["unrecovered"], [])
        self.assertEqual(st["inflight"]["pending_inbound"], [])

    # ---------- 2. 三类在途 + 不重复计算已获准未结算 ----------
    def test_three_inflight_categories_and_no_double_count(self):
        # S3 先离线，用于制造“待裁决冻结”和“已获准未入账”
        self.s3.stop()
        self.op.client.create_order("T-FROZEN",
                                    [{"from": "S1", "to": "S2", "minutes": 200},
                                     {"from": "S3", "to": "S2", "minutes": 100}])
        snap = self.op.client.advance_order("T-FROZEN")
        self.assertEqual(snap["status"], "COMMITTING")  # S1 已冻结 200，S3 不确定
        self._advance("T-INBOUND", [{"from": "S1", "to": "S3", "minutes": 60}])
        # T-INBOUND: S1 已承诺并结算（源站 settlement），S3 离线未入账
        got = self.op.client.get_order("T-INBOUND")
        self.assertEqual(got["status"], "APPROVED")
        self.s3.restart()

        # S1 的 commit 在业务落库后丢响应；S1 停机时撤销 -> 收回 pending
        self.s1.client.fault_control(drop_next=1, match="commit")
        self.op.client.create_order("T-UNREC", [{"from": "S1", "to": "S2", "minutes": 40}])
        self.assertEqual(self.op.client.advance_order("T-UNREC")["status"], "COMMITTING")
        self.s1.stop()
        self.assertEqual(self.op.client.cancel_order("T-UNREC")["status"], "CANCELING")
        self.s1.restart()  # 承诺已真实落库，但收回请求仍未送达

        r = self.op.client.reconcile_start("R-1")
        self.assertEqual(r["status"], "COMPLETED")
        idx = {x["order_id"]: x for x in r["statement"]["inflight"]["pending_frozen"]}
        self.assertEqual(idx["T-FROZEN"]["station_id"], "S1")
        self.assertEqual(idx["T-FROZEN"]["minutes"], 200)
        self.assertEqual(r["statement"]["inflight"]["unrecovered"][0]["order_id"], "T-UNREC")
        self.assertEqual(r["statement"]["inflight"]["unrecovered"][0]["minutes"], 40)
        self.assertEqual(r["statement"]["inflight"]["pending_inbound"][0]["order_id"],
                         "T-INBOUND")
        self.assertEqual(r["statement"]["inflight"]["pending_inbound"][0]["station_id"], "S3")
        self.assertEqual(r["statement"]["inflight"]["pending_inbound"][0]["minutes"], 60)
        t = r["statement"]["totals"]
        self.assertEqual(t["pending_frozen_minutes"], 200)
        self.assertEqual(t["unrecovered_minutes"], 40)
        self.assertEqual(t["pending_inbound_minutes"], 60)
        self.assertEqual(t["inflight_minutes"], 300)
        self.assertTrue(t["identity_holds"])
        self.assertEqual(t["sum_minutes"], 1800)
        # 已获准但源站尚未结算的承诺只能当“资金来源”，不得再算冻结：
        # 这里 S1 的 T-INBOUND 已结算；若未结算也会被排除（由分类逻辑保证）。
        labels = {x["order_id"] for x in r["statement"]["inflight"]["pending_frozen"]}
        self.assertNotIn("T-INBOUND", labels)

    # ---------- 3. 失联等待 + 重启续办 ----------
    def test_offline_participant_waits_then_resume_after_restart(self):
        self.s2.stop()
        r = self.op.client.reconcile_start("R-1")
        self.assertEqual(r["status"], "WAITING")
        self.assertIsNone(r["statement"])
        waiting = r["progress"]["waiting"]["stations"]
        self.assertEqual([w["station_id"] for w in waiting], ["S2"])
        self.assertEqual(waiting[0]["state"], "unreachable")
        # 查询与续办都不得用缺数结果结单
        self.assertEqual(self.op.client.reconcile_get("R-1")["status"], "WAITING")
        self.assertIsNone(self.op.client.reconcile_get("R-1")["statement"])
        self.assertEqual(self.op.client.reconcile_resume("R-1")["status"], "WAITING")

        self.s2.restart()
        r = self.op.client.reconcile_resume("R-1")
        self.assertEqual(r["status"], "COMPLETED")
        self.assertTrue(r["statement"]["totals"]["identity_holds"])
        first = r["statement"]
        again = self.op.client.reconcile_get("R-1")
        self.assertEqual(again["statement"], first)  # 同号查询同一份结果

    # ---------- 4. 对账期间照常写入 + 连续纳入 ----------
    def test_writes_continue_during_recon_and_next_statement_is_contiguous(self):
        r1 = self.op.client.reconcile_start("R-1")
        self.assertEqual(r1["status"], "COMPLETED")
        # 对账进行中/之后照常登记与调拨
        self.s1.client.register_experiment("EXP-MID", 40)
        self._advance("T-MID", [{"from": "S1", "to": "S2", "minutes": 30}])
        r2 = self.op.client.reconcile_start("R-2")
        self.assertEqual(r2["status"], "COMPLETED")
        by1 = {x["station_id"]: x for x in r1["statement"]["stations"]}
        by2 = {x["station_id"]: x for x in r2["statement"]["stations"]}
        # 下一张单的起点就是上一张的覆盖位置，且本次覆盖严格前进（连续，不跳记录）
        self.assertEqual(by2["S1"]["since_seq"], by1["S1"]["covered_seq"])
        self.assertGreaterEqual(by2["S1"]["covered_seq"], by2["S1"]["since_seq"])
        self.assertEqual(by2["S1"]["registered_minutes"], 40)
        self.assertEqual(by2["S1"]["available_minutes"], 930)
        self.assertTrue(r2["statement"]["totals"]["identity_holds"])
        # 已结单的 R-1 不受后续写入影响
        self.assertEqual(self.op.client.reconcile_get("R-1")["statement"]["totals"],
                         r1["statement"]["totals"])

    # ---------- 5. 缺运营决定/断链时保持等待 ----------
    def test_station_result_without_operator_decision_blocks_closing(self):
        # 绕过运营员直接给 S2 入账：站端有 post_in，运营员没有获准决定
        self.s2.client.post_in("T-DIRECT", 10)
        r = self.op.client.reconcile_start("R-1")
        self.assertEqual(r["status"], "WAITING")
        self.assertIsNone(r["statement"])
        cross = r["progress"]["waiting"]["cross_station"]
        self.assertEqual(len(cross), 1)
        self.assertEqual(cross[0]["order_id"], "T-DIRECT")
        self.assertEqual(cross[0]["kind"], "post_in")
        self.assertIn("获准", cross[0]["missing"])

    # ---------- 6. 同号幂等与参数校验 ----------
    def test_idempotent_same_id_same_statement_and_validation(self):
        r = self.op.client.reconcile_start("R-IDEM")
        self.assertEqual(r["status"], "COMPLETED")
        st = r["statement"]
        # 既有编号再次发起（即使带了不同 since）也返回同一份已结结果
        r2 = self.op.client.reconcile_start("R-IDEM", since={"operator": 999})
        self.assertEqual(r2["status"], "COMPLETED")
        self.assertEqual(r2["statement"], st)

        for bad in ("", " ", "-x"):
            with self.assertRaises(ApiError):
                self.op.client.reconcile_start(bad)
        with self.assertRaises(ApiError):
            self.op.client.reconcile_start("R-BAD", since={"S1": -1})
        with self.assertRaises(ApiError) as cm:
            self.op.client.reconcile_get("NO-SUCH")
        self.assertEqual(cm.exception.code, "RECONCILIATION_NOT_FOUND")

    # ---------- 7. 站端流水可供核对 ----------
    def test_station_checkpoint_exposes_record_positions_and_causality(self):
        c = self.s1.client
        c.commit("T-X", 100)
        c.settle("T-X", 100)
        cp = c.checkpoint("R-X", since=0)
        self.assertEqual(cp["local_tail"], cp["safe_position"])  # 本地因果完整，无缺口
        kinds = [(r["seq"], r["kind"], r["phase"], r["causal_seq"]) for r in cp["rows"]]
        commit = next(k for k in kinds if k[1] == "commit")
        settle = next(k for k in kinds if k[1] == "settle")
        # 纳入结算必须同时纳入它对应的承诺（原因）
        self.assertEqual(settle[3], commit[0])
        self.assertEqual(cp["account"]["committed_minutes"], 0)
        self.assertEqual(cp["account"]["transferred_out_minutes"], 100)
        self.assertTrue(cp["account"]["projection_reconciles"])
        # 追加更晚记录后，同一编号再次确认会连续推进（不会跳过任何中间记录）
        c.register_experiment("EXP-AFTER", 20)
        cp2 = c.checkpoint("R-X", since=0)
        self.assertGreaterEqual(cp2["safe_position"], cp["safe_position"])
        self.assertEqual(cp2["account"]["registered_minutes"], 20)


if __name__ == "__main__":
    unittest.main(verbosity=2)


class ReconciliationLegacyAndRuleTests(unittest.TestCase):
    """启用前数据纳入 + 已获准未结算不得重复计为冻结。"""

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
            try:
                s.stop()
            except Exception:  # noqa: BLE001
                pass
        self._tmp.cleanup()

    def test_legacy_station_rows_are_included_without_prior_statement(self):
        import sqlite3
        from emalliance.station_store import StationStore
        db = self.tmp / "legacy.db"
        conn = sqlite3.connect(db)
        conn.executescript("""
CREATE TABLE account (station_id TEXT PRIMARY KEY, initial_minutes INTEGER NOT NULL,
  available INTEGER NOT NULL, committed INTEGER NOT NULL DEFAULT 0,
  registered INTEGER NOT NULL DEFAULT 0, transferred_out INTEGER NOT NULL DEFAULT 0,
  posted_in INTEGER NOT NULL DEFAULT 0);
CREATE TABLE experiments (experiment_id TEXT PRIMARY KEY, minutes INTEGER NOT NULL,
  created_at TEXT NOT NULL);
CREATE TABLE ledger (id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL,
  kind TEXT NOT NULL, ref TEXT NOT NULL, delta_available INTEGER NOT NULL DEFAULT 0,
  delta_committed INTEGER NOT NULL DEFAULT 0,
  delta_registered INTEGER NOT NULL DEFAULT 0, note TEXT NOT NULL DEFAULT '');
CREATE TABLE station_orders (order_id TEXT NOT NULL, station_id TEXT NOT NULL,
  direction TEXT NOT NULL, amount INTEGER NOT NULL CHECK (amount > 0),
  out_state TEXT, in_state TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
  PRIMARY KEY (order_id, station_id));
""")
        conn.execute("INSERT INTO account VALUES ('S-LEGACY',1000,700,100,50,150,0)")
        conn.execute("INSERT INTO experiments VALUES ('LEGACY-EXP',50,'2025-01-01T00:00:00Z')")
        conn.execute("INSERT INTO station_orders VALUES ('LEGACY-OUT','S-LEGACY','out',100,"
                     "'settled',NULL,'2025-01-02T00:00:00Z','2025-01-02T00:00:00Z')")
        conn.commit()
        conn.close()
        st = StationStore(str(db), "S-LEGACY", 1000)
        cp = st.checkpoint("R-LEGACY", since=0)
        self.assertEqual(cp["safe_position"], cp["local_tail"])
        self.assertTrue(cp["account"]["projection_reconciles"])
        self.assertEqual(cp["account"]["available_minutes"], 700)
        self.assertEqual(cp["account"]["registered_minutes"], 50)
        self.assertEqual(cp["account"]["transferred_out_minutes"], 150)
        # 启用前的未结订单阶段也已补录，且结算能对上它对应的承诺
        phases = {(r["kind"], r["phase"]): r["causal_seq"] for r in cp["rows"]}
        self.assertIn(("commit", "commit"), phases)
        self.assertEqual(next(r for r in cp["rows"] if r["kind"] == "settle")["causal_seq"],
                         next(r for r in cp["rows"] if r["kind"] == "commit")["seq"])

    def test_approved_unsettled_promise_is_funding_not_frozen(self):
        # 两个净转出站：先让 S2 离线，S1 承诺确认；再停 S1（承诺已确认，仅缺结算）
        # 并恢复 S2，让整单获准。S1 的 100 停在 committed 且未结算。
        self.op.client.create_order("T-A", [
            {"from": "S1", "to": "S3", "minutes": 100},
            {"from": "S2", "to": "S3", "minutes": 100}])
        self.s2.stop()
        snap = self.op.client.advance_order("T-A")
        self.assertEqual(snap["status"], "COMMITTING")
        by = {x["station_id"]: x for x in snap["stations"]}
        self.assertEqual(by["S1"]["commit_status"], "committed")
        self.assertEqual(by["S2"]["commit_status"], "unknown")
        self.s1.stop()
        self.s2.restart()
        snap = self.op.client.advance_order("T-A")
        self.assertIn(snap["status"], ("APPROVED", "COMPLETED"))
        by = {x["station_id"]: x for x in snap["stations"]}
        self.assertEqual(by["S1"]["settle_status"], "pending")
        self.s1.restart()
        self.assertEqual(self.s1.client.account()["committed_minutes"], 100)
        r = self.op.client.reconcile_start("R-A")
        self.assertEqual(r["status"], "COMPLETED")
        # 已获准但未结算的 100 不能算作“待裁决冻结”，也不能重复计入在途
        self.assertEqual(r["statement"]["inflight"]["pending_frozen"], [])
        t = r["statement"]["totals"]
        self.assertEqual(t["pending_frozen_minutes"], 0)
        self.assertTrue(t["identity_holds"])
        self.assertEqual(t["sum_minutes"], 1800)


class OperatorJournalBackfillTests(unittest.TestCase):
    def test_legacy_operator_db_orders_enter_first_statement(self):
        import sqlite3
        from emalliance.operator_store import OperatorStore
        tmp = Path(tempfile.mkdtemp())
        db = tmp / "operator.db"
        conn = sqlite3.connect(db)
        conn.executescript("""
CREATE TABLE orders (order_id TEXT PRIMARY KEY, status TEXT NOT NULL,
  rows_json TEXT NOT NULL, payload_hash TEXT NOT NULL, created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL, approved_at TEXT, canceled_at TEXT, completed_at TEXT,
  rejected_at TEXT, terminal_note TEXT NOT NULL DEFAULT '');
CREATE TABLE order_stations (order_id TEXT NOT NULL, station_id TEXT NOT NULL,
  net_delta INTEGER NOT NULL, direction TEXT NOT NULL, amount INTEGER NOT NULL,
  seq INTEGER NOT NULL, commit_status TEXT NOT NULL DEFAULT 'pending',
  release_status TEXT NOT NULL DEFAULT 'none', settle_status TEXT NOT NULL DEFAULT 'none',
  post_status TEXT NOT NULL DEFAULT 'none', attempts INTEGER NOT NULL DEFAULT 0,
  last_error TEXT NOT NULL DEFAULT '', updated_at TEXT NOT NULL,
  PRIMARY KEY (order_id, station_id));
""")
        rows = '[{"from": "S1", "to": "S2", "minutes": 100}]'
        conn.execute("INSERT INTO orders(order_id,status,rows_json,payload_hash,created_at,"
                     "updated_at,approved_at,completed_at) VALUES"
                     " ('OLD-1','COMPLETED',?,'h1','2025-01-01T00:00:00Z',"
                     "'2025-01-01T00:00:00Z','2025-01-01T00:00:01Z',"
                     "'2025-01-01T00:00:02Z')", (rows,))
        conn.execute("INSERT INTO order_stations(order_id,station_id,net_delta,direction,"
                     "amount,seq,commit_status,settle_status,post_status,updated_at) VALUES"
                     " ('OLD-1','S1',-100,'out',100,0,'committed','settled','none',"
                     "'2025-01-01T00:00:00Z')")
        conn.execute("INSERT INTO order_stations(order_id,station_id,net_delta,direction,"
                     "amount,seq,commit_status,settle_status,post_status,updated_at) VALUES"
                     " ('OLD-1','S2',100,'in',100,1,'none','none','posted',"
                     "'2025-01-01T00:00:00Z')")
        conn.commit()
        conn.close()
        store = OperatorStore(str(db))
        kinds = {(r["kind"], r["order_id"]) for r in store.journal_rows(0)}
        self.assertIn(("ORDER_CREATED", "OLD-1"), kinds)
        self.assertIn(("ORDER_APPROVED", "OLD-1"), kinds)
        self.assertIn(("SETTLE_CONFIRMED", "OLD-1"), kinds)
        self.assertIn(("POST_CONFIRMED", "OLD-1"), kinds)
        store.close()


class ReconciliationRestartAndStabilityTests(unittest.TestCase):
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
            try:
                s.stop()
            except Exception:  # noqa: BLE001
                pass
        self._tmp.cleanup()

    def test_operator_restart_while_waiting_then_finishes_same_id(self):
        self.s3.stop()
        r = self.op.client.reconcile_start("R-RESTART")
        self.assertEqual(r["status"], "WAITING")
        progress_before = r["progress"]["waiting"]["stations"]
        # 运营员重启：对账单编号与等待进度持久化
        self.op.restart()
        got = self.op.client.reconcile_get("R-RESTART")
        self.assertEqual(got["status"], "WAITING")
        self.assertEqual([w["station_id"] for w in got["progress"]["waiting"]["stations"]],
                         [w["station_id"] for w in progress_before])
        self.s3.restart()
        done = self.op.client.reconcile_resume("R-RESTART")
        self.assertEqual(done["status"], "COMPLETED")
        self.assertTrue(done["statement"]["totals"]["identity_holds"])
        # 再重启运营员，同号查询仍是同一份 statement
        self.op.restart()
        self.assertEqual(self.op.client.reconcile_get("R-RESTART")["statement"],
                         done["statement"])

    def test_statement_is_immutable_after_more_writes(self):
        r = self.op.client.reconcile_start("R-FIX")
        self.assertEqual(r["status"], "COMPLETED")
        st = r["statement"]
        self.s1.client.register_experiment("EXP-LATE", 123)
        self.op.client.create_order("T-LATE", [{"from": "S2", "to": "S3", "minutes": 11}])
        self.op.client.advance_order("T-LATE")
        self.assertEqual(self.op.client.reconcile_get("R-FIX")["statement"], st)


class ReconciliationSafetyTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.s1 = StationHarness(self.tmp, "S1", 1000)
        self.s2 = StationHarness(self.tmp, "S2", 500)
        self.op = OperatorHarness(self.tmp, [self.s1, self.s2])

    def tearDown(self):
        self.op.stop()
        for s in (self.s1, self.s2):
            try:
                s.stop()
            except Exception:  # noqa: BLE001
                pass
        self._tmp.cleanup()

    def test_station_rejects_since_beyond_local_history(self):
        with self.assertRaises(ApiError) as cm:
            self.s1.client.checkpoint("R-BAD", since=999)
        self.assertEqual(cm.exception.code, "SINCE_BEYOND_LOCAL_HISTORY")
        # 对账方把这种站视为无法确认，保持等待而不是结单
        r = self.op.client.reconcile_start("R-BAD", since={"S1": 999})
        self.assertEqual(r["status"], "WAITING")
        states = {w["station_id"]: w for w in r["progress"]["waiting"]["stations"]}
        self.assertEqual(states["S1"]["state"], "error")
        self.assertEqual(states["S1"]["code"], "SINCE_BEYOND_LOCAL_HISTORY")
