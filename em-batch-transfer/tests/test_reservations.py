"""电镜预约 + 跨站改签 + 站端核销的端到端测试。

全部使用真实 HTTP（127.0.0.1 随机端口）与真实 SQLite，服务跑在后台线程；
覆盖：
- 带时区整分钟半开区间、相邻不冲突、时区等价、已核销时段仍占用；
- 预约号/站点/时段/确认凭据，请求号幂等与同号异参拒绝；
- 跨站改签成功路径（新确认、旧凭据失效、原时段释放、改回原站只认最新确认）；
- 目标冲突保留原预约；等长/异站校验；
- 改签与核销竞态（核销先赢→改签失败+目标释放；交出先赢→旧凭据即刻失效）；
- 目标锁定在等待期间不可售卖；断联/响应丢失/双端重启后凭原请求号收敛；
- 站端离线核销、不足分钟/实验号冲突失败且预约可用、请求号重放；
- 与现有台账/调拨/对账/CLI 的集成；并发下同一预约只核销一次、时段不超卖。
"""
from __future__ import annotations

import io
import json
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from emalliance.client import ApiError, TransportError  # noqa: E402
from emalliance import ctl  # noqa: E402
from _util import OperatorHarness, StationHarness  # noqa: E402

# 固定的带时区整分钟时段（每个测试方法各自重建临时库，可重复使用）
SLOT_A = ("2027-03-15T09:00+08:00", "2027-03-15T10:00+08:00")   # S1 主时段 60m
SLOT_ADJ = ("2027-03-15T10:00+08:00", "2027-03-15T11:00+08:00")  # 与 A 首尾相接
SLOT_OVERLAP = ("2027-03-15T09:30+08:00", "2027-03-15T10:30+08:00")
SLOT_UTC_EQ = ("2027-03-15T01:00:00Z", "2027-03-15T02:00:00Z")   # == SLOT_A 绝对时刻
SLOT_B = ("2027-03-16T09:00+08:00", "2027-03-16T10:00+08:00")    # S2 目标时段
SLOT_B2 = ("2027-03-17T09:00+08:00", "2027-03-17T10:00+08:00")   # 改回 S1 的新时段
SLOT_LONG = ("2027-03-16T09:00+08:00", "2027-03-16T10:30+08:00")  # 90m，不等长


def book(op_client, request_id, station, slot=SLOT_A, expect_status=(201, 200)):
    status, body = op_client.booking_create({
        "request_id": request_id, "station_id": station,
        "start": slot[0], "end": slot[1]})
    assert status in expect_status, (status, body)
    return body


def reschedule(op_client, request_id, rid, token, target, slot=SLOT_B):
    return op_client.reschedule_create({
        "request_id": request_id, "reservation_id": rid,
        "confirmation": token, "target_station": target,
        "start": slot[0], "end": slot[1]})


class ReservationBookingTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.s1 = StationHarness(self.tmp, "S1", 1000)
        self.s2 = StationHarness(self.tmp, "S2", 500)
        self.op = OperatorHarness(self.tmp, [self.s1, self.s2])

    def tearDown(self):
        self.op.stop()
        self.s1.stop()
        self.s2.stop()
        self._tmp.cleanup()

    def test_booking_returns_id_station_slot_credential_and_no_minute_movement(self):
        body = book(self.op.client, "BK-1", "S1")
        self.assertEqual(body["status"], "SUCCEEDED")
        rid, token = body["reservation_id"], body["confirmation_token"]
        self.assertTrue(rid.startswith("R-"))
        self.assertTrue(token.startswith("conf_"))
        self.assertEqual(body["station_id"], "S1")
        self.assertEqual(body["slot"]["duration_min"], 60)
        self.assertEqual(body["confirmation"]["version"], 1)
        self.assertEqual(body["confirmation"]["token"], token)

        # 建约不扣分钟：时段占用与分钟余额是两条约束
        acc = self.s1.client.account()
        self.assertEqual((acc["available_minutes"], acc["registered_minutes"]), (1000, 0))

        # 站端权威记录为 BOOKED 且持有同一凭据
        sv = self.s1.client.reservation_state(rid)
        self.assertEqual(sv["state"], "BOOKED")
        self.assertEqual(sv["confirmation"]["token"], token)

        # 运营端查询会向站端同步，可见当前确认
        q = self.op.client.reservation_get(rid)
        self.assertTrue(q["sync"]["synced"])
        self.assertEqual(q["state"], "BOOKED")
        self.assertEqual(q["confirmation"]["token"], token)
        self.assertEqual(q["station_id"], "S1")

        # 请求号查询可见已办结原结果
        req = self.op.client.booking_get("BK-1")
        self.assertEqual(req["status"], "SUCCEEDED")
        self.assertEqual(req["result"]["confirmation_token"], token)

    def test_timezone_whole_minute_half_open_and_adjacent(self):
        b1 = book(self.op.client, "BK-TZ1", "S1", SLOT_A)
        # 首尾相接：[09:00,10:00) 与 [10:00,11:00) 不冲突
        b2 = book(self.op.client, "BK-TZ2", "S1", SLOT_ADJ)
        self.assertNotEqual(b1["reservation_id"], b2["reservation_id"])

        # 半开区间重叠 -> 冲突
        with self.assertRaises(ApiError) as cm:
            book(self.op.client, "BK-TZ3", "S1", SLOT_OVERLAP)
        self.assertEqual(cm.exception.code, "SLOT_CONFLICT")
        self.assertEqual(cm.exception.details["conflicting_reservation_id"],
                         b1["reservation_id"])

        # 不同时区表达同一绝对时刻 -> 同样冲突
        with self.assertRaises(ApiError) as cm:
            book(self.op.client, "BK-TZ4", "S1", SLOT_UTC_EQ)
        self.assertEqual(cm.exception.code, "SLOT_CONFLICT")

        # 非整分钟 / 无时区 / 区间反向 均 400
        for bad, code in [
            (("2027-03-15T09:00:30+08:00", "2027-03-15T10:00+08:00"), "NOT_WHOLE_MINUTE"),
            (("2027-03-15T09:00", "2027-03-15T10:00"), "TIMEZONE_REQUIRED"),
            (("2027-03-15T10:00+08:00", "2027-03-15T09:00+08:00"), "BAD_SLOT_RANGE"),
        ]:
            with self.assertRaises(ApiError) as cm:
                self.op.client.booking_create(
                    {"request_id": f"BK-BAD-{code}", "station_id": "S1",
                     "start": bad[0], "end": bad[1]})
            self.assertEqual(cm.exception.status, 400, msg=(code, cm.exception))
            self.assertEqual(cm.exception.code, code)

        # 未知站点
        with self.assertRaises(ApiError) as cm:
            book(self.op.client, "BK-UNKNOWN", "SX", SLOT_A)
        self.assertEqual(cm.exception.code, "UNKNOWN_STATION")

    def test_booking_request_idempotent_same_params_and_rejects_changed(self):
        b1 = book(self.op.client, "BK-DUP", "S1", SLOT_A)
        st, b2 = self.op.client.booking_create({
            "request_id": "BK-DUP", "station_id": "S1",
            "start": SLOT_A[0], "end": SLOT_A[1]})
        self.assertEqual(st, 200)
        self.assertTrue(b2["duplicate"])
        self.assertEqual(b2["reservation_id"], b1["reservation_id"])
        self.assertEqual(b2["confirmation_token"], b1["confirmation_token"])

        # 同号异时段 / 异站 -> 拒绝
        with self.assertRaises(ApiError) as cm:
            self.op.client.booking_create({
                "request_id": "BK-DUP", "station_id": "S1",
                "start": SLOT_ADJ[0], "end": SLOT_ADJ[1]})
        self.assertEqual(cm.exception.code, "REQUEST_CONTENT_CONFLICT")
        with self.assertRaises(ApiError) as cm:
            self.op.client.booking_create({
                "request_id": "BK-DUP", "station_id": "S2",
                "start": SLOT_A[0], "end": SLOT_A[1]})
        self.assertEqual(cm.exception.code, "REQUEST_CONTENT_CONFLICT")

        # 站端只有一条预约行，凭据未被重签
        rows = self.s1.client.list_reservations()["reservations"]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["confirmation"]["token"], b1["confirmation_token"])

    def test_verified_slot_still_occupies_calendar(self):
        b = book(self.op.client, "BK--VER", "S1", SLOT_A)
        rid, tok = b["reservation_id"], b["confirmation_token"]
        st, v = self.s1.client.reservation_verify(rid, {
            "request_id": "VR-1", "confirmation": tok, "experiment_id": "EXP-VER"})
        self.assertEqual(st, 201)
        self.assertEqual(v["state"], "VERIFIED")

        # 已核销时段仍占用：同段再约冲突；同号重试该失败得到原结论
        with self.assertRaises(ApiError) as cm:
            book(self.op.client, "BK-RESELL", "S1", SLOT_A)
        self.assertEqual(cm.exception.code, "SLOT_CONFLICT")
        with self.assertRaises(ApiError) as cm2:
            book(self.op.client, "BK-RESELL", "S1", SLOT_A)
        self.assertEqual(cm2.exception.code, "SLOT_CONFLICT")

        # 相邻时段仍可约
        b_adj = book(self.op.client, "BK-ADJ-AFTER", "S1", SLOT_ADJ)
        self.assertEqual(b_adj["status"], "SUCCEEDED")

    def test_concurrent_bookings_same_slot_exactly_one_succeeds(self):
        outcomes = []

        def one(i):
            try:
                st, body = self.op.client.booking_create({
                    "request_id": f"BK-CONC-{i}", "station_id": "S1",
                    "start": SLOT_A[0], "end": SLOT_A[1]})
                outcomes.append(("ok", st, body["reservation_id"]))
            except ApiError as e:
                outcomes.append(("err", e.code))

        with ThreadPoolExecutor(max_workers=12) as ex:
            list(ex.map(one, range(12)))
        ok = [o for o in outcomes if o[0] == "ok"]
        conflict = [o for o in outcomes if o[0] == "err" and o[1] == "SLOT_CONFLICT"]
        self.assertEqual(len(ok), 1, outcomes)
        self.assertEqual(len(conflict), 11, outcomes)
        # 站端该时段只有一个占用行（用成功者的预约号反查其时段起点）
        winner = self.op.client.reservation_get(ok[0][2])
        start_min = winner["slot"]["start_min"]
        slot_rows = [r for r in self.s1.client.list_reservations()["reservations"]
                     if r["slot"]["start_min"] == start_min]
        self.assertEqual(len(slot_rows), 1)
        self.assertEqual(slot_rows[0]["state"], "BOOKED")

    def test_post_reservations_collection_alias_creates_booking(self):
        # RESTful 别名：POST /api/reservations 与 POST /api/bookings 等价
        status, body = self.op.client.http.request("POST", "/api/reservations", {
            "request_id": "BK-ALIAS", "station_id": "S2",
            "start": SLOT_B[0], "end": SLOT_B[1]})
        self.assertEqual(status, 201)
        self.assertEqual(body["station_id"], "S2")
        self.assertTrue(body["reservation_id"].startswith("R-"))
        self.assertTrue(body["confirmation_token"].startswith("conf_"))
        self.assertEqual(self.s2.client.reservation_state(body["reservation_id"])["state"],
                         "BOOKED")

    def test_concurrent_duplicate_same_request_id_converges_to_one_booking(self):
        results = []
        barrier = threading.Barrier(2)

        def call():
            barrier.wait()
            try:
                st, body = self.op.client.booking_create({
                    "request_id": "BK-SAME-CONC", "station_id": "S1",
                    "start": SLOT_A[0], "end": SLOT_A[1]})
                results.append((st, body.get("reservation_id"),
                                 body.get("confirmation_token")))
            except ApiError as e:
                results.append(("err", e.code, None))

        with ThreadPoolExecutor(max_workers=2) as ex:
            futs = [ex.submit(call) for _ in range(2)]
            for f in futs:
                f.result()
        ok = [r for r in results if r[0] in (200, 201)]
        self.assertEqual(len(ok), 2, results)
        self.assertEqual(len({r[1] for r in ok}), 1)
        self.assertEqual(len({r[2] for r in ok}), 1)
        # 站端只有一条预约、一个凭据
        rows = self.s1.client.list_reservations()["reservations"]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["confirmation"]["token"], ok[0][2])


class RescheduleFlowTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.s1 = StationHarness(self.tmp, "S1", 1000)
        self.s2 = StationHarness(self.tmp, "S2", 500)
        self.s3 = StationHarness(self.tmp, "S3", 300)
        self.op = OperatorHarness(self.tmp, [self.s1, self.s2, self.s3])

    def tearDown(self):
        self.op.stop()
        self.s1.stop()
        self.s2.stop()
        self.s3.stop()
        self._tmp.cleanup()

    def _book_s1(self, req="BK-R", slot=SLOT_A):
        b = book(self.op.client, req, "S1", slot)
        return b["reservation_id"], b["confirmation_token"]

    def test_reschedule_happy_path_new_confirmation_and_slot_freed(self):
        rid, tok = self._book_s1("BK-RS1")
        st, rs = reschedule(self.op.client, "RS-1", rid, tok, "S2", SLOT_B)
        self.assertEqual(st, 200, rs)
        self.assertEqual(rs["status"], "SUCCEEDED")
        self.assertEqual(rs["phase"], "DONE")
        self.assertEqual(rs["from_station"], "S1")
        self.assertEqual(rs["to_station"], "S2")
        new_tok = rs["confirmation_token"]
        self.assertNotEqual(new_tok, tok)
        self.assertEqual(rs["confirmation"]["version"], 2)

        # 运营查询已同步到新站与新确认
        q = self.op.client.reservation_get(rid)
        self.assertTrue(q["sync"]["synced"])
        self.assertEqual(q["station_id"], "S2")
        self.assertEqual(q["state"], "BOOKED")
        self.assertEqual(q["confirmation"]["token"], new_tok)

        # 原站：资格已交出、旧凭据失效、原时段释放
        sv1 = self.s1.client.reservation_state(rid)
        self.assertEqual(sv1["state"], "SURRENDERED")
        self.assertIsNone(sv1["confirmation"])
        with self.assertRaises(ApiError) as cm:
            self.s1.client.reservation_verify(rid, {
                "request_id": "VR-OLD", "confirmation": tok, "experiment_id": "EXP-OLD"})
        self.assertEqual(cm.exception.code, "CONFIRMATION_INVALID")

        # 原时段可被新预约购买
        reb = book(self.op.client, "BK-REB", "S1", SLOT_A)
        self.assertEqual(reb["status"], "SUCCEEDED")
        self.assertNotEqual(reb["reservation_id"], rid)

        # 目标时段已属新预约，他人不能重叠购买
        with self.assertRaises(ApiError) as cm:
            book(self.op.client, "BK-TARGET-INTR", "S2", SLOT_B)
        self.assertEqual(cm.exception.code, "SLOT_CONFLICT")

        # 新确认在目标站可核销，扣时长并进入现有台账
        st, v = self.s2.client.reservation_verify(rid, {
            "request_id": "VR-NEW", "confirmation": new_tok, "experiment_id": "EXP-MOVE"})
        self.assertEqual(st, 201)
        self.assertEqual(v["minutes"], 60)
        self.assertEqual((v["available_minutes"], v["registered_minutes"]), (440, 60))
        exps = {e["experiment_id"]: e["minutes"]
                for e in self.s2.client.experiments()["experiments"]}
        self.assertEqual(exps.get("EXP-MOVE"), 60)

        # 改签请求同号重试得到同一新确认（原办理结果）
        st2, rs2 = reschedule(self.op.client, "RS-1", rid, tok, "S2", SLOT_B)
        self.assertEqual(st2, 200)
        self.assertTrue(rs2["duplicate"])
        self.assertEqual(rs2["confirmation_token"], new_tok)

    def test_target_conflict_fails_and_original_remains_usable(self):
        # 目标时段先被另一预约占据
        tgt = book(self.op.client, "BK-TGT", "S2", SLOT_B)
        rid, tok = self._book_s1("BK-ORIG")

        with self.assertRaises(ApiError) as cm:
            reschedule(self.op.client, "RS-CONF", rid, tok, "S2", SLOT_B)
        self.assertEqual(cm.exception.status, 409)
        self.assertEqual(cm.exception.code, "SLOT_CONFLICT")

        # 请求记录为确定性失败；同号重试返回同一失败；同号异参拒绝
        req = self.op.client.reschedule_get("RS-CONF")
        self.assertEqual(req["status"], "FAILED")
        self.assertEqual(req["error"]["code"], "SLOT_CONFLICT")
        with self.assertRaises(ApiError) as cm2:
            reschedule(self.op.client, "RS-CONF", rid, tok, "S2", SLOT_B)
        self.assertEqual(cm2.exception.code, "SLOT_CONFLICT")
        with self.assertRaises(ApiError) as cm3:
            reschedule(self.op.client, "RS-CONF", rid, tok, "S3", SLOT_B)
        self.assertEqual(cm3.exception.code, "REQUEST_CONTENT_CONFLICT")

        # 原预约仍在原站 BOOKED，当前确认不变，可正常核销
        q = self.op.client.reservation_get(rid)
        self.assertEqual(q["station_id"], "S1")
        self.assertEqual(q["state"], "BOOKED")
        self.assertEqual(q["confirmation"]["token"], tok)
        st, v = self.s1.client.reservation_verify(rid, {
            "request_id": "VR-ORIG", "confirmation": tok, "experiment_id": "EXP-ORIG"})
        self.assertEqual(st, 201)
        self.assertEqual(v["state"], "VERIFIED")
        # 目标预约未受影响
        self.assertEqual(self.s2.client.reservation_state(tgt["reservation_id"])["state"],
                         "BOOKED")

    def test_reschedule_requires_other_station_and_equal_length(self):
        rid, tok = self._book_s1("BK-VAL")
        with self.assertRaises(ApiError) as cm:
            reschedule(self.op.client, "RS-SAME", rid, tok, "S1", SLOT_B)
        self.assertEqual(cm.exception.code, "RESCHEDULE_SAME_STATION")
        with self.assertRaises(ApiError) as cm:
            reschedule(self.op.client, "RS-LONG", rid, tok, "S2", SLOT_LONG)
        self.assertEqual(cm.exception.code, "DURATION_MISMATCH")
        with self.assertRaises(ApiError) as cm:
            reschedule(self.op.client, "RS-UNK", rid, tok, "SX", SLOT_B)
        self.assertEqual(cm.exception.code, "UNKNOWN_STATION")
        with self.assertRaises(ApiError) as cm:
            self.op.client.reschedule_create({
                "request_id": "RS-NOCONF", "reservation_id": rid,
                "confirmation": "", "target_station": "S2",
                "start": SLOT_B[0], "end": SLOT_B[1]})
        self.assertEqual(cm.exception.code, "BAD_REQUEST")
        # 校验失败不得留下在途改签
        self.assertIsNone(self.op.client.reservation_get(rid).get("pending_reschedule"))

    def test_verify_first_race_wins_reschedule_fails_target_released(self):
        rid, tok = self._book_s1("BK-RACE0")
        # 原站先核销成功
        st, v = self.s1.client.reservation_verify(rid, {
            "request_id": "VR-WIN", "confirmation": tok, "experiment_id": "EXP-WIN"})
        self.assertEqual(st, 201)

        with self.assertRaises(ApiError) as cm:
            reschedule(self.op.client, "RS-RACE", rid, tok, "S2", SLOT_B)
        self.assertEqual(cm.exception.code, "RESCHEDULE_VERIFIED_FIRST")
        self.assertEqual(cm.exception.details["experiment_id"], "EXP-WIN")

        rs = self.op.client.reschedule_get("RS-RACE")
        self.assertEqual(rs["status"], "FAILED")
        self.assertEqual(rs["phase"], "FAILED")
        self.assertEqual(rs["error"]["code"], "RESCHEDULE_VERIFIED_FIRST")

        # 目标锁定已补偿释放：目标时段可重新预约
        new_tgt = book(self.op.client, "BK-AFTER-RACE", "S2", SLOT_B)
        self.assertEqual(new_tgt["status"], "SUCCEEDED")

        # 预约查询同步出核销结果；原站账已扣
        q = self.op.client.reservation_get(rid)
        self.assertEqual(q["state"], "VERIFIED")
        self.assertEqual(q["verification"]["experiment_id"], "EXP-WIN")
        acc = self.s1.client.account()
        self.assertEqual((acc["available_minutes"], acc["registered_minutes"]), (940, 60))

    def test_target_hold_blocks_sales_while_source_unreachable_then_resume(self):
        rid, tok = self._book_s1("BK-WAIT")
        self.s1.stop()  # 原站不可达：hold 目标可成功，surrender 结果未明

        st, rs = reschedule(self.op.client, "RS-WAIT", rid, tok, "S2", SLOT_B)
        self.assertEqual(st, 202)
        self.assertEqual(rs["status"], "PENDING")
        self.assertEqual(rs["phase"], "TARGET_HELD")

        # 等待期间目标时段的 HOLDING 行挡住一切重叠预约
        with self.assertRaises(ApiError) as cm:
            book(self.op.client, "BK-INTRUDE", "S2", SLOT_B)
        self.assertEqual(cm.exception.code, "SLOT_CONFLICT")
        wait_req = self.op.client.reschedule_get("RS-WAIT")
        self.assertEqual(wait_req["status"], "PENDING")

        # 原站用同一数据库重启，凭原请求号续办收敛
        self.s1.restart()
        done = self.op.client.reschedule_advance("RS-WAIT")
        self.assertEqual(done["status"], "SUCCEEDED", done)
        new_tok = done["confirmation_token"]
        self.assertTrue(new_tok)
        self.assertEqual(self.s1.client.reservation_state(rid)["state"], "SURRENDERED")
        st, v = self.s2.client.reservation_verify(rid, {
            "request_id": "VR-WAIT", "confirmation": new_tok, "experiment_id": "EXP-WAIT"})
        self.assertEqual(st, 201)

        # advance-all 对已办结请求幂等
        allr = self.op.client.reschedule_advance_all()
        self.assertEqual(allr["reschedules"], [])  # 无 PENDING

    def test_surrender_response_drop_revokes_old_credential_immediately_and_converges(self):
        rid, tok = self._book_s1("BK-DROP-S")
        self.s1.client.fault_control(drop_next=1, match="surrender")
        st, rs = reschedule(self.op.client, "RS-DROPS", rid, tok, "S2", SLOT_B)
        self.assertEqual(st, 202)
        self.assertEqual(rs["status"], "PENDING")

        # 站端实际已交出资格：旧凭据立刻失效（不必等运营员续办）
        with self.assertRaises(ApiError) as cm:
            self.s1.client.reservation_verify(rid, {
                "request_id": "VR-IMM", "confirmation": tok, "experiment_id": "EXP-IMM"})
        self.assertEqual(cm.exception.code, "CONFIRMATION_INVALID")

        self.s1.client.fault_control(reset=True)
        done = self.op.client.reschedule_advance("RS-DROPS")
        self.assertEqual(done["status"], "SUCCEEDED", done)
        # 同号重发得到同一新确认
        st2, rs2 = reschedule(self.op.client, "RS-DROPS", rid, tok, "S2", SLOT_B)
        self.assertEqual(rs2["confirmation_token"], done["confirmation_token"])
        self.assertEqual(self.s1.client.reservation_state(rid)["state"], "SURRENDERED")

    def test_activate_response_drop_retries_same_credential(self):
        rid, tok = self._book_s1("BK-DROP-A")
        self.s2.client.fault_control(drop_next=1, match="activate")
        st, rs = reschedule(self.op.client, "RS-DROPA", rid, tok, "S2", SLOT_B)
        self.assertEqual(st, 202)
        self.assertEqual(rs["phase"], "SURRENDERED")

        # 站端已签发并落库的新凭据（响应丢失）
        station_view = self.s2.client.reservation_state(rid)
        minted = station_view["confirmation"]["token"]
        self.assertTrue(minted)

        self.s2.client.fault_control(reset=True)
        done = self.op.client.reschedule_advance("RS-DROPA")
        self.assertEqual(done["status"], "SUCCEEDED", done)
        self.assertEqual(done["confirmation_token"], minted)
        # 站端确认版本仍为 2，没有重签
        self.assertEqual(self.s2.client.reservation_state(rid)["confirmation"]["version"], 2)

    def test_operator_restart_continues_pending_reschedule_by_request_id(self):
        rid, tok = self._book_s1("BK-OPRESTART")
        self.s1.client.fault_control(drop_next=1, match="surrender")
        st, rs = reschedule(self.op.client, "RS-OPRE", rid, tok, "S2", SLOT_B)
        self.assertEqual(st, 202)
        self.op.restart()  # 运营员进程/库重启；请求行与阶段持久化
        # 重启后客户端是新的，凭原请求号续办
        done = self.op.client.reschedule_advance("RS-OPRE")
        self.assertEqual(done["status"], "SUCCEEDED", done)
        self.assertEqual(self.s2.client.reservation_state(rid)["state"], "BOOKED")
        # 查询预约仍能看到新确认
        q = self.op.client.reservation_get(rid)
        self.assertEqual(q["state"], "BOOKED")
        self.assertEqual(q["confirmation"]["token"], done["confirmation_token"])

    def test_move_back_to_original_station_only_latest_confirmation_works(self):
        rid, c1 = self._book_s1("BK-BACK")
        # S1 -> S2
        _st, rs1 = reschedule(self.op.client, "RS-BACK1", rid, c1, "S2", SLOT_B)
        c2 = rs1["confirmation_token"]
        # S2 -> S1 的另一个时段（改回原站）
        _st, rs2 = reschedule(self.op.client, "RS-BACK2", rid, c2, "S1", SLOT_B2)
        c3 = rs2["confirmation_token"]
        self.assertNotIn(c3, (c1, c2))
        self.assertEqual(rs2["confirmation"]["version"], 3)

        # 三版凭据中只有最新 C3 可用
        for old_tok, station, code in [
                (c1, self.s1, "CONFIRMATION_INVALID"),
                (c2, self.s2, "CONFIRMATION_INVALID")]:
            with self.assertRaises(ApiError) as cm:
                station.client.reservation_verify(rid, {
                    "request_id": f"VR-OLD-{old_tok[-6:]}",
                    "confirmation": old_tok, "experiment_id": f"EXP-OLD-{old_tok[-6:]}"})
            self.assertEqual(cm.exception.code, code)

        st, v = self.s1.client.reservation_verify(rid, {
            "request_id": "VR-BACK-LATEST", "confirmation": c3,
            "experiment_id": "EXP-BACK"})
        self.assertEqual(st, 201)
        self.assertEqual(v["minutes"], 60)
        # 改回使用的新时段占用；最早的原时段早已释放且仍可约
        self.assertEqual(self.s1.client.reservation_state(rid)["slot"]["start_min"],
                         self._mins(SLOT_B2[0]))
        reb = book(self.op.client, "BK-ORIG-SLOT-FREE", "S1", SLOT_A)
        self.assertEqual(reb["status"], "SUCCEEDED")

    @staticmethod
    def _mins(iso_text: str) -> int:
        return int(datetime.fromisoformat(iso_text.replace("Z", "+00:00")).timestamp()) // 60


class VerificationAndLedgerTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self):
        for h in getattr(self, "_harnesses", []):
            h.stop()
        self._tmp.cleanup()

    def _setup(self, s1_minutes=1000, s2_minutes=500, stations=("S1", "S2")):
        self._harnesses = []
        sts = []
        mins = {"S1": s1_minutes, "S2": s2_minutes, "S3": 300}
        for sid in stations:
            h = StationHarness(self.tmp, sid, mins.get(sid, 1000))
            sts.append(h)
            self._harnesses.append(h)
        self.op = OperatorHarness(self.tmp, sts)
        self._harnesses.append(self.op)
        self.s1 = next(h for h in sts if h.station_id == "S1")
        self.s2 = next((h for h in sts if h.station_id == "S2"), None)
        return self.op.client, self.s1.client

    def test_station_offline_verify_then_operator_restart_syncs_result(self):
        opc, s1c = self._setup()
        b = book(opc, "BK-OFF", "S1", SLOT_A)
        rid, tok = b["reservation_id"], b["confirmation_token"]
        self.op.stop()  # 运营端不可达：值班员直接在本站核销
        st, v = s1c.reservation_verify(rid, {
            "request_id": "VR-OFF", "confirmation": tok, "experiment_id": "EXP-OFF"})
        self.assertEqual(st, 201)
        self.assertEqual(v["state"], "VERIFIED")
        self.assertEqual(v["available_minutes"], 940)
        exps = [e["experiment_id"] for e in s1c.experiments()["experiments"]]
        self.assertIn("EXP-OFF", exps)

        self.op.restart()
        q = self.op.client.reservation_get(rid)
        self.assertTrue(q["sync"]["synced"])
        self.assertEqual(q["state"], "VERIFIED")
        self.assertEqual(q["verification"]["experiment_id"], "EXP-OFF")

    def test_insufficient_minutes_fails_and_reservation_stays_usable(self):
        opc, s1c = self._setup(s1_minutes=30)  # 余额不足 60 分钟
        b = book(opc, "BK-POOR", "S1", SLOT_A)
        rid, tok = b["reservation_id"], b["confirmation_token"]
        with self.assertRaises(ApiError) as cm:
            s1c.reservation_verify(rid, {
                "request_id": "VR-POOR", "confirmation": tok, "experiment_id": "EXP-POOR"})
        self.assertEqual(cm.exception.code, "INSUFFICIENT_MINUTES")
        # 预约仍可用、凭据仍有效、账未动
        sv = s1c.reservation_state(rid)
        self.assertEqual(sv["state"], "BOOKED")
        self.assertEqual(sv["confirmation"]["token"], tok)
        self.assertEqual(s1c.account()["available_minutes"], 30)
        # 同核销请求号重试得到同一失败
        with self.assertRaises(ApiError) as cm2:
            s1c.reservation_verify(rid, {
                "request_id": "VR-POOR", "confirmation": tok, "experiment_id": "EXP-POOR"})
        self.assertEqual(cm2.exception.code, "INSUFFICIENT_MINUTES")

        # 现有调拨原入口给本站净转入 100 分钟后，新请求号核销成功
        st, _o = opc.create_order("T-TOPUP", [{"from": "S2", "to": "S1", "minutes": 100}])
        self.assertIn(st, (200, 201))
        snap = opc.advance_order("T-TOPUP")
        self.assertEqual(snap["status"], "COMPLETED")
        self.assertEqual(s1c.account()["available_minutes"], 130)
        st, v = s1c.reservation_verify(rid, {
            "request_id": "VR-POOR-2", "confirmation": tok, "experiment_id": "EXP-POOR-OK"})
        self.assertEqual(st, 201)
        self.assertEqual(v["available_minutes"], 70)
        self.assertEqual(v["registered_minutes"], 60)

    def test_experiment_id_conflict_fails_but_reservation_remains(self):
        opc, s1c = self._setup(s1_minutes=1000)
        # 正常实验登记原入口先占用实验编号
        r = s1c.register_experiment("EXP-DUP", 60)
        self.assertFalse(r["duplicate"])
        b = book(opc, "BK-DUP", "S1", SLOT_A)
        rid, tok = b["reservation_id"], b["confirmation_token"]

        with self.assertRaises(ApiError) as cm:
            s1c.reservation_verify(rid, {
                "request_id": "VR-DUP", "confirmation": tok, "experiment_id": "EXP-DUP"})
        self.assertEqual(cm.exception.code, "EXPERIMENT_ID_CONFLICT")
        # 预约仍可用，台账只含正常登记那一笔
        self.assertEqual(s1c.reservation_state(rid)["state"], "BOOKED")
        acc = s1c.account()
        self.assertEqual((acc["available_minutes"], acc["registered_minutes"]), (940, 60))

        # 换未占用实验编号 + 新请求号 -> 成功，台账两笔可查
        st, v = s1c.reservation_verify(rid, {
            "request_id": "VR-DUP-OK", "confirmation": tok, "experiment_id": "EXP-RES"})
        self.assertEqual(st, 201)
        self.assertEqual((v["available_minutes"], v["registered_minutes"]), (880, 120))
        ids = {e["experiment_id"] for e in s1c.experiments()["experiments"]}
        self.assertEqual(ids, {"EXP-DUP", "EXP-RES"})

    def test_verify_request_idempotency_and_single_verification(self):
        opc, s1c = self._setup()
        b = book(opc, "BK-IDEM", "S1", SLOT_A)
        rid, tok = b["reservation_id"], b["confirmation_token"]
        payload = {"request_id": "VR-IDEM", "confirmation": tok, "experiment_id": "EXP-IDEM"}
        st, v1 = s1c.reservation_verify(rid, payload)
        self.assertEqual(st, 201)
        # 同请求号同参重试：原结果，不重复扣账
        st2, v2 = s1c.reservation_verify(rid, payload)
        self.assertEqual(st2, 200)
        self.assertTrue(v2["duplicate"])
        self.assertEqual(v2["available_minutes"], v1["available_minutes"])
        self.assertEqual(s1c.account()["registered_minutes"], 60)
        # 同请求号异参 -> 拒绝
        with self.assertRaises(ApiError) as cm:
            s1c.reservation_verify(rid, {
                "request_id": "VR-IDEM", "confirmation": tok, "experiment_id": "EXP-OTHER"})
        self.assertEqual(cm.exception.code, "REQUEST_CONTENT_CONFLICT")
        # 换请求号复用已消费凭据 -> 同一预约只能核销一次
        with self.assertRaises(ApiError) as cm2:
            s1c.reservation_verify(rid, {
                "request_id": "VR-AGAIN", "confirmation": tok, "experiment_id": "EXP-AGAIN"})
        self.assertEqual(cm2.exception.code, "RESERVATION_ALREADY_VERIFIED")
        self.assertEqual(s1c.account()["registered_minutes"], 60)

    def test_verify_response_drop_then_retry_converges_once(self):
        opc, s1c = self._setup()
        b = book(opc, "BK-DROPV", "S1", SLOT_A)
        rid, tok = b["reservation_id"], b["confirmation_token"]
        s1c.fault_control(drop_next=1, match="verify")
        with self.assertRaises(TransportError):
            s1c.reservation_verify(rid, {
                "request_id": "VR-DROP", "confirmation": tok, "experiment_id": "EXP-DROPV"})
        # 业务已落库
        self.assertEqual(s1c.account()["registered_minutes"], 60)
        s1c.fault_control(reset=True)
        st, v = s1c.reservation_verify(rid, {
            "request_id": "VR-DROP", "confirmation": tok, "experiment_id": "EXP-DROPV"})
        self.assertEqual(st, 200)
        self.assertTrue(v["duplicate"])
        self.assertEqual(s1c.account()["registered_minutes"], 60)
        self.assertEqual(len(s1c.experiments()["experiments"]), 1)

    def test_reconciliation_covers_reservation_experiment_and_identity(self):
        opc, s1c = self._setup(stations=("S1", "S2", "S3"))
        # S1 预约并核销（产生实验登记）
        b1 = book(opc, "BK-REC1", "S1", SLOT_A)
        s1c.reservation_verify(b1["reservation_id"], {
            "request_id": "VR-REC1", "confirmation": b1["confirmation_token"],
            "experiment_id": "EXP-REC-1"})
        # S1->S2 改签成功并在 S2 核销
        b2 = book(opc, "BK-REC2", "S1", SLOT_ADJ)
        _st, rs = reschedule(opc, "RS-REC", b2["reservation_id"],
                             b2["confirmation_token"], "S2", SLOT_B)
        self.assertEqual(rs["status"], "SUCCEEDED")
        self.s2.client.reservation_verify(b2["reservation_id"], {
            "request_id": "VR-REC2", "confirmation": rs["confirmation_token"],
            "experiment_id": "EXP-REC-2"})

        out = opc.reconcile_start("R-RES-1")
        self.assertEqual(out["status"], "COMPLETED", out)
        stmt = out["statement"]
        self.assertTrue(stmt["totals"]["identity_holds"])
        by_station = {s["station_id"]: s for s in stmt["stations"]}
        self.assertEqual(by_station["S1"]["registered_minutes"], 60)
        self.assertEqual(by_station["S2"]["registered_minutes"], 60)
        # 站端流水里能找到带预约引用的实验行（现有台账可对账）
        cp = s1c.http.request("POST", "/api/reconcile/checkpoint",
                              {"checkpoint_id": "R-RES-1", "since": 0})[1]
        notes = " ".join(r.get("note", "") for r in cp["rows"])
        self.assertIn(b1["reservation_id"], notes)
        # 同号再查返回同一份 statement
        again = opc.reconcile_get("R-RES-1")
        self.assertEqual(again["statement"]["reconciliation_id"], "R-RES-1")


class ConcurrencyRaceTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.s1 = StationHarness(self.tmp, "S1", 1_000_000)
        self.s2 = StationHarness(self.tmp, "S2", 1_000_000)
        self.op = OperatorHarness(self.tmp, [self.s1, self.s2])

    def tearDown(self):
        self.op.stop()
        self.s1.stop()
        self.s2.stop()
        self._tmp.cleanup()

    @staticmethod
    def _iso(base: datetime, delta_min: int) -> str:
        return (base + timedelta(minutes=delta_min)).isoformat(timespec="minutes")

    def test_station_surrender_vs_verify_atomic_race_many_rounds(self):
        """站端单事务守卫：同一预约的交出资格与核销并发，恰好一个成功。"""
        base = datetime(2028, 1, 1, 0, 0, tzinfo=timezone.utc)
        for i in range(16):
            rid = f"R-RACE-{i:03d}"
            start_min = 40_000_000 + i * 1000
            st, b = self.s1.client.reservation_create({
                "request_id": f"BK-RACE-{i}", "reservation_id": rid,
                "start_min": start_min, "end_min": start_min + 60, "tz": "+00:00"})
            self.assertEqual(st, 201)
            tok = b["confirmation"]["token"]
            barrier = threading.Barrier(2)
            out = {}

            def surrender():
                barrier.wait()
                try:
                    _s, r = self.s1.client.reservation_surrender(
                        rid, {"request_id": f"RS-RACE-{i}", "confirmation": tok})
                    out["s"] = "ok"
                except ApiError as e:
                    out["s"] = e.code

            def verify():
                barrier.wait()
                try:
                    _s, r = self.s1.client.reservation_verify(rid, {
                        "request_id": f"VR-RACE-{i}", "confirmation": tok,
                        "experiment_id": f"EXP-SR-{i}"})
                    out["v"] = "ok"
                except ApiError as e:
                    out["v"] = e.code

            with ThreadPoolExecutor(max_workers=2) as ex:
                f1 = ex.submit(surrender)
                f2 = ex.submit(verify)
                f1.result(); f2.result()

            self.assertIn(out["s"], ("ok", "RESERVATION_ALREADY_VERIFIED",
                                      "CONFIRMATION_INVALID", "RESERVATION_ALREADY_SURRENDERED"))
            self.assertIn(out["v"], ("ok", "CONFIRMATION_INVALID",
                                     "RESERVATION_ALREADY_VERIFIED"))
            state = self.s1.client.reservation_state(rid)["state"]
            if out["v"] == "ok":
                self.assertEqual(state, "VERIFIED")
                self.assertEqual(out["s"], "RESERVATION_ALREADY_VERIFIED")
            else:
                self.assertEqual(state, "SURRENDERED")
                self.assertEqual(out["s"], "ok")
                self.assertEqual(out["v"], "CONFIRMATION_INVALID")

    def test_end_to_end_reschedule_vs_verify_race_invariants(self):
        """运营端改签全流程与站端核销并发多轮：结局互斥且每个预约恰好核销一次。"""
        base_s1 = datetime(2028, 6, 1, 0, 0, tzinfo=timezone.utc)
        base_s2 = datetime(2028, 6, 2, 0, 0, tzinfo=timezone.utc)
        rounds = 10
        for i in range(rounds):
            s1_start = i * 240
            s2_start = i * 240
            b = book(self.op.client, f"BK-E2E-{i}", "S1",
                     (self._iso(base_s1, s1_start), self._iso(base_s1, s1_start + 60)))
            rid, tok = b["reservation_id"], b["confirmation_token"]
            target = (self._iso(base_s2, s2_start), self._iso(base_s2, s2_start + 60))
            barrier = threading.Barrier(2)
            out: dict = {}

            def do_rs():
                barrier.wait()
                try:
                    st, body = self.op.client.reschedule_create({
                        "request_id": f"RS-E2E-{i}", "reservation_id": rid,
                        "confirmation": tok, "target_station": "S2",
                        "start": target[0], "end": target[1]})
                    out["rs"] = ("ok", body)
                except ApiError as e:
                    out["rs"] = ("err", e)

            def do_vf():
                barrier.wait()
                try:
                    st, body = self.s1.client.reservation_verify(rid, {
                        "request_id": f"VR-E2E-{i}", "confirmation": tok,
                        "experiment_id": f"EXP-E2E-{i}"})
                    out["vf"] = ("ok", body)
                except ApiError as e:
                    out["vf"] = ("err", e)

            with ThreadPoolExecutor(max_workers=2) as ex:
                f1 = ex.submit(do_rs)
                f2 = ex.submit(do_vf)
                f1.result(); f2.result()

            rs_ok = out["rs"][0] == "ok" and out["rs"][1]["status"] == "SUCCEEDED"
            vf_ok = out["vf"][0] == "ok"
            self.assertNotEqual(rs_ok, vf_ok, msg=f"round {i}: {out}")

            q = self.op.client.reservation_get(rid)
            if vf_ok:
                self.assertFalse(rs_ok)
                self.assertEqual(out["rs"][1].code, "RESCHEDULE_VERIFIED_FIRST")
                self.assertEqual(q["state"], "VERIFIED")
                self.assertEqual(q["verification"]["experiment_id"], f"EXP-E2E-{i}")
                # 目标时段已释放，可再售
                reb = book(self.op.client, f"BK-E2E-FREE-{i}", "S2", target)
                self.assertEqual(reb["status"], "SUCCEEDED")
            else:
                self.assertTrue(rs_ok)
                self.assertEqual(out["vf"][1].code, "CONFIRMATION_INVALID")
                new_tok = out["rs"][1]["confirmation_token"]
                # 改签成功后在目标站完成唯一一次核销
                st, v = self.s2.client.reservation_verify(rid, {
                    "request_id": f"VR-E2E-AFTER-{i}", "confirmation": new_tok,
                    "experiment_id": f"EXP-E2E-MOVE-{i}"})
                self.assertEqual(st, 201)
                q2 = self.op.client.reservation_get(rid)
                self.assertEqual(q2["state"], "VERIFIED")
                self.assertEqual(q2["verification"]["experiment_id"],
                                 f"EXP-E2E-MOVE-{i}")


class ReservationCliTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.s1 = StationHarness(self.tmp, "S1", 1000)
        self.s2 = StationHarness(self.tmp, "S2", 500)
        self.op = OperatorHarness(self.tmp, [self.s1, self.s2])

    def tearDown(self):
        self.op.stop()
        self.s1.stop()
        self.s2.stop()
        self._tmp.cleanup()

    def _run(self, argv):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            rc = ctl.main(argv)
        return rc, out.getvalue(), err.getvalue()

    def test_cli_booking_reschedule_verify_query(self):
        rc, out, err = self._run(["booking-create", "--operator", self.op.url,
                                  "--request-id", "BK-CLI", "--station", "S1",
                                  "--start", SLOT_A[0], "--end", SLOT_A[1]])
        self.assertEqual(rc, 0, err)
        body = json.loads(out)
        rid, tok = body["reservation_id"], body["confirmation_token"]
        self.assertTrue(tok.startswith("conf_"))

        rc, out, err = self._run(["reschedule-create", "--operator", self.op.url,
                                 "--request-id", "RS-CLI", "--reservation-id", rid,
                                 "--confirmation", tok, "--target-station", "S2",
                                 "--start", SLOT_B[0], "--end", SLOT_B[1]])
        self.assertEqual(rc, 0, err)
        rs = json.loads(out)
        new_tok = rs["confirmation_token"]

        rc, out, err = self._run(["station-verify", "--url", self.s2.url,
                                  "--reservation-id", rid, "--request-id", "VR-CLI",
                                  "--confirmation", new_tok,
                                  "--experiment-id", "EXP-CLI"])
        self.assertEqual(rc, 0, err)
        self.assertIn('"state": "VERIFIED"', out)

        rc, out, _ = self._run(["reservation-get", "--operator", self.op.url,
                                "--reservation-id", rid])
        self.assertEqual(rc, 0)
        self.assertIn("EXP-CLI", out)

        rc, out, _ = self._run(["reschedule-get", "--operator", self.op.url,
                                "--request-id", "RS-CLI"])
        self.assertEqual(rc, 0)
        self.assertIn("SUCCEEDED", out)

        # 原 S1 时段已随改签释放；先重新占用，再用 CLI 重复预约触发冲突 -> rc=2
        book(self.op.client, "BK-CLI-REOCC", "S1", SLOT_A)
        rc, out, _ = self._run(["booking-create", "--operator", self.op.url,
                                "--request-id", "BK-CLI-CONF", "--station", "S1",
                                "--start", SLOT_A[0], "--end", SLOT_A[1]])
        self.assertEqual(rc, 2)
        self.assertIn("SLOT_CONFLICT", out)


if __name__ == "__main__":
    unittest.main(verbosity=2)
