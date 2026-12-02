"""运营端预约与跨站改签编排引擎。

职责与不变量
------------
- 运营端受理预约/改签/查询；每站一个 StationClient，站端是时段日历与核销的权威。
- 三类请求号各自幂等：预约/改签请求落在 OperatorStore，站端每个动作按
  (op, request_id) 保存原结果；同号异参在任一层都被拒绝。
- 所有状态转换先持久化再发 HTTP；链路异常/响应丢失/5xx 一律是“结果未明”，
  请求保持 PENDING，凭原请求号 advance/重发即可收敛，绝不把不确定当拒绝。

跨站改签协议（目标时段先锁定，原站后交出资格）
--------------------------------------------
    CREATED --hold--> TARGET_HELD（目标站 HOLDING 行占用时段，别人不能再约）
      │                 │
      │                 ├─ 目标 SLOT_CONFLICT：直接 FAILED，原预约毫发无损
      │                 ▼
      │            TARGET_HELD --surrender(原确认)--> SURRENDERED
      │                 ├─ 原站 RESERVATION_ALREADY_VERIFIED（核销先赢）
      │                 │     或 CONFIRMATION_INVALID（凭据不是当前确认）
      │                 ▼
      │            RELEASING_TARGET --release-hold--> FAILED（目标时段释放可再约）
      │                 └─ 链路不确定：停留原阶段，同号重试（站端幂等）
      │                 ▼
      │            SURRENDERED --activate(version+1)--> 目标站 BOOKED + 新确认
      │                 └─ 成功：请求 SUCCEEDED，镜像切站/切时段/只认新确认
      └─ 原站 surrender 成功的同一刻旧凭据即失效、原时段不再占用。

竞态由站端单事务状态守卫裁决（verify 与 surrender 都在 BEGIN IMMEDIATE 内
做状态+凭据检查并翻转）：两者只有一个成功；本引擎据此走成功或补偿分支。
"""
from __future__ import annotations

import json
import threading
from typing import Any, Dict, List, Optional

from .client import StationClient, TransportError
from .common import (
    REQ_FAILED, REQ_PENDING, REQ_SUCCEEDED,
    RS_PHASE_CREATED, RS_PHASE_RELEASING, RS_PHASE_SURRENDERED,
    RS_PHASE_TARGET_HELD,
    ApiError, REQUEST_ID_RE, RESERVATION_ID_RE, STATION_ID_RE,
    canonical_hash, new_reservation_id, parse_slot, require_id,
    utc_now_iso,
)
from .operator_store import OperatorStore

# 站端返回这些稳定业务码时，预约请求即确定性终态失败；其余 HTTP 错误按未明重试。
_BOOKING_TERMINAL_CODES = {
    "SLOT_CONFLICT", "REQUEST_CONTENT_CONFLICT", "BAD_REQUEST",
    "TIMEZONE_REQUIRED", "NOT_WHOLE_MINUTE", "BAD_SLOT_RANGE",
    "UNKNOWN_STATION", "RESERVATION_ID_ALREADY_AT_STATION",
}


class BookingEngine:
    def __init__(self, store: OperatorStore, clients: Dict[str, StationClient],
                 station_configs: Optional[Dict[str, Dict[str, Any]]] = None):
        self.store = store
        self.clients = clients
        self.station_configs = station_configs or {
            sid: {"id": sid, "base_url": c.http.base_url} for sid, c in clients.items()}
        self._locks: Dict[str, threading.RLock] = {}
        self._locks_guard = threading.Lock()

    # ---------- 锁 ----------
    def _lock(self, key: str) -> threading.RLock:
        with self._locks_guard:
            lk = self._locks.get(key)
            if lk is None:
                lk = threading.RLock()
                self._locks[key] = lk
            return lk

    def _reservation_lock(self, reservation_id: str) -> threading.RLock:
        return self._lock(f"reservation:{reservation_id}")

    # ================= 预约 =================
    def create_booking(self, body: Dict[str, Any]) -> Dict[str, Any]:
        """受理预约请求并尽量当场办理；返回带 http_status 的快照。

        确定性失败（时段冲突/同号异参等）以 ApiError 抛出，由 HTTP 层转错误响应；
        未明结果返回 http_status=202 的 PENDING 快照。
        """
        req_id = require_id(body.get("request_id"), "request_id", REQUEST_ID_RE)
        station_id = require_id(body.get("station_id"), "station_id", STATION_ID_RE)
        if station_id not in self.clients:
            raise ApiError(400, "UNKNOWN_STATION",
                           f"未知站点：{station_id}（已配置：{sorted(self.clients)}）")
        slot = parse_slot(body.get("start"), body.get("end"))
        fp = canonical_hash({
            "kind": "booking", "request_id": req_id,
            "station_id": station_id,
            "start_min": slot["start_min"], "end_min": slot["end_min"],
        })

        existing = self.store.get_booking_request(req_id)
        if existing is not None:
            if existing["payload_hash"] != fp:
                raise ApiError(
                    409, "REQUEST_CONTENT_CONFLICT",
                    f"预约请求号 {req_id} 已以不同参数受理：同号重试必须内容一致",
                    {"request_id": req_id})
            return self._drive_booking(req_id)

        reservation_id = new_reservation_id()
        params = {
            "request_id": req_id, "station_id": station_id,
            "start": slot["start_iso"], "end": slot["end_iso"],
            "start_iso": slot["start_iso"], "end_iso": slot["end_iso"],
            "start_min": slot["start_min"], "end_min": slot["end_min"],
            "duration_min": slot["duration_min"], "tz": slot["tz"],
        }
        row, created = self.store.insert_booking_request(
            req_id, reservation_id, params, fp)
        if not created:
            # 并发同号提交：以先落库的指纹为准，异参仍拒绝
            if row["payload_hash"] != fp:
                raise ApiError(
                    409, "REQUEST_CONTENT_CONFLICT",
                    f"预约请求号 {req_id} 已以不同参数受理：同号重试必须内容一致",
                    {"request_id": req_id})
            return self._drive_booking(req_id)
        self.store.journal("BOOKING_ACCEPTED", ref_id=reservation_id,
                           station_id=station_id, amount=slot["duration_min"],
                           detail=f"受理预约请求 {req_id}，时段 "
                                  f"[{slot['start_min']},{slot['end_min']})")
        return self._drive_booking(req_id)

    def advance_booking(self, request_id: str) -> Dict[str, Any]:
        req_id = require_id(request_id, "request_id", REQUEST_ID_RE)
        if self.store.get_booking_request(req_id) is None:
            raise ApiError(404, "BOOKING_REQUEST_NOT_FOUND",
                           f"预约请求号不存在：{req_id}")
        return self._drive_booking(req_id, http_ok=True)

    def get_booking(self, request_id: str) -> Dict[str, Any]:
        req_id = require_id(request_id, "request_id", REQUEST_ID_RE)
        row = self.store.get_booking_request(req_id)
        if row is None:
            raise ApiError(404, "BOOKING_REQUEST_NOT_FOUND",
                           f"预约请求号不存在：{req_id}")
        return self._booking_snapshot(row, http_status=200)

    def _drive_booking(self, req_id: str, http_ok: bool = False) -> Dict[str, Any]:
        row = self.store.get_booking_request(req_id)
        assert row is not None
        if row["status"] == REQ_SUCCEEDED:
            snap = self._booking_snapshot(row, http_status=200)
            snap["duplicate"] = True
            return snap
        if row["status"] == REQ_FAILED:
            err = self._stored_error(row)
            if http_ok:
                return self._booking_snapshot(row, http_status=200)
            raise err

        rid = row["reservation_id"]
        with self._reservation_lock(rid):
            row = self.store.get_booking_request(req_id)
            if row["status"] != REQ_PENDING:
                return self._drive_booking(req_id, http_ok=http_ok)
            params = row["params"]
            sid = params["station_id"]
            client = self.clients[sid]
            self.store.bump_booking_attempts(req_id)
            try:
                status, resp = client.reservation_create({
                    "request_id": req_id,
                    "reservation_id": rid,
                    "start_min": params["start_min"],
                    "end_min": params["end_min"],
                    "tz": params.get("tz", ""),
                })
            except TransportError as e:
                self.store.set_booking_phase(req_id, "STATION_CREATE_UNKNOWN", str(e))
                self.store.journal("BOOKING_UNKNOWN", ref_id=rid, station_id=sid,
                                   detail=f"站端建约结果未明：{str(e)[:300]}")
                return self._booking_snapshot(self.store.get_booking_request(req_id),
                                              http_status=202)
            except ApiError as e:
                if e.code in _BOOKING_TERMINAL_CODES:
                    self.store.finish_booking_failure(req_id, e, phase="FAILED")
                    self.store.journal("BOOKING_FAILED", ref_id=rid, station_id=sid,
                                       detail=f"{e.code}: {e.message}")
                    if http_ok:
                        return self._booking_snapshot(self.store.get_booking_request(req_id),
                                                     http_status=200)
                    raise
                self.store.set_booking_phase(
                    req_id, "STATION_CREATE_UNKNOWN",
                    f"HTTP {e.status} {e.code}: {e.message}")
                return self._booking_snapshot(self.store.get_booking_request(req_id),
                                              http_status=202)

            result = self._booking_result(row, resp)
            self.store.finish_booking_success(req_id, result)
            self.store.journal("BOOKING_CONFIRMED", ref_id=rid, station_id=sid,
                               amount=params["duration_min"],
                               detail="站端建约成功，首版确认凭据已签发")
            fresh = self.store.get_booking_request(req_id)
            snap = self._booking_snapshot(fresh, http_status=201 if status == 201 else 200)
            snap["duplicate"] = bool(resp.get("duplicate"))
            return snap

    @staticmethod
    def _booking_result(row: Dict[str, Any], resp: Dict[str, Any]) -> Dict[str, Any]:
        params = row["params"]
        slot_view = resp.get("slot") or {}
        conf = resp.get("confirmation") or {}
        token = conf.get("token")
        return {
            "request_id": row["request_id"],
            "status": REQ_SUCCEEDED,
            "duplicate": bool(resp.get("duplicate")),
            "reservation_id": resp.get("reservation_id", row["reservation_id"]),
            "station_id": resp.get("station_id", params["station_id"]),
            "state": resp.get("state", "BOOKED"),
            "slot": {
                "start": params.get("start_iso") or params.get("start"),
                "end": params.get("end_iso") or params.get("end"),
                "start_min": slot_view.get("start_min", params["start_min"]),
                "end_min": slot_view.get("end_min", params["end_min"]),
                "duration_min": slot_view.get("duration_min", params["duration_min"]),
                "tz": slot_view.get("tz", params.get("tz", "")),
            },
            "confirmation": {"version": int(conf.get("version", 1)),
                             "token": token, "issued_at": conf.get("issued_at")},
            "confirmation_token": token,
            "reservation": resp,
        }

    @staticmethod
    def _booking_snapshot(row: Dict[str, Any], http_status: int = 200) -> Dict[str, Any]:
        err = (BookingEngine._stored_error_dict(row)
               if row["status"] == REQ_FAILED and row.get("error_code") else None)
        snap = {
            "kind": "booking",
            "request_id": row["request_id"],
            "reservation_id": row["reservation_id"],
            "status": row["status"],
            "phase": row["phase"],
            "attempts": row["attempts"],
            "last_error": row["last_error"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "finished_at": row["finished_at"],
            "params": row["params"],
            "result": row["result"],
            "error": err,
            "http_status": http_status,
        }
        # 成功时把办理结果的关键字段平铺到顶层，方便调用方直接取预约号/站点/时段/凭据
        if row["status"] == REQ_SUCCEEDED and row.get("result"):
            for key in ("station_id", "state", "slot", "confirmation",
                        "confirmation_token", "reservation", "duplicate"):
                if key in row["result"]:
                    snap[key] = row["result"][key]
        return snap

    # ================= 改签 =================
    def create_reschedule(self, body: Dict[str, Any]) -> Dict[str, Any]:
        req_id = require_id(body.get("request_id"), "request_id", REQUEST_ID_RE)
        rid = require_id(body.get("reservation_id"), "reservation_id", RESERVATION_ID_RE)
        confirmation = body.get("confirmation")
        if not isinstance(confirmation, str) or not confirmation:
            raise ApiError(400, "BAD_REQUEST", "confirmation（当前确认凭据）不能为空")
        target_station = require_id(body.get("target_station"), "target_station", STATION_ID_RE)
        if target_station not in self.clients:
            raise ApiError(400, "UNKNOWN_STATION",
                           f"未知目标站点：{target_station}（已配置：{sorted(self.clients)}）")
        slot = parse_slot(body.get("start"), body.get("end"))
        fp = canonical_hash({
            "kind": "reschedule", "request_id": req_id, "reservation_id": rid,
            "confirmation": confirmation, "target_station": target_station,
            "start_min": slot["start_min"], "end_min": slot["end_min"],
        })

        # 同一预约的改签受理+推进在同一把进程内锁内串行：
        # 既防止两个不同请求号的改签并发穿过“无在途单”检查，也让状态机与核销竞态
        # 最终由站端单事务裁决（站端还有 SQLite 写锁兜底）。
        with self._reservation_lock(rid):
            existing = self.store.get_reschedule_request(req_id)
            if existing is not None:
                if existing["payload_hash"] != fp:
                    raise ApiError(
                        409, "REQUEST_CONTENT_CONFLICT",
                        f"改签请求号 {req_id} 已以不同参数受理：同号重试必须内容一致",
                        {"request_id": req_id})
                return self._drive_reschedule(req_id, create_entry=True)

            mirror = self.store.get_reservation(rid)
            if mirror is None:
                raise ApiError(404, "RESERVATION_NOT_FOUND",
                               f"运营端没有预约 {rid}：请先通过 /api/bookings 预约")
            from_station = mirror["current_station"]
            if target_station == from_station:
                raise ApiError(400, "RESCHEDULE_SAME_STATION",
                               "改签目标必须是另一所学校（另一个站点）；同站换时段请直接重新预约")
            if slot["duration_min"] != int(mirror["duration_min"]):
                raise ApiError(
                    400, "DURATION_MISMATCH",
                    f"改签时段必须与原预约等长：原预约时长 {mirror['duration_min']} 分钟，"
                    f"请求时段 {slot['duration_min']} 分钟",
                    {"original_duration_minutes": mirror["duration_min"],
                     "requested_duration_minutes": slot["duration_min"]})
            pending = self.store.pending_reschedule_for(rid)
            if pending is not None:
                raise ApiError(
                    409, "RESCHEDULE_IN_PROGRESS",
                    f"预约 {rid} 已有在途改签 {pending['request_id']}（阶段 {pending['phase']}），"
                    "请凭该请求号查询或 /advance 续办，不得并发发起第二单",
                    {"reservation_id": rid, "existing_request_id": pending["request_id"],
                     "phase": pending["phase"]})

            params = {
                "request_id": req_id, "reservation_id": rid,
                "from_station": from_station, "target_station": target_station,
                "confirmation": confirmation,
                "start": slot["start_iso"], "end": slot["end_iso"],
                "start_iso": slot["start_iso"], "end_iso": slot["end_iso"],
                "start_min": slot["start_min"], "end_min": slot["end_min"],
                "duration_min": slot["duration_min"], "tz": slot["tz"],
            }
            row, created = self.store.insert_reschedule_request(
                req_id, rid, params, fp, target_station,
                slot["start_min"], slot["end_min"], slot["duration_min"], confirmation)
            if not created:
                if row["payload_hash"] != fp:
                    raise ApiError(
                        409, "REQUEST_CONTENT_CONFLICT",
                        f"改签请求号 {req_id} 已以不同参数受理：同号重试必须内容一致",
                        {"request_id": req_id})
                return self._drive_reschedule(req_id, create_entry=True)
            self.store.journal("RESCHEDULE_ACCEPTED", ref_id=rid,
                               station_id=target_station, amount=slot["duration_min"],
                               detail=f"受理改签 {req_id}：{from_station} -> {target_station}，"
                                      f"目标时段 [{slot['start_min']},{slot['end_min']})")
            return self._drive_reschedule(req_id, create_entry=True)

    def advance_reschedule(self, request_id: str) -> Dict[str, Any]:
        req_id = require_id(request_id, "request_id", REQUEST_ID_RE)
        if self.store.get_reschedule_request(req_id) is None:
            raise ApiError(404, "RESCHEDULE_REQUEST_NOT_FOUND",
                           f"改签请求号不存在：{req_id}")
        return self._drive_reschedule(req_id, create_entry=False)

    def get_reschedule(self, request_id: str) -> Dict[str, Any]:
        req_id = require_id(request_id, "request_id", REQUEST_ID_RE)
        row = self.store.get_reschedule_request(req_id)
        if row is None:
            raise ApiError(404, "RESCHEDULE_REQUEST_NOT_FOUND",
                           f"改签请求号不存在：{req_id}")
        return self._reschedule_snapshot(row, http_status=200)

    def _drive_reschedule(self, req_id: str, create_entry: bool) -> Dict[str, Any]:
        row = self.store.get_reschedule_request(req_id)
        assert row is not None
        rid = row["reservation_id"]
        with self._reservation_lock(rid):
            return self._run_reschedule_loop(req_id, create_entry)

    def _run_reschedule_loop(self, req_id: str, create_entry: bool) -> Dict[str, Any]:
        while True:
            row = self.store.get_reschedule_request(req_id)
            assert row is not None
            if row["status"] == REQ_SUCCEEDED:
                snap = self._reschedule_snapshot(row, http_status=200)
                snap["duplicate"] = True
                return snap
            if row["status"] == REQ_FAILED:
                err = self._stored_error(row)
                if create_entry:
                    raise err
                return self._reschedule_snapshot(row, http_status=200)

            phase = row["phase"]
            params = row["params"]
            rid = row["reservation_id"]
            target = row["target_station"]
            from_station = params.get("from_station") or self.store.get_reservation(rid)["current_station"]
            target_client = self.clients.get(target)
            source_client = self.clients.get(from_station)

            if phase == RS_PHASE_CREATED:
                # 阶段 1：目标站锁定等长时段（HOLDING 即占用，别人不可约）
                if target_client is None:
                    self.store.set_reschedule_phase(req_id, phase,
                                                   f"运营员未配置目标站点 {target}")
                    return self._reschedule_snapshot(
                        self.store.get_reschedule_request(req_id), http_status=202)
                self.store.bump_reschedule_attempts(req_id)
                try:
                    _st, resp = target_client.reservation_hold({
                        "request_id": req_id, "reservation_id": rid,
                        "start_min": row["start_min"], "end_min": row["end_min"],
                        "tz": params.get("tz", ""),
                    })
                except TransportError as e:
                    self.store.set_reschedule_phase(req_id, RS_PHASE_CREATED, str(e))
                    self.store.journal("RESCHEDULE_HOLD_UNKNOWN", ref_id=rid,
                                       station_id=target, detail=str(e)[:300])
                    return self._reschedule_snapshot(
                        self.store.get_reschedule_request(req_id), http_status=202)
                except ApiError as e:
                    if e.code == "SLOT_CONFLICT":
                        # 目标时段已有冲突：改签失败，原预约自始至终未被触动
                        self.store.finish_reschedule_failure(req_id, e, phase="FAILED")
                        self.store.journal("RESCHEDULE_FAILED", ref_id=rid,
                                           station_id=target,
                                           detail=f"目标时段冲突：{e.message}")
                        if create_entry:
                            raise e
                        return self._reschedule_snapshot(
                            self.store.get_reschedule_request(req_id), http_status=200)
                    self.store.set_reschedule_phase(
                        req_id, RS_PHASE_CREATED,
                        f"HTTP {e.status} {e.code}: {e.message}")
                    return self._reschedule_snapshot(
                        self.store.get_reschedule_request(req_id), http_status=202)
                self.store.set_reschedule_phase(req_id, RS_PHASE_TARGET_HELD)
                self.store.journal("RESCHEDULE_TARGET_HELD", ref_id=rid,
                                   station_id=target, amount=row["duration_min"],
                                   detail=f"目标站 {target} 已锁定时段（HOLDING）")
                continue

            if phase == RS_PHASE_TARGET_HELD:
                # 阶段 2：原站交出核销资格（与站端核销竞态，由站端事务裁决）
                if source_client is None:
                    self.store.set_reschedule_phase(req_id, phase,
                                                   f"运营员未配置原站点 {from_station}")
                    return self._reschedule_snapshot(
                        self.store.get_reschedule_request(req_id), http_status=202)
                self.store.bump_reschedule_attempts(req_id)
                try:
                    _st, _resp = source_client.reservation_surrender(
                        rid, {"request_id": req_id,
                              "confirmation": row["old_confirmation"]})
                except TransportError as e:
                    # 交出可能已生效（响应丢失）：同号重试，站端按请求号幂等
                    self.store.set_reschedule_phase(req_id, RS_PHASE_TARGET_HELD, str(e))
                    self.store.journal("RESCHEDULE_SURRENDER_UNKNOWN", ref_id=rid,
                                       station_id=from_station, detail=str(e)[:300])
                    return self._reschedule_snapshot(
                        self.store.get_reschedule_request(req_id), http_status=202)
                except ApiError as e:
                    if e.code == "RESERVATION_ALREADY_VERIFIED":
                        # 核销先成功：改签失败，补偿释放目标锁定
                        err = ApiError(
                            409, "RESCHEDULE_VERIFIED_FIRST",
                            f"原预约 {rid} 已在原站 {from_station} 完成核销"
                            f"（实验编号 {e.details.get('experiment_id')}）："
                            "核销先于资格交出，改签失败；目标锁定将释放，目标时段可重新预约",
                            {"reservation_id": rid, "from_station": from_station,
                             "target_station": target,
                             "original_error_code": e.code, **e.details})
                        self.store.stash_reschedule_failure(
                            req_id, err, RS_PHASE_RELEASING)
                        self.store.journal("RESCHEDULE_VERIFIED_FIRST", ref_id=rid,
                                           station_id=from_station,
                                           detail=err.message[:500])
                        continue
                    if e.code == "CONFIRMATION_INVALID":
                        # 客户端提供的“当前确认”不是有效确认：原预约保留，释放目标
                        err = ApiError(
                            409, "CONFIRMATION_INVALID",
                            f"改签指定的当前确认与原站 {from_station} 的有效确认不一致，"
                            "原预约状态保持不变；目标锁定将释放",
                            {"reservation_id": rid, "from_station": from_station,
                             "target_station": target})
                        self.store.stash_reschedule_failure(
                            req_id, err, RS_PHASE_RELEASING)
                        continue
                    # 其余错误按未明处理，下轮同号重试
                    self.store.set_reschedule_phase(
                        req_id, RS_PHASE_TARGET_HELD,
                        f"HTTP {e.status} {e.code}: {e.message}")
                    return self._reschedule_snapshot(
                        self.store.get_reschedule_request(req_id), http_status=202)
                self.store.set_reschedule_phase(req_id, RS_PHASE_SURRENDERED)
                self.store.journal("RESCHEDULE_SURRENDERED", ref_id=rid,
                                   station_id=from_station,
                                   detail="原站已交出核销资格，旧凭据即刻失效，原时段释放")
                continue

            if phase == RS_PHASE_SURRENDERED:
                # 阶段 3：目标站激活锁定并签发新确认（版本号单调；重试返回同一凭据）
                mirror = self.store.get_reservation(rid)
                version = int((mirror or {}).get("confirmation_version", 1)) + 1
                if target_client is None:
                    self.store.set_reschedule_phase(req_id, phase,
                                                   f"运营员未配置目标站点 {target}")
                    return self._reschedule_snapshot(
                        self.store.get_reschedule_request(req_id), http_status=202)
                self.store.bump_reschedule_attempts(req_id)
                try:
                    _st, resp = target_client.reservation_activate(
                        rid, {"request_id": req_id, "confirmation_seq": version})
                except TransportError as e:
                    self.store.set_reschedule_phase(req_id, RS_PHASE_SURRENDERED, str(e))
                    self.store.journal("RESCHEDULE_ACTIVATE_UNKNOWN", ref_id=rid,
                                       station_id=target, detail=str(e)[:300])
                    return self._reschedule_snapshot(
                        self.store.get_reschedule_request(req_id), http_status=202)
                except ApiError as e:
                    self.store.set_reschedule_phase(
                        req_id, RS_PHASE_SURRENDERED,
                        f"HTTP {e.status} {e.code}: {e.message}")
                    return self._reschedule_snapshot(
                        self.store.get_reschedule_request(req_id), http_status=202)
                conf = resp.get("confirmation") or {}
                token = conf.get("token")
                seq = int(conf.get("version", version))
                params = row["params"]
                result = {
                    "request_id": req_id,
                    "status": REQ_SUCCEEDED,
                    "duplicate": bool(resp.get("duplicate")),
                    "reservation_id": rid,
                    "from_station": from_station,
                    "to_station": target,
                    "state": resp.get("state", "BOOKED"),
                    "slot": {
                        "start": params.get("start_iso") or params.get("start"),
                        "end": params.get("end_iso") or params.get("end"),
                        "start_min": row["start_min"], "end_min": row["end_min"],
                        "duration_min": row["duration_min"], "tz": params.get("tz", ""),
                    },
                    "confirmation": {"version": seq, "token": token,
                                     "issued_at": conf.get("issued_at")},
                    "confirmation_token": token,
                    "reservation": resp,
                }
                self.store.finish_reschedule_success(
                    req_id, result, target, row["start_min"], row["end_min"],
                    params.get("start_iso", ""), params.get("end_iso", ""),
                    params.get("tz", ""), seq, token)
                self.store.journal("RESCHEDULE_CONFIRMED", ref_id=rid,
                                   station_id=target, amount=row["duration_min"],
                                   detail=f"目标站 {target} 已签发新确认版本 {seq}，"
                                          "原时段可重新预约")
                fresh = self.store.get_reschedule_request(req_id)
                snap = self._reschedule_snapshot(fresh, http_status=200)
                snap["duplicate"] = bool(resp.get("duplicate"))
                return snap

            if phase == RS_PHASE_RELEASING:
                # 补偿：释放目标锁定（幂等），成功后落预先持久化的失败结论
                if target_client is None:
                    return self._reschedule_snapshot(
                        self.store.get_reschedule_request(req_id), http_status=202)
                self.store.bump_reschedule_attempts(req_id)
                try:
                    _st, _resp = target_client.reservation_release_hold(
                        rid, {"request_id": req_id})
                except TransportError as e:
                    self.store.set_reschedule_phase(req_id, RS_PHASE_RELEASING, str(e))
                    return self._reschedule_snapshot(
                        self.store.get_reschedule_request(req_id), http_status=202)
                except ApiError as e:
                    # 释放遇到明确冲突（如锁定已激活）属异常编排：记录未明，下轮重试
                    self.store.set_reschedule_phase(
                        req_id, RS_PHASE_RELEASING,
                        f"HTTP {e.status} {e.code}: {e.message}")
                    return self._reschedule_snapshot(
                        self.store.get_reschedule_request(req_id), http_status=202)
                err = self._stored_error(row)
                self.store.finish_reschedule_failure(req_id, err, phase="FAILED")
                self.store.journal("RESCHEDULE_COMPENSATED", ref_id=rid,
                                   station_id=target,
                                   detail=f"目标锁定已释放，改签终态失败：{err.code}")
                fresh = self.store.get_reschedule_request(req_id)
                if create_entry:
                    raise err
                return self._reschedule_snapshot(fresh, http_status=200)

            # 未知阶段：安全返回等待
            return self._reschedule_snapshot(row, http_status=202)

    # ---------- 批量续办（重启/恢复通信后） ----------
    def advance_all_requests(self) -> Dict[str, Any]:
        bookings: List[Dict[str, Any]] = []
        for rid in self.store.list_pending_booking_ids():
            try:
                bookings.append(self.advance_booking(rid))
            except ApiError as e:
                row = self.store.get_booking_request(rid)
                bookings.append(self._booking_snapshot(row, http_status=200)
                                if row else {"request_id": rid, "error": e.to_body()})
        reschedules: List[Dict[str, Any]] = []
        for rid in self.store.list_pending_reschedule_ids():
            try:
                reschedules.append(self.advance_reschedule(rid))
            except ApiError as e:
                row = self.store.get_reschedule_request(rid)
                reschedules.append(self._reschedule_snapshot(row, http_status=200)
                                   if row else {"request_id": rid, "error": e.to_body()})
        return {"bookings": bookings, "reschedules": reschedules}

    # ================= 查询（含向站端同步） =================
    def list_reservations(self) -> List[Dict[str, Any]]:
        return [self._reservation_snapshot(m) for m in self.store.list_reservations()]

    def get_reservation(self, reservation_id: str) -> Dict[str, Any]:
        rid = require_id(reservation_id, "reservation_id", RESERVATION_ID_RE)
        mirror = self.store.get_reservation(rid)
        if mirror is None:
            raise ApiError(404, "RESERVATION_NOT_FOUND", f"预约不存在：{rid}")
        sync_info: Dict[str, Any] = {"synced": False}
        client = self.clients.get(mirror["current_station"])
        if client is not None:
            try:
                view = client.reservation_state(rid)
                mirror = self.store.sync_reservation_from_station(rid, view)
                sync_info = {"synced": True,
                             "station_id": mirror["current_station"],
                             "at": mirror.get("last_synced_at")}
            except TransportError as e:
                sync_info = {"synced": False, "station_id": mirror["current_station"],
                             "error": f"站端不可达，返回运营端最近镜像：{str(e)[:300]}"}
            except ApiError as e:
                sync_info = {"synced": False, "station_id": mirror["current_station"],
                             "error": f"站端查询失败 {e.code}: {e.message}"[:400]}
        else:
            sync_info = {"synced": False, "error": f"未配置站点 {mirror['current_station']}"}

        pending = self.store.pending_reschedule_for(rid)
        latest = self.store.latest_reschedule_for(rid)
        snap = self._reservation_snapshot(mirror, sync_info=sync_info)
        snap["pending_reschedule"] = (
            self._reschedule_snapshot(pending, http_status=200) if pending else None)
        snap["latest_reschedule"] = (
            self._reschedule_snapshot(latest, http_status=200) if latest else None)
        return snap

    @staticmethod
    def _reservation_snapshot(m: Dict[str, Any],
                               sync_info: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        token = m.get("current_confirmation")
        verification = None
        if m.get("experiment_id"):
            verification = {"experiment_id": m["experiment_id"],
                            "verified_at": m.get("verified_at")}
        return {
            "reservation_id": m["reservation_id"],
            "station_id": m["current_station"],
            "slot": {
                "start": m.get("start_iso") or None,
                "end": m.get("end_iso") or None,
                "start_min": m["start_min"], "end_min": m["end_min"],
                "duration_min": m["duration_min"], "tz": m.get("tz_label", ""),
            },
            "state": m["state"],
            "confirmation_version": m["confirmation_version"],
            "confirmation": ({"version": m["confirmation_version"], "token": token}
                            if token else None),
            "confirmation_token": token,
            "verification": verification,
            "last_synced_at": m.get("last_synced_at"),
            "updated_at": m.get("updated_at"),
            "sync": sync_info or {"synced": False},
        }

    # ---------- 快照/错误工具 ----------
    @staticmethod
    def _stored_error_dict(row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if not row.get("error_code"):
            return None
        details = row.get("details")
        if isinstance(details, str):
            try:
                details = json.loads(details)
            except (ValueError, TypeError):
                details = {}
        return {"status": row.get("error_status") or 409,
                "code": row["error_code"], "message": row.get("error_message", ""),
                "details": details or {}}

    @classmethod
    def _stored_error(cls, row: Dict[str, Any]) -> ApiError:
        d = cls._stored_error_dict(row) or {}
        return ApiError(int(d.get("status") or 409), d.get("code") or "REQUEST_FAILED",
                        d.get("message") or "请求失败", d.get("details") or {})

    @staticmethod
    def _reschedule_snapshot(row: Dict[str, Any], http_status: int = 200) -> Dict[str, Any]:
        err = BookingEngine._stored_error_dict(row) if row["status"] == REQ_FAILED else None
        params = row.get("params") or {}
        snap = {
            "kind": "reschedule",
            "request_id": row["request_id"],
            "reservation_id": row["reservation_id"],
            "status": row["status"],
            "phase": row["phase"],
            "attempts": row["attempts"],
            "last_error": row["last_error"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "finished_at": row["finished_at"],
            "from_station": params.get("from_station"),
            "target_station": row["target_station"],
            "slot": {
                "start": params.get("start_iso") or params.get("start"),
                "end": params.get("end_iso") or params.get("end"),
                "start_min": row["start_min"], "end_min": row["end_min"],
                "duration_min": row["duration_min"], "tz": params.get("tz", ""),
            },
            "result": row["result"],
            "error": err,
            "http_status": http_status,
        }
        if row["status"] == REQ_SUCCEEDED and row.get("result"):
            for key in ("from_station", "to_station", "state", "confirmation",
                        "confirmation_token", "reservation", "duplicate"):
                if key in row["result"]:
                    snap[key] = row["result"][key]
        return snap
