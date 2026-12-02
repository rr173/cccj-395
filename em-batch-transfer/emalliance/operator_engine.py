"""联盟运营员编排引擎。

一单的生命周期（所有状态转换先持久化到 OperatorStore，再调用站端）：

  CREATED ──advance──> COMMITTING
      │  对每个净转出站调用 commit（同单号同金额幂等）
      │   ├─ 成功/幂等已承诺 ─> commit_status=committed
      │   ├─ 明确 INSUFFICIENT_AVAILABLE ─> REJECTING
      │   │      └─ 对所有净转出站 release 补偿（已承诺的收回）─> REJECTED
      │   └─ 链路异常/响应丢失/5xx ─> commit_status=unknown（不是拒绝，下轮同号重试）
      │
      │  全部净转出承诺齐备（含全单轧差为零的空集）
      ▼
  APPROVED  ← 不可逆点：approved_at 落库后，撤销请求一律拒绝
      ├─ 对净转出站 settle（承诺转正式转出，幂等）
      └─ 对每个净转入站 post-in（入账，幂等；离线则 pending，恢复后凭原单号续办）
          └─ 所有净转入 posted ─> COMPLETED（办结）

  运营员在 APPROVED 之前调用 cancel：
  CREATED/COMMITTING ─cancel─> CANCELING ─release 全部净转出站─> CANCELED
      站端离线时 release_status=pending；通信恢复后 advance/cancel 同号续做。

并发与乱序保护：
- 每个 order_id 一把进程内锁，advance/cancel 对同一单串行；
- 站端自身有幂等表与状态守卫（released 后迟到 commit 不复活、settled 后 release 被拒）；
- 所有站端调用都带原 order_id + 净额，重试不改内容。
"""
from __future__ import annotations

import threading
from typing import Any, Dict, List, Optional

from .client import StationClient, TransportError
from .common import (
    APPROVED, CANCELED, CANCELING, COMMITTING, COMPLETED, CREATED,
    POST_POSTED, POST_PENDING, REJECTED, REJECTING,
    RELEASE_RELEASED, RELEASE_PENDING, SETTLE_SETTLED,
    J_ATTEMPT_COMMIT, J_ATTEMPT_RELEASE,
    J_COMMIT_CONFIRMED, J_COMMIT_FAILED, J_COMMIT_UNKNOWN,
    J_RELEASE_CONFIRMED, J_RELEASE_UNKNOWN,
    J_SETTLE_CONFIRMED, J_SETTLE_UNKNOWN,
    J_POST_CONFIRMED, J_POST_UNKNOWN,
    J_ORDER_APPROVED, J_ORDER_CANCEL_DECIDED, J_ORDER_CREATED,
    J_ORDER_REJECT_DECIDED,
    ApiError, normalize_rows, payload_hash, net_deltas, require_id, ORDER_ID_RE,
    utc_now_iso,
)
from .operator_store import OperatorStore


class OperatorEngine:
    def __init__(self, store: OperatorStore, clients: Dict[str, StationClient]):
        self.store = store
        self.clients = clients  # station_id -> StationClient
        self._order_locks: Dict[str, threading.RLock] = {}
        self._locks_guard = threading.Lock()

    def _order_lock(self, order_id: str) -> threading.RLock:
        with self._locks_guard:
            lk = self._order_locks.get(order_id)
            if lk is None:
                lk = threading.RLock()
                self._order_locks[order_id] = lk
            return lk

    # ---------- 建单 / 撤销 / 推进 ----------
    def create_order(self, order_id: str, raw_rows: List[Dict[str, Any]]):
        oid = require_id(order_id, "order_id", ORDER_ID_RE)
        rows = normalize_rows(raw_rows, known_stations=set(self.clients.keys()))
        h = payload_hash(oid, rows)
        net, first_seen = net_deltas(rows)
        snapshot, duplicate = self.store.create_order(oid, rows, h, net, first_seen)
        if not duplicate:
            self.store.journal(J_ORDER_CREATED, oid, detail="建单受理")
        return snapshot, duplicate

    def cancel_order(self, order_id: str) -> Dict[str, Any]:
        with self._order_lock(order_id):
            order = self.store.get_order(order_id)
            if order is None:
                raise ApiError(404, "ORDER_NOT_FOUND", f"调拨单不存在：{order_id}")
            status = order["status"]
            if status == CANCELED or status == REJECTED:
                # 同号撤销重试：幂等返回终态
                return order
            if status in (APPROVED, COMPLETED):
                raise ApiError(
                    409, "ORDER_APPROVED_IRREVERSIBLE",
                    f"调拨单 {order_id} 已获准不可逆转入（状态 {status}），不能撤销，"
                    "须继续兑现给所有净转入站，也不能退还转出站",
                    {"order_id": order_id, "status": status},
                )
            if status == CANCELING:
                self._run_release_phase(order_id, CANCELED)
            elif status == REJECTING:
                self._run_release_phase(order_id, REJECTED)
            else:  # CREATED / COMMITTING
                self.store.set_status(order_id, CANCELING,
                                      journal_kind=J_ORDER_CANCEL_DECIDED,
                                      journal_detail="运营员受理撤销（获准前）")
                self._run_release_phase(order_id, CANCELED)
            return self.store.get_order(order_id)

    def advance_order(self, order_id: str) -> Dict[str, Any]:
        with self._order_lock(order_id):
            order = self.store.get_order(order_id)
            if order is None:
                raise ApiError(404, "ORDER_NOT_FOUND", f"调拨单不存在：{order_id}")
            self._advance_locked(order_id, order)
            return self.store.get_order(order_id)

    def advance_all(self) -> List[Dict[str, Any]]:
        snapshots = []
        for oid in self.store.list_active_order_ids():
            try:
                snapshots.append(self.advance_order(oid))
            except ApiError as e:
                # 单个单推进失败不应影响其他单；错误已在快照 last_error 中体现
                snapshots.append(self.store.get_order(oid))
        return snapshots

    # ---------- 状态机核心 ----------
    def _advance_locked(self, oid: str, order: Dict[str, Any]) -> None:
        status = order["status"]

        if status == COMPLETED:
            # 办结后仍补做源端 settle 记账（例如源站当时短暂离线），不改变办结结论
            self._run_settle_phase(oid)
            return
        if status == CANCELED or status == REJECTED:
            return
        if status == CANCELING:
            self._run_release_phase(oid, CANCELED)
            return
        if status == REJECTING:
            self._run_release_phase(oid, REJECTED)
            return

        # CREATED -> COMMITTING
        if status == CREATED:
            self.store.set_status(oid, COMMITTING)

        self._run_commit_phase(oid)
        order = self.store.get_order(oid)
        if order is None:
            return
        if order["status"] == REJECTING:
            # 明确不足额：立即补偿已承诺额度
            self._run_release_phase(oid, REJECTED)
            return
        if order["status"] == CANCELING:
            # 防御性分支：提交期间撤销被受理（锁已串行，正常不会发生）
            self._run_release_phase(oid, CANCELED)
            return

        outs = [s for s in order["stations"] if s["direction"] == "out"]
        if all(s["commit_status"] == "committed" for s in outs):
            # 不可逆点：全部净转出承诺齐备（无净转出站时空集也算齐备，即纯轧差为零单）
            approved_at = order.get("approved_at") or utc_now_iso()
            if order["status"] not in (APPROVED, COMPLETED):
                self.store.set_status(oid, APPROVED, approved_at=approved_at,
                                      journal_kind=J_ORDER_APPROVED,
                                      journal_detail="全部净转出承诺齐备，获准（不可逆）")
            else:
                self.store.set_status(oid, APPROVED, approved_at=approved_at)
            self._run_fulfill_phase(oid)

    # ---------- 阶段 1：净转出承诺 ----------
    def _run_commit_phase(self, oid: str) -> None:
        order = self.store.get_order(oid)
        assert order is not None
        for row in order["stations"]:
            if row["direction"] != "out" or row["commit_status"] == "committed":
                continue
            sid = row["station_id"]
            amount = row["amount"]
            client = self.clients.get(sid)
            if client is None:
                self.store.update_station(oid, sid, commit_status="unknown",
                                          last_error=f"运营员未配置站点 {sid} 的地址")
                continue
            self.store.bump_attempts(oid, sid)
            amount_j = self.store.journal(J_ATTEMPT_COMMIT, oid, sid, "out", amount,
                                          "发送净转出承诺请求（结果未定）")
            try:
                resp = client.commit(oid, amount)
            except TransportError as e:
                # 断联/响应丢失：可能已承诺也可能未到达 -> 不确定，下轮同号重试
                self.store.journal(J_COMMIT_UNKNOWN, oid, sid, "out", amount, str(e))
                self.store.update_station(oid, sid, commit_status="unknown", last_error=str(e)[:800])
                continue
            except ApiError as e:
                if e.code == "INSUFFICIENT_AVAILABLE":
                    # 唯一的“明确无法足额承诺”：整单不得发放
                    self.store.journal(J_COMMIT_FAILED, oid, sid, "out", amount,
                                       f"{e.code}: {e.message}")
                    self.store.update_station(
                        oid, sid, commit_status="failed",
                        last_error=f"{e.code}: {e.message} [{e.details}]"[:800])
                    self.store.set_status(
                        oid, REJECTING,
                        note=f"净转出站 {sid} 明确无法足额承诺 {amount} 分钟：{e.message}",
                        journal_kind=J_ORDER_REJECT_DECIDED,
                        journal_detail=f"净转出站 {sid} 明确无法足额承诺 {amount} 分钟")
                    return
                if e.code == "COMMITMENT_RELEASED":
                    # 站端已有收回栅栏：说明该单已被撤销（防御）
                    self.store.journal(J_COMMIT_FAILED, oid, sid, "out", amount,
                                       f"{e.code}: {e.message}")
                    self.store.update_station(oid, sid, commit_status="released",
                                              last_error=f"站端状态：{e.code}")
                    self.store.set_status(oid, CANCELING,
                                          note="站端承诺已处于收回状态",
                                          journal_kind=J_ORDER_CANCEL_DECIDED,
                                          journal_detail="站端已有收回栅栏，转入撤销")
                    return
                # 其余 HTTP 错误（5xx、内容冲突等）一律按不确定处理，可重试
                self.store.journal(J_COMMIT_UNKNOWN, oid, sid, "out", amount,
                                   f"HTTP {e.status} {e.code}: {e.message}")
                self.store.update_station(
                    oid, sid, commit_status="unknown",
                    last_error=f"HTTP {e.status} {e.code}: {e.message}"[:800])
                continue
            state = resp.get("state", "committed")
            if state in ("committed", "settled"):
                self.store.journal(J_COMMIT_CONFIRMED, oid, sid, "out", amount,
                                   f"站端确认已承诺（attempt={amount_j}）")
                self.store.update_station(oid, sid, commit_status="committed", last_error="")
            else:
                self.store.journal(J_COMMIT_UNKNOWN, oid, sid, "out", amount,
                                   f"未预期的承诺响应状态：{state}")
                self.store.update_station(oid, sid, commit_status="unknown",
                                          last_error=f"未预期的承诺响应状态：{state}")

    # ---------- 阶段 2：收回承诺（撤销 / 拒发补偿共用） ----------
    def _run_release_phase(self, oid: str, finish_status: str) -> None:
        order = self.store.get_order(oid)
        assert order is not None
        for row in order["stations"]:
            if row["direction"] != "out" or row["release_status"] == RELEASE_RELEASED:
                continue
            sid, amount = row["station_id"], row["amount"]
            client = self.clients.get(sid)
            if client is None:
                self.store.update_station(oid, sid, release_status=RELEASE_PENDING,
                                          last_error=f"运营员未配置站点 {sid} 的地址")
                continue
            self.store.journal(J_ATTEMPT_RELEASE, oid, sid, "out", amount,
                               "发送收回承诺请求（结果未定）")
            try:
                client.release(oid, amount)
            except TransportError as e:
                self.store.journal(J_RELEASE_UNKNOWN, oid, sid, "out", amount, str(e))
                self.store.update_station(oid, sid, release_status=RELEASE_PENDING,
                                          last_error=str(e)[:800])
                continue
            except ApiError as e:
                if e.code == "ORDER_SETTLED_IRREVERSIBLE":
                    # 已获准结算却收到收回请求：状态机被绕过才可能发生；记录失败，不翻转结论
                    self.store.journal(J_RELEASE_UNKNOWN, oid, sid, "out", amount,
                                       f"{e.code}: {e.message}")
                    self.store.update_station(oid, sid, release_status="failed",
                                              last_error=f"{e.code}: {e.message}"[:800])
                    continue
                self.store.journal(J_RELEASE_UNKNOWN, oid, sid, "out", amount,
                                   f"HTTP {e.status} {e.code}: {e.message}")
                self.store.update_station(oid, sid, release_status=RELEASE_PENDING,
                                          last_error=f"HTTP {e.status} {e.code}: {e.message}"[:800])
                continue
            self.store.journal(J_RELEASE_CONFIRMED, oid, sid, "out", amount,
                               "站端确认收回已落库（结果与承诺对应）")
            self.store.update_station(oid, sid, release_status=RELEASE_RELEASED, last_error="")

        fresh = self.store.get_order(oid)
        assert fresh is not None
        outs = [s for s in fresh["stations"] if s["direction"] == "out"]
        if all(s["release_status"] == RELEASE_RELEASED for s in outs):
            # 终态确定：所有净转入都不会再入账，显式置 skipped，
            # 避免运营查询把撤销/拒发单里的转入行误读为“待入账”。
            for row in fresh["stations"]:
                if row["direction"] == "in" and row["post_status"] != POST_POSTED:
                    self.store.update_station(
                        oid, row["station_id"], post_status="skipped",
                        last_error=f"整单已{('撤销' if finish_status == CANCELED else '拒发')}，转入不再入账")
            if finish_status == CANCELED:
                self.store.set_status(oid, CANCELED, canceled_at=utc_now_iso(),
                                      note="撤销完成：各净转出站承诺均已收回，无任何转入入账")
            else:
                self.store.set_status(oid, REJECTED, rejected_at=utc_now_iso(),
                                      note="整单拒发：无法足额承诺，且已承诺额度全部收回")

    # ---------- 阶段 3a：源端结算 ----------
    def _run_settle_phase(self, oid: str) -> None:
        order = self.store.get_order(oid)
        assert order is not None
        for row in order["stations"]:
            if row["direction"] != "out" or row["settle_status"] == SETTLE_SETTLED:
                continue
            if row["commit_status"] != "committed":
                continue  # 承诺未确认，不能结算
            sid, amount = row["station_id"], row["amount"]
            client = self.clients.get(sid)
            if client is None:
                self.store.update_station(oid, sid, settle_status="pending",
                                          last_error=f"运营员未配置站点 {sid} 的地址")
                continue
            try:
                resp = client.settle(oid, amount)
            except TransportError as e:
                self.store.journal(J_SETTLE_UNKNOWN, oid, sid, "out", amount, str(e))
                self.store.update_station(oid, sid, settle_status="pending", last_error=str(e)[:800])
                continue
            except ApiError as e:
                self.store.journal(J_SETTLE_UNKNOWN, oid, sid, "out", amount,
                                   f"HTTP {e.status} {e.code}: {e.message}")
                self.store.update_station(oid, sid, settle_status="pending",
                                          last_error=f"HTTP {e.status} {e.code}: {e.message}"[:800])
                continue
            self.store.journal(J_SETTLE_CONFIRMED, oid, sid, "out", amount,
                               "站端确认源端结算已落库（遵循获准决定）")
            self.store.update_station(oid, sid, settle_status=SETTLE_SETTLED, last_error="")

    # ---------- 阶段 3b：净转入入账 + 办结判定 ----------
    def _run_fulfill_phase(self, oid: str) -> None:
        self._run_settle_phase(oid)
        order = self.store.get_order(oid)
        assert order is not None
        for row in order["stations"]:
            if row["direction"] != "in" or row["post_status"] == POST_POSTED:
                continue
            sid, amount = row["station_id"], row["amount"]
            client = self.clients.get(sid)
            if client is None:
                self.store.update_station(oid, sid, post_status=POST_PENDING,
                                          last_error=f"运营员未配置站点 {sid} 的地址")
                continue
            try:
                resp = client.post_in(oid, amount)
            except TransportError as e:
                # 目标站暂时离线：保持 pending，恢复后凭原单号继续；绝不因此撤销/退款
                self.store.journal(J_POST_UNKNOWN, oid, sid, "in", amount, str(e))
                self.store.update_station(oid, sid, post_status=POST_PENDING, last_error=str(e)[:800])
                continue
            except ApiError as e:
                self.store.journal(J_POST_UNKNOWN, oid, sid, "in", amount,
                                   f"HTTP {e.status} {e.code}: {e.message}")
                self.store.update_station(oid, sid, post_status=POST_PENDING,
                                          last_error=f"HTTP {e.status} {e.code}: {e.message}"[:800])
                continue
            self.store.journal(J_POST_CONFIRMED, oid, sid, "in", amount,
                               "站端确认净转入已实际入账")
            self.store.update_station(oid, sid, post_status=POST_POSTED, last_error="")

        fresh = self.store.get_order(oid)
        assert fresh is not None
        ins = [s for s in fresh["stations"] if s["direction"] == "in"]
        if all(s["post_status"] == POST_POSTED for s in ins):
            self.store.set_status(oid, COMPLETED, completed_at=utc_now_iso(),
                                  note="所有净转入站均已入账，整单办结")
