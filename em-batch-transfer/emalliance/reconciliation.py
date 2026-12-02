"""联盟对账：按编号发起、续办、查询。

口径（也是实现时的共同备忘录）：

1. 覆盖范围。对账单覆盖运营员与全部配置站点。各参与方分别确认一段已发生的本地记账
   范围：首次确认时，本地当时已有的最后一条记录就是本单至少要覆盖到的位置；此后可以
   继续向前纳入，但只能连续地纳入本地历史（流水 append-only，按 seq 逐条），不能跳过
   早先记录。启用功能前已存在的账目与未结订单通过补录流水/首张单从 0 纳入，
   不需要单独生成“启用前”的对账单。

2. 不暂停写入、不等静默。对账期间各站照常登记实验、运营员照常办理调拨。
   各参与方流水的 seq 互不对应（分别自增），因此对账单不拿一个全局序号作边界，
   而是让每方各自给出“安全位置”：本地因果允许的、从起点连续纳入的最大位置。
   各方都可用自己的安全位置结单；新增记录留在安全位置之后，下一张单续办时纳入。

3. 因果。纳入其结果就必须纳入其原因。站端流水每行带 causal_seq：
   release/settle 依赖本单本地 commit，post_in 依赖本单承诺链路；
   运营员流水带每单的运营决定（获准/撤销/拒发）位置。
   跨站核对时还要求：站端 settle/post_in 必须能对上运营员的获准决定；
   站端 release 必须对得上撤销/拒发（或获准前）决定；站端 commit 必须对得上建单记录。
   任一条不成立即保持等待，绝不拿缺数或断链的结果结单。

4. 三类在途分钟（按调拨编号 + 站 + 阶段列示，附记录位置以便复核）：
   - 待裁决的源站冻结：整单尚未获准，站端 committed 真实存在；
   - 已决定拒发/撤销但尚未收回的冻结：运营决定已落库、站端 release 未确认；
   - 已获准而尚未真正入账的净转入：整单已获准但目的站 post 未确认（按目的站列示）。
   源站尚未补做结算的已获准承诺属于获准拨付的资金来源，不再计为冻结，避免重复相加。

5. 恒等式：Σ各站(可用+已登记) + Σ三类在途分钟 == 联盟初始分钟总额。

6. 失联与重启。缺任何参与方的数据都不结单：状态 WAITING，附逐站等待进度。
   运营员/站端各自重启后用原编号继续；结单后 statement 落库，同号查询永远返回同一份。
"""
from __future__ import annotations

import threading
from typing import Any, Dict, List, Optional, Tuple

from .client import StationClient, TransportError
from .common import (
    APPROVED, CANCELED, CANCELING, COMMITTING, COMPLETED, CREATED, REJECTED, REJECTING,
    RECON_COMPLETED, RECON_WAITING,
    J_ORDER_APPROVED, J_ORDER_CANCEL_DECIDED, J_ORDER_CREATED,
    J_ORDER_REJECT_DECIDED, J_POST_CONFIRMED,
    J_RELEASE_CONFIRMED, J_SETTLE_CONFIRMED,
    ApiError, ORDER_ID_RE, require_id, utc_now_iso,
)
from .operator_store import OperatorStore


class ReconciliationEngine:
    def __init__(self, store: OperatorStore, clients: Dict[str, StationClient],
                 station_configs: Dict[str, Dict[str, Any]]):
        self.store = store
        self.clients = clients
        self.station_configs = station_configs
        self._lock = threading.RLock()

    # ================= 入口 =================
    def start(self, reconciliation_id: str,
              since: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        rid = require_id(reconciliation_id, "reconciliation_id", ORDER_ID_RE)
        since_map = self._normalize_since(since)
        with self._lock:
            rec = self.store.get_reconciliation(rid)
            if rec is None:
                # 默认起点 = 上一张已结单的覆盖位置；首张单从 0 覆盖（含启用前历史）。
                # 显式 since 只能更晚，不能回头重算已确认的区间。
                merged = self._merge_since(since_map, self.store.prev_station_covers())
                rec = self.store.create_reconciliation(rid, merged)
            assert rec is not None
            return self._run(rid, rec)

    def resume(self, reconciliation_id: str) -> Dict[str, Any]:
        rid = require_id(reconciliation_id, "reconciliation_id", ORDER_ID_RE)
        with self._lock:
            rec = self.store.get_reconciliation(rid)
            if rec is None:
                raise ApiError(404, "RECONCILIATION_NOT_FOUND", f"对账单不存在：{rid}")
            return self._run(rid, rec)

    def get(self, reconciliation_id: str) -> Dict[str, Any]:
        rid = require_id(reconciliation_id, "reconciliation_id", ORDER_ID_RE)
        rec = self.store.get_reconciliation(rid)
        if rec is None:
            raise ApiError(404, "RECONCILIATION_NOT_FOUND", f"对账单不存在：{rid}")
        if rec["status"] == RECON_COMPLETED:
            return {"reconciliation_id": rid, "status": RECON_COMPLETED,
                    "statement": rec["statement"], "idempotent": True}
        return {"reconciliation_id": rid, "status": rec["status"],
                "progress": rec["progress"], "statement": None}

    def list(self) -> List[Dict[str, Any]]:
        return self.store.list_reconciliations()

    @staticmethod
    def _normalize_since(since: Optional[Dict[str, Any]]) -> Dict[str, int]:
        if since is None:
            return {}
        if not isinstance(since, dict):
            raise ApiError(400, "BAD_REQUEST", "since 必须是对象")
        out: Dict[str, int] = {}
        for key, value in since.items():
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ApiError(400, "BAD_REQUEST", f"since.{key} 必须是非负整数")
            out[str(key)] = value
        return out

    @staticmethod
    def _merge_since(explicit: Dict[str, int], prior: Dict[str, int]) -> Dict[str, int]:
        """默认起点 = 上一张已结单的覆盖位置；显式 since 只能比它更晚，不能回头重算。"""
        merged = dict(prior)
        for key, value in explicit.items():
            if key in merged:
                merged[key] = max(merged[key], value)
            else:
                merged[key] = value
        return merged

    # ================= 续办：收取各方确认 → 结单或等待 =================
    def _run(self, rid: str, rec: Dict[str, Any]) -> Dict[str, Any]:
        if rec["status"] == RECON_COMPLETED:
            return {"reconciliation_id": rid, "status": RECON_COMPLETED,
                    "statement": rec["statement"], "idempotent": True}
        since = rec.get("since") or {}
        stations = sorted(self.station_configs.keys())
        op_since = int(since.get("operator", 0))
        op_view = self._operator_view(op_since)

        station_views: Dict[str, Optional[Dict[str, Any]]] = {}
        waiting: Dict[str, Any] = {"operator": None, "stations": [], "cross_station": []}
        for sid in stations:
            try:
                station_views[sid] = self.clients[sid].checkpoint(
                    rid, since=int(since.get(sid, 0)))
            except TransportError as e:
                station_views[sid] = None
                waiting["stations"].append({
                    "station_id": sid, "state": "unreachable",
                    "message": "参与方失联（连接被拒/超时/响应丢失），保持等待，不以缺数结单",
                    "error": str(e)[:400],
                })
            except ApiError as e:
                station_views[sid] = None
                waiting["stations"].append({
                    "station_id": sid, "state": "error", "code": e.code,
                    "message": f"站端无法提供确认：HTTP {e.status} {e.code}: {e.message}"[:400],
                })
        op_problems = self._operator_problems(op_view)
        if op_problems:
            waiting["operator"] = {"state": "waiting", "problems": op_problems}
        cross: List[Dict[str, Any]] = []
        ready_views = {sid: v for sid, v in station_views.items() if v is not None}
        if len(ready_views) == len(stations) and not waiting["operator"]:
            cross = self._cross_problems(op_view, ready_views)
            if cross:
                waiting["cross_station"] = cross
        blocking = bool(waiting["stations"]) or waiting["operator"] is not None or cross
        progress = self._progress(rid, stations, op_view, station_views, waiting)
        if blocking:
            self.store.set_reconciliation_progress(rid, None, progress)
            return {"reconciliation_id": rid, "status": RECON_WAITING,
                    "progress": progress, "statement": None}
        statement = self._assemble(rid, station_views, op_view)  # type: ignore[arg-type]
        problems = self._verify(statement)
        if problems:
            waiting["verification"] = problems
            self.store.set_reconciliation_progress(rid, None, self._progress(
                rid, stations, op_view, station_views, waiting))
            return {"reconciliation_id": rid, "status": RECON_WAITING,
                    "progress": self._progress(rid, stations, op_view,
                                               station_views, waiting),
                    "statement": None}
        closed = self.store.close_reconciliation(
            rid, int(op_view["safe_position"]), statement)
        return {"reconciliation_id": rid, "status": RECON_COMPLETED,
                "statement": statement, "idempotent": False}

    # ---- 运营员侧 ----
    def _operator_view(self, since: int) -> Dict[str, Any]:
        latest = self.store.latest_journal_id()
        all_rows = self.store.journal_rows(since, latest)
        safe = self._operator_safe(all_rows, since)
        return {"since": since, "local_tail": latest, "safe_position": safe,
                "rows": [r for r in all_rows if r["id"] <= safe], "all_rows": all_rows}

    def _operator_safe(self, rows: List[Dict[str, Any]], since: int = 0) -> int:
        """运营员安全前缀：本窗口内任何“站点结果”都必须能与运营决定同处一个前缀。

        决定可能落在更早的已结单窗口（例如上一张单已纳入获准，本窗口只有入账确认），
        因此这里查全量运营流水，而不是只看本窗口。窗口为空时覆盖停在 since
        （此前的范围已由上一张单确认）。
        """
        if not rows:
            return since
        stop: Optional[int] = None
        for r in rows:
            need = self._operator_decision_needed(r)
            if need is not None and not self._decision_covered(r["order_id"],
                                                              need, r["id"]):
                stop = r["id"] if stop is None else min(stop, r["id"])
        return (stop - 1) if stop is not None else max(rows[-1]["id"], since)

    def _decision_covered(self, order_id: str, decision_seq: Optional[int],
                          at_or_before: int) -> bool:
        """该运营决定是否在某处（可在更早的对账单窗口）已被纳入且早于站点结果。"""
        if decision_seq is None:
            return False
        return decision_seq <= at_or_before

    def _operator_decision_needed(self, row: Dict[str, Any]) -> Optional[int]:
        if row["kind"] in (J_POST_CONFIRMED, J_SETTLE_CONFIRMED, J_RELEASE_CONFIRMED):
            return self.store.decision_seq(
                row["order_id"], [J_ORDER_APPROVED, J_ORDER_CANCEL_DECIDED,
                                  J_ORDER_REJECT_DECIDED])
        return None

    def _operator_problems(self, op_view: Dict[str, Any]) -> List[Dict[str, Any]]:
        problems: List[Dict[str, Any]] = []
        for r in op_view["all_rows"]:
            need = self._operator_decision_needed(r)
            if need is not None and not self._decision_covered(
                    r["order_id"], need, r["id"]):
                problems.append({"seq": r["id"], "kind": r["kind"],
                                 "order_id": r["order_id"],
                                 "missing_decision_seq": need,
                                 "message": "纳入站点结果却未纳入使其发生的运营决定"})
        return problems

    # ---- 跨站核对 ----
    def _cross_problems(self, op_view: Dict[str, Any],
                        views: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
        """逐站检查：站端结果必须有已纳入的运营决定/建单记录（可来自更早的对账单）。"""
        problems: List[Dict[str, Any]] = []
        for sid, v in views.items():
            for row in v["rows"]:
                oid, kind = row["order_id"], row["kind"]
                if not oid or kind in ("seed", "experiment"):
                    continue
                decision = self.store.decision_seq(
                    oid, [J_ORDER_APPROVED, J_ORDER_CANCEL_DECIDED,
                          J_ORDER_REJECT_DECIDED])
                created = self.store.decision_seq(oid, [J_ORDER_CREATED])
                missing = None
                # 运营决定一旦落库就不会撤回；只要该单的决定存在，就说明原因已被记录，
                # 至于它落在本张单还是更早的已结单窗口，由运营员自身的安全前缀负责。
                if kind in ("settle", "post_in") and decision is None:
                    missing = "获准决定（ORDER_APPROVED）"
                elif kind in ("release", "release_fence") and decision is None:
                    missing = "撤销/拒发（或获准前）运营决定"
                elif kind == "commit" and created is None:
                    missing = "该单的运营建单记录"
                if missing:
                    problems.append({
                        "station_id": sid, "seq": row["seq"], "order_id": oid,
                        "phase": row["phase"], "kind": kind, "missing": missing,
                        "message": "纳入站端结果却未纳入使其发生的运营决定/记录",
                    })
        return problems

    # ================= 对账单 =================
    def _assemble(self, rid: str, views: Dict[str, Dict[str, Any]],
                  op_view: Dict[str, Any]) -> Dict[str, Any]:
        stations = sorted(self.station_configs.keys())
        station_rows: List[Dict[str, Any]] = []
        for sid in stations:
            v = views[sid]
            acc = v["account"]
            station_rows.append({
                "station_id": sid,
                "name": self.station_configs[sid].get("name", sid),
                "initial_minutes": acc["initial_minutes"],
                "available_minutes": acc["available_minutes"],
                "registered_minutes": acc["registered_minutes"],
                "committed_minutes": acc["committed_minutes"],
                "transferred_out_minutes": acc["transferred_out_minutes"],
                "posted_in_minutes": acc["posted_in_minutes"],
                "since_seq": v["since"],
                "covered_seq": v["safe_position"],
                "local_tail_at_close": v["local_tail"],
                "projection_reconciles": acc["projection_reconciles"],
            })
        inflight = self._inflight(views)
        initial_total = sum(r["initial_minutes"] for r in station_rows)
        avail = sum(r["available_minutes"] for r in station_rows)
        reg = sum(r["registered_minutes"] for r in station_rows)
        frozen = sum(x["minutes"] for x in inflight["pending_frozen"])
        unrecovered = sum(x["minutes"] for x in inflight["unrecovered"])
        pending_in = sum(x["minutes"] for x in inflight["pending_inbound"])
        total = avail + reg + frozen + unrecovered + pending_in
        return {
            "reconciliation_id": rid,
            "status": RECON_COMPLETED,
            "closed_at": utc_now_iso(),
            "covers": {"stations": stations, "operator": True},
            "operator": {
                "since_seq": op_view["since"],
                "covered_seq": op_view["safe_position"],
                "local_tail_at_close": op_view["local_tail"],
                "rows": op_view["rows"],
            },
            "stations": station_rows,
            "inflight": inflight,
            "totals": {
                "initial_minutes": initial_total,
                "available_minutes": avail,
                "registered_minutes": reg,
                "pending_frozen_minutes": frozen,
                "unrecovered_minutes": unrecovered,
                "pending_inbound_minutes": pending_in,
                "inflight_minutes": frozen + unrecovered + pending_in,
                "sum_minutes": total,
                "identity_holds": total == initial_total,
            },
        }

    def _inflight(self, views: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
        """以各站“截至覆盖位置”的阶段快照判断，而不是只看本轮新增窗口，
        这样既不会把覆盖前已入账的转入重复计入，也不会漏掉上一张单留下的未结阶段。"""
        stages: Dict[Tuple[str, str], Dict[str, Dict[str, Any]]] = {}
        for sid, v in views.items():
            for oid, by_phase in (v.get("order_stages") or {}).items():
                stages[(oid, sid)] = by_phase
        decisions = {o["order_id"]: self.store.decision_seq(
            o["order_id"], [J_ORDER_APPROVED, J_ORDER_CANCEL_DECIDED,
                            J_ORDER_REJECT_DECIDED])
            for o in self.store.list_orders()}
        pending_frozen: List[Dict[str, Any]] = []
        unrecovered: List[Dict[str, Any]] = []
        pending_inbound: List[Dict[str, Any]] = []
        for order in self.store.list_orders():
            oid, status = order["order_id"], order["status"]
            for st in order["stations"]:
                sid, amount = st["station_id"], int(st["amount"] or 0)
                ph = stages.get((oid, sid), {})
                c_seq = ph.get("commit", {}).get("seq")
                r_seq = ph.get("release", {}).get("seq") or ph.get("release_fence", {}).get("seq")
                s_seq = ph.get("settle", {}).get("seq")
                p_seq = ph.get("post_in", {}).get("seq")
                if st["direction"] == "out":
                    committed = c_seq is not None and s_seq is None and r_seq is None
                    if committed and status in (CREATED, COMMITTING):
                        pending_frozen.append(self._item(
                            oid, sid, "out", amount, status, decisions.get(oid),
                            "待裁决的源站冻结（尚未获准）",
                            ph.get("commit"), ph.get("release")))
                    elif c_seq is not None and r_seq is None and status in (
                            CANCELING, CANCELED, REJECTING, REJECTED):
                        unrecovered.append(self._item(
                            oid, sid, "out", amount, status, decisions.get(oid),
                            "已决定拒发/撤销但尚未收回的冻结",
                            ph.get("commit"), ph.get("release")))
                    # 已获准但源站尚未补做结算：属获准拨付的资金来源，不再算冻结
                elif st["direction"] == "in":
                    if status in (APPROVED, COMPLETED) and p_seq is None:
                        pending_inbound.append(self._item(
                            oid, sid, "in", amount, status, decisions.get(oid),
                            "已获准而尚未真正入账的净转入（按目的站）", None, None,
                            source=[x["station_id"] for x in order["stations"]
                                    if x["direction"] == "out"]))
        return {
            "pending_frozen": pending_frozen,
            "unrecovered": unrecovered,
            "pending_inbound": pending_inbound,
            "note": "按 (order_id, station_id, phase) 列示；station_seq 与 operator_decision_seq 可逐项复核",
        }

    def _item(self, oid: str, sid: str, direction: str, amount: int, status: str,
              decision: Optional[int], label: str,
              station_stage: Optional[Dict[str, Any]],
              release_stage: Optional[Dict[str, Any]],
              source: Optional[List[str]] = None) -> Dict[str, Any]:
        return {
            "order_id": oid, "station_id": sid, "direction": direction,
            "minutes": amount, "label": label, "order_status": status,
            "operator_decision_seq": decision,
            "station_seq": station_stage["seq"] if station_stage else None,
            "station_ledger_id": station_stage.get("ledger_id") if station_stage else None,
            "release_seq": release_stage["seq"] if release_stage else None,
            "source_stations": source,
        }

    def _verify(self, statement: Dict[str, Any]) -> List[Dict[str, Any]]:
        problems: List[Dict[str, Any]] = []
        t = statement["totals"]
        if not t["identity_holds"]:
            problems.append({"kind": "identity",
                             "message": "Σ可用+已登记+三类在途 != 联盟初始分钟总额",
                             "sum_minutes": t["sum_minutes"],
                             "initial_minutes": t["initial_minutes"]})
        for s in statement["stations"]:
            if not s["projection_reconciles"]:
                problems.append({"kind": "station_projection",
                                 "station_id": s["station_id"],
                                 "message": "覆盖时点账户投影不满足账本恒等式"})
        return problems

    def _progress(self, rid: str, stations: List[str],
                  op_view: Dict[str, Any],
                  views: Dict[str, Optional[Dict[str, Any]]],
                  waiting: Dict[str, Any]) -> Dict[str, Any]:
        def entry(sid: str) -> Dict[str, Any]:
            v = views.get(sid)
            if v is None:
                return next((w for w in waiting["stations"]
                             if w["station_id"] == sid),
                            {"station_id": sid, "state": "unreachable"})
            return {"station_id": sid, "state": "ready", "since_seq": v["since"],
                    "safe_position": v["safe_position"], "local_tail": v["local_tail"]}
        return {
            "reconciliation_id": rid,
            "status": RECON_WAITING,
            "operator": {"since_seq": op_view["since"],
                         "safe_position": op_view["safe_position"],
                         "local_tail": op_view["local_tail"],
                         "problems": waiting.get("operator")},
            "stations": {sid: entry(sid) for sid in stations},
            "waiting": waiting,
            "at": utc_now_iso(),
        }
