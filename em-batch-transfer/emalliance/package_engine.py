"""结果包发布/领取求值引擎（运营端）。

核心口径（对应需求）：
1. 发布和每次领取都以本次办理期间“确实同时有效的全套来源”为依据——
   每次调用都实时沿引用闭包求值，不缓存站端状态与内容。
2. 三类结论，且响应只给状态和原因：
   - ERROR        引用不存在的来源 / 包环 / 引用未发布包（明确报错，不是等待）；
   - UNAVAILABLE  有依赖被撤回（包撤回、结果版本撤回、其校准撤回），影响沿引用传递；
   - WAITING      校准待确认，或断联等原因无法确认所需状态；
   - DELIVERED    全套来源同时有效。
   优先级：ERROR > UNAVAILABLE > WAITING > DELIVERED。
3. 同一原始版本经多条引用路径进入只交付一份（按 站/实验/版本 去重），
   但包间引用关系完整保留、可单独查询。
4. 只联系包实际涉及的站点：按条目分组，每站一次批量只读求值。
"""
from __future__ import annotations

import threading
from typing import Any, Dict, List, Set, Tuple

from .client import StationClient, TransportError
from .common import (
    CAL_PENDING, EVAL_DELIVERED, EVAL_ERROR, EVAL_UNAVAILABLE, EVAL_WAITING,
    PACKAGE_ID_RE, PKG_WITHDRAWN, REF_PACKAGE, REF_RESULT,
    ApiError, normalize_manifest, require_id, result_ref_key,
)
from .package_store import PackageStore

# 站端 resolve_refs 每条来源的 state -> 本引擎结论分类
_VALID = "valid"
_PENDING = "pending"
_NOT_FOUND = "not_found"
_RESULT_WITHDRAWN = "result_withdrawn"
_CAL_WITHDRAWN = "calibration_withdrawn"


class PackageEngine:
    def __init__(self, store: PackageStore, clients: Dict[str, StationClient]):
        self.store = store
        self.clients = clients  # station_id -> StationClient
        self._pkg_locks: Dict[str, threading.RLock] = {}
        self._locks_guard = threading.Lock()

    def _pkg_lock(self, package_id: str) -> threading.RLock:
        with self._locks_guard:
            lk = self._pkg_locks.get(package_id)
            if lk is None:
                lk = threading.RLock()
                self._pkg_locks[package_id] = lk
            return lk

    # ================= 发布 =================
    def publish(self, package_id: Any, raw_manifest: Any) -> Dict[str, Any]:
        """以发布编号受理一份非空清单并求值；重试沿用原编号和清单。

        结论口径（响应只给状态和原因）：
        - DELIVERED/WAITING/UNAVAILABLE：HTTP 200 + 状态信封；
        - 引用不存在/未发布/成环等结构问题：HTTP 422 明确报错（不是等待）。
        """
        pid = require_id(package_id, "package_id", PACKAGE_ID_RE)
        entries = normalize_manifest(raw_manifest, known_stations=set(self.clients.keys()))
        with self._pkg_lock(pid):
            # 第一次受理即固定来源；同号异清单在这里直接 409（永久拒绝，不做求值）
            accepted = self.store.accept_if_new(pid, entries)
            stored = accepted["row"]
            # 已撤回的包永久不可恢复：重试历史发布不能绕过撤回
            if stored["status"] == PKG_WITHDRAWN:
                return self._envelope(
                    pid, EVAL_UNAVAILABLE,
                    f"结果包 {pid} 已被永久撤回，重试不能恢复交付",
                    [{"kind": "package_withdrawn", "package_id": pid,
                      "reason": stored.get("withdraw_reason", "")}])
            evaluation = self._evaluate(pid, entries)
            if evaluation["status"] == EVAL_ERROR:
                raise ApiError(
                    422, "MANIFEST_SOURCE_ERROR", evaluation["reason"],
                    {"package_id": pid, "problems": evaluation["problems"]})
            if evaluation["status"] == EVAL_DELIVERED:
                self.store.mark_published(pid)
            return self._envelope(pid, evaluation["status"], evaluation["reason"],
                                  evaluation["problems"])

    # ================= 领取 =================
    def fetch(self, package_id: str) -> Dict[str, Any]:
        """凭编号获取包中各份结果内容及其来源；每次领取实时重算全套来源。"""
        with self._pkg_lock(package_id):
            row = self.store.get(package_id)
            if row is None:
                raise ApiError(404, "PACKAGE_NOT_FOUND",
                               f"发布编号 {package_id} 从未受理",
                               {"package_id": package_id})
            if row["status"] == PKG_WITHDRAWN:
                return self._envelope(
                    package_id, EVAL_UNAVAILABLE,
                    f"结果包 {package_id} 已被运营员永久撤回，停止交付",
                    [{"kind": "package_withdrawn", "package_id": package_id,
                      "reason": row.get("withdraw_reason", "")}])
            if not row["is_published"]:
                # 受理过但从未发布成功：GET 不产生副作用，不能在领取时隐式发布。
                # 此时按固定清单重算，给出等待/不可用/明确报错；若来源已全部有效，
                # 仍要求先以同编号同清单重试发布，发布成功后才可领取内容。
                evaluation = self._evaluate(package_id, row["manifest"])
                if evaluation["status"] == EVAL_ERROR:
                    raise ApiError(
                        422, "PACKAGE_SOURCE_ERROR", evaluation["reason"],
                        {"package_id": package_id,
                         "problems": evaluation["problems"]})
                if evaluation["status"] == EVAL_DELIVERED:
                    return self._envelope(
                        package_id, EVAL_WAITING,
                        f"结果包 {package_id} 尚未发布成功：来源现已齐备，"
                        "请用原编号和原清单重试发布后再领取",
                        [{"kind": "package_not_published",
                          "package_id": package_id,
                          "reason": "包已受理但未发布成功，GET 不隐式发布"}])
                return self._envelope(package_id, evaluation["status"],
                                      evaluation["reason"], evaluation["problems"])
            evaluation = self._evaluate(package_id, row["manifest"])
            if evaluation["status"] == EVAL_ERROR:
                raise ApiError(
                    422, "PACKAGE_SOURCE_ERROR", evaluation["reason"],
                    {"package_id": package_id,
                     "problems": evaluation["problems"]})
            if evaluation["status"] != EVAL_DELIVERED:
                return self._envelope(package_id, evaluation["status"],
                                      evaluation["reason"], evaluation["problems"])
            return {
                "package_id": package_id,
                "status": EVAL_DELIVERED,
                "reason": evaluation["reason"],
                "problems": [],
                # 每份结果都带完整来源（站/实验/版本/校准），同原始版本去重后只一份
                "contents": evaluation["unique_results"],
            }

    def withdraw(self, package_id: str, reason: str = "") -> Dict[str, Any]:
        with self._pkg_lock(package_id):
            return self.store.withdraw(package_id, reason)

    # ================= 引用关系查询 =================
    def references(self, package_id: str) -> Dict[str, Any]:
        """返回直接清单、传递引用闭包与去重后的原始结果来源（不做交付）。"""
        row = self.store.get(package_id)
        if row is None:
            raise ApiError(404, "PACKAGE_NOT_FOUND",
                           f"发布编号 {package_id} 从未受理",
                           {"package_id": package_id})
        visited: Set[str] = set()
        order: List[str] = []
        edges: List[Dict[str, str]] = []
        result_keys: Dict[str, Dict[str, str]] = {}
        cycle: List[str] = []

        def walk(pid: str, chain: List[str]) -> None:
            if pid in visited:
                if pid in chain and not cycle:
                    start = chain.index(pid)
                    cycle.extend(chain[start:] + [pid])
                return
            visited.add(pid)
            order.append(pid)
            cur = self.store.get(pid)
            if cur is None:
                return
            for entry in cur["manifest"]:
                if entry["type"] == REF_RESULT:
                    key = result_ref_key(entry["station_id"],
                                         entry["experiment_id"], entry["version"])
                    result_keys.setdefault(key, {
                        "station_id": entry["station_id"],
                        "experiment_id": entry["experiment_id"],
                        "version": entry["version"]})
                else:
                    edges.append({"from_package": pid,
                                  "to_package": entry["package_id"]})
                    walk(entry["package_id"], chain + [pid])

        walk(package_id, [])
        return {
            "package_id": package_id,
            "stored_status": row["status"],
            "is_published": row["is_published"],
            "direct_manifest": row["manifest"],
            "package_closure": order,
            "package_edges": edges,
            "result_sources": list(result_keys.values()),
            "cycle_detected": cycle,
        }

    # ================= 核心求值 =================
    def _evaluate(self, root_package_id: str,
                  entries: List[Dict[str, Any]]) -> Dict[str, Any]:
        """沿引用闭包对整套来源求值，返回状态、原因、问题明细与去重后的结果。"""
        problems: List[Dict[str, Any]] = []
        unique: Dict[str, Dict[str, Any]] = {}
        # 按站收集本次求值需要确认的结果引用（只联系实际涉及的站点）
        station_refs: Dict[str, List[Dict[str, str]]] = {}
        visited_pkgs: Set[str] = set()

        def collect(pid: str, entries_of_pkg: List[Dict[str, Any]],
                    pkg_chain: List[str], is_root: bool = False) -> None:
            if pid in visited_pkgs:
                if pid in pkg_chain:
                    problems.append({
                        "kind": "package_cycle",
                        "package_id": pid,
                        "chain": pkg_chain + [pid],
                        "reason": "包间引用形成环，来源无法确定"})
                return
            visited_pkgs.add(pid)
            pkg_row = self.store.get(pid)
            if pkg_row is None:
                problems.append({
                    "kind": "package_not_found", "package_id": pid,
                    "reason": f"引用了不存在的结果包 {pid}"})
                return
            # 根包是本次正在发布/领取的对象：它自身的状态由调用方处理，
            # 不能把“尚未发布成功”的根包当成坏来源；只有被引用的子包才要求已发布。
            if not is_root:
                if pkg_row["status"] == PKG_WITHDRAWN:
                    problems.append({
                        "kind": "package_withdrawn", "package_id": pid,
                        "reason": f"结果包 {pid} 已被永久撤回"})
                    # 撤回也要继续展开，以便完整收集受影响的原始来源
                elif not pkg_row["is_published"]:
                    problems.append({
                        "kind": "package_not_published", "package_id": pid,
                        "reason": f"结果包 {pid} 尚未发布成功，不能作为来源引用"})
            for entry in entries_of_pkg:
                if entry["type"] == REF_RESULT:
                    sid = entry["station_id"]
                    station_refs.setdefault(sid, []).append({
                        "experiment_id": entry["experiment_id"],
                        "version": entry["version"]})
                else:
                    child = entry["package_id"]
                    child_row = self.store.get(child)
                    collect(child,
                            child_row["manifest"] if child_row else [],
                            pkg_chain + [pid])

        collect(root_package_id, entries, [], is_root=True)

        # 每站一次批量只读调用；同站重复引用去重，减少传输且取自同一快照
        for sid, refs in station_refs.items():
            dedup: Dict[Tuple[str, str], Dict[str, str]] = {}
            for ref in refs:
                dedup[(ref["experiment_id"], ref["version"])] = ref
            client = self.clients.get(sid)
            if client is None:
                # 清单结构校验已拦截未知站，这里是防御性分支
                problems.append({"kind": "unknown_station", "station_id": sid,
                                 "reason": f"站点 {sid} 未在运营端配置"})
                continue
            try:
                resp = client.resolve_refs(list(dedup.values()))
            except TransportError as e:
                # 断联/超时/响应丢失：无法确认所需状态 -> 等待，绝不当作撤回或不存在
                problems.append({"kind": "station_unreachable", "station_id": sid,
                                 "reason": f"站点 {sid} 当前无法确认来源状态：{e}"})
                continue
            for item in resp.get("results", []):
                key = result_ref_key(sid, item["experiment_id"], item["version"])
                state = item.get("state")
                base = {"station_id": sid,
                        "experiment_id": item["experiment_id"],
                        "version": item["version"]}
                if state == _VALID:
                    unique.setdefault(key, {**base, "content": item.get("content"),
                                            "calibration_id": item.get("calibration_id")})
                elif state == _PENDING:
                    problems.append({**base, "kind": "calibration_pending",
                                     "reason": item.get("reason", CAL_PENDING),
                                     "calibration_id": item.get("calibration_id")})
                elif state == _NOT_FOUND:
                    problems.append({**base, "kind": "source_not_found",
                                     "reason": "引用了不存在的结果版本",
                                     "detail": item})
                elif state in (_RESULT_WITHDRAWN, _CAL_WITHDRAWN):
                    # kind 直接用语义化原因码，便于调用方区分结果撤回与校准撤回
                    problems.append({**base, "kind": item.get("reason", state),
                                     "reason": item.get("reason", state),
                                     "calibration_id": item.get("calibration_id")})
                else:  # 防御：未知状态按等待处理而非误交付
                    problems.append({**base, "kind": "unknown_state",
                                     "reason": f"站端返回未知状态 {state!r}"})

        has_error = any(p["kind"] in ("source_not_found", "package_not_found",
                                      "package_not_published", "package_cycle",
                                      "unknown_station") for p in problems)
        has_unavailable = any(p["kind"] in ("result_withdrawn",
                                            "calibration_withdrawn",
                                            "package_withdrawn",
                                            "RESULT_VERSION_WITHDRAWN",
                                            "CALIBRATION_WITHDRAWN")
                              for p in problems)
        has_waiting = any(p["kind"] in ("calibration_pending",
                                        "station_unreachable",
                                        "unknown_state") for p in problems)
        if has_error:
            status, reason = EVAL_ERROR, "清单引用了不存在或不可作为来源的引用，明确报错"
        elif has_unavailable:
            status, reason = EVAL_UNAVAILABLE, "有依赖被撤回，影响沿引用关系传递，停止交付"
        elif has_waiting:
            status, reason = EVAL_WAITING, "校准待确认或站点状态暂时无法确认，请稍后凭原编号重试"
        else:
            status, reason = EVAL_DELIVERED, "全套来源在本次办理期间同时有效"
        return {"status": status, "reason": reason, "problems": problems,
                "unique_results": [unique[k] for k in sorted(unique)]}

    def _envelope(self, package_id: str, status: str, reason: str,
                  problems: List[Dict[str, Any]]) -> Dict[str, Any]:
        # 等待/不可用响应只给状态和原因（problems 为可选的机器可读原因明细），
        # 不附带任何结果内容，避免在来源失效期间泄露结果。
        return {"package_id": package_id, "status": status, "reason": reason,
                "problems": problems, "contents": []}
