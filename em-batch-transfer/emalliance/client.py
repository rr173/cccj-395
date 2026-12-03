"""HTTP 客户端。

关键语义：任何链路层面的失败（连接被拒、响应丢失、超时、连接重置）都包装成
TransportError —— 它表示“结果暂时不确定”，调用方必须用原单号同内容重试/查询，
绝不能把它当成站点明确拒绝。只有收到带稳定错误码的 HTTP 响应才是业务结论。
"""
from __future__ import annotations

import http.client
import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, Optional, Tuple

from .common import ApiError


class TransportError(Exception):
    """链路中断 / 响应丢失 / 超时：请求可能已在对端生效，也可能未到达。"""


def _loads(raw: bytes) -> Dict[str, Any]:
    if not raw:
        return {}
    try:
        data = json.loads(raw.decode("utf-8"))
        return data if isinstance(data, dict) else {"data": data}
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {"raw": raw.decode("utf-8", errors="replace")}


class HttpClient:
    def __init__(self, base_url: str, timeout: float = 8.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def request(self, method: str, path: str, payload: Optional[Dict[str, Any]] = None,
                timeout: Optional[float] = None) -> Tuple[int, Dict[str, Any]]:
        url = self.base_url + path
        data = None
        headers = {"Accept": "application/json"}
        if payload is not None:
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json; charset=utf-8"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.timeout) as resp:
                return resp.status, _loads(resp.read())
        except urllib.error.HTTPError as e:  # 收到了完整 HTTP 错误响应 = 明确业务结论
            body = _loads(e.read())
            code = body.get("error") if isinstance(body, dict) else None
            message = body.get("message", "") if isinstance(body, dict) else f"HTTP {e.code}"
            # 与服务端 ApiError 口径一致：details 取错误信封内层 details；
            # 没有内层对象时退化为整个响应体（保留 raw 等信息）。
            inner = body.get("details") if isinstance(body, dict) else None
            details = inner if isinstance(inner, dict) else (
                body if isinstance(body, dict) else {"raw": body})
            raise ApiError(e.code, code or f"HTTP_{e.code}", message or f"HTTP {e.code}",
                           details) from e
        except (urllib.error.URLError, http.client.HTTPException, OSError, TimeoutError) as e:
            raise TransportError(f"{method} {path} 链路异常：{type(e).__name__}: {e}") from e


def _quote(oid: str) -> str:
    return urllib.parse.quote(oid, safe="")


class StationClient:
    """站端服务客户端（每个站点一个 base_url）。"""

    def __init__(self, station_id: str, base_url: str, timeout: float = 8.0):
        self.station_id = station_id
        self.http = HttpClient(base_url, timeout)

    def health(self) -> Dict[str, Any]:
        return self.http.request("GET", "/api/health")[1]

    def account(self) -> Dict[str, Any]:
        return self.http.request("GET", "/api/account")[1]

    def experiments(self) -> Dict[str, Any]:
        return self.http.request("GET", "/api/experiments")[1]

    def register_experiment(self, experiment_id: str, minutes: int) -> Dict[str, Any]:
        return self.http.request("POST", "/api/experiments",
                                 {"experiment_id": experiment_id, "minutes": minutes})[1]

    # ---- 调拨四动作，全部以 (order_id) 为幂等键 ----
    def commit(self, order_id: str, amount: int) -> Dict[str, Any]:
        """净转出站承诺净转出额（冻结可用分钟）。"""
        return self.http.request("PUT", f"/api/orders/{_quote(order_id)}/commit",
                                 {"amount": amount})[1]

    def release(self, order_id: str, amount: int) -> Dict[str, Any]:
        """撤销/拒发补偿：收回承诺，把冻结额度恢复为可用。"""
        return self.http.request("POST", f"/api/orders/{_quote(order_id)}/release",
                                 {"amount": amount})[1]

    def settle(self, order_id: str, amount: int) -> Dict[str, Any]:
        """整单获准后：承诺额度正式离开本站（已冻结部分转为转出）。"""
        return self.http.request("POST", f"/api/orders/{_quote(order_id)}/settle",
                                 {"amount": amount})[1]

    def post_in(self, order_id: str, amount: int) -> Dict[str, Any]:
        """净转入站入账（获准后才调用，此前不得提前增加可用）。"""
        return self.http.request("POST", f"/api/orders/{_quote(order_id)}/post-in",
                                 {"amount": amount})[1]

    def order_state(self, order_id: str) -> Dict[str, Any]:
        return self.http.request("GET", f"/api/orders/{_quote(order_id)}")[1]

    # ---- 电镜预约 / 跨站改签（站端动作，全部以请求号幂等） ----
    def reservation_create(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        return self.http.request("POST", "/api/reservations/create", payload)

    def reservation_hold(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        return self.http.request("POST", "/api/reservations/hold", payload)

    def reservation_activate(self, reservation_id: str, payload: Dict[str, Any]
                             ) -> Tuple[int, Dict[str, Any]]:
        return self.http.request(
            "POST", f"/api/reservations/{_quote(reservation_id)}/activate", payload)

    def reservation_surrender(self, reservation_id: str, payload: Dict[str, Any]
                              ) -> Tuple[int, Dict[str, Any]]:
        return self.http.request(
            "POST", f"/api/reservations/{_quote(reservation_id)}/surrender", payload)

    def reservation_release_hold(self, reservation_id: str, payload: Dict[str, Any]
                                 ) -> Tuple[int, Dict[str, Any]]:
        return self.http.request(
            "POST", f"/api/reservations/{_quote(reservation_id)}/release-hold", payload)

    def reservation_verify(self, reservation_id: str, payload: Dict[str, Any]
                          ) -> Tuple[int, Dict[str, Any]]:
        return self.http.request(
            "POST", f"/api/reservations/{_quote(reservation_id)}/verify", payload)

    def reservation_state(self, reservation_id: str) -> Dict[str, Any]:
        return self.http.request(
            "GET", f"/api/reservations/{_quote(reservation_id)}")[1]

    def list_reservations(self) -> Dict[str, Any]:
        return self.http.request("GET", "/api/reservations")[1]

    def checkpoint(self, checkpoint_id: str, since: int = 0) -> Dict[str, Any]:
        """对账确认：报告 (since, 本地尾部] 这段连续历史与安全位置。"""
        return self.http.request(
            "POST", "/api/reconcile/checkpoint",
            {"checkpoint_id": checkpoint_id, "since": since})[1]

    # ---- 可追溯电镜结果包：校准 / 结果版本（站端域） ----
    def register_calibration(self, calibration_id: str, note: str = "") -> Tuple[int, Dict[str, Any]]:
        return self.http.request("POST", "/api/calibrations",
                                 {"calibration_id": calibration_id, "note": note})

    def confirm_calibration(self, calibration_id: str) -> Dict[str, Any]:
        return self.http.request(
            "POST", f"/api/calibrations/{_quote(calibration_id)}/confirm", {})[1]

    def withdraw_calibration(self, calibration_id: str) -> Dict[str, Any]:
        return self.http.request(
            "POST", f"/api/calibrations/{_quote(calibration_id)}/withdraw", {})[1]

    def get_calibration(self, calibration_id: str) -> Dict[str, Any]:
        return self.http.request(
            "GET", f"/api/calibrations/{_quote(calibration_id)}")[1]

    def list_calibrations(self) -> Dict[str, Any]:
        return self.http.request("GET", "/api/calibrations")[1]

    def register_result(self, experiment_id: str, version: str,
                        content: Any, calibration_id: str) -> Dict[str, Any]:
        return self.http.request("POST", "/api/results", {
            "experiment_id": experiment_id, "version": version,
            "content": content, "calibration_id": calibration_id})[1]

    def withdraw_result(self, experiment_id: str, version: str) -> Dict[str, Any]:
        return self.http.request(
            "POST",
            f"/api/results/{_quote(experiment_id)}/{_quote(version)}/withdraw",
            {})[1]

    def get_result(self, experiment_id: str, version: str) -> Dict[str, Any]:
        return self.http.request(
            "GET", f"/api/results/{_quote(experiment_id)}/{_quote(version)}")[1]

    def list_results(self) -> Dict[str, Any]:
        return self.http.request("GET", "/api/results")[1]

    def resolve_refs(self, refs: list) -> Dict[str, Any]:
        """运营端批量求值：一次只读事务拿到本批引用的当前权威状态与内容。"""
        return self.http.request("POST", "/api/results/resolve",
                                 {"refs": refs})[1]

    def result_audit(self) -> Dict[str, Any]:
        return self.http.request("GET", "/api/results/audit")[1]

    # ---- 演示/测试用故障注入 ----
    def fault_control(self, **kw: Any) -> Dict[str, Any]:
        return self.http.request("POST", "/__fault/control", kw)[1]

    def fault_status(self) -> Dict[str, Any]:
        return self.http.request("GET", "/__fault/status")[1]


class OperatorClient:
    """联盟运营员服务客户端。"""

    def __init__(self, base_url: str, timeout: float = 8.0):
        self.http = HttpClient(base_url, timeout)

    def health(self) -> Dict[str, Any]:
        return self.http.request("GET", "/api/health")[1]

    def stations(self) -> Dict[str, Any]:
        return self.http.request("GET", "/api/stations")[1]

    def create_order(self, order_id: str, rows: list) -> Tuple[int, Dict[str, Any]]:
        return self.http.request("POST", "/api/orders", {"order_id": order_id, "rows": rows})

    def list_orders(self) -> Dict[str, Any]:
        return self.http.request("GET", "/api/orders")[1]

    def get_order(self, order_id: str) -> Dict[str, Any]:
        return self.http.request("GET", f"/api/orders/{_quote(order_id)}")[1]

    def cancel_order(self, order_id: str) -> Dict[str, Any]:
        return self.http.request("POST", f"/api/orders/{_quote(order_id)}/cancel", {})[1]

    def advance_order(self, order_id: str) -> Dict[str, Any]:
        """驱动一次状态机推进（承诺/补偿/兑现/重试）。"""
        return self.http.request("POST", f"/api/orders/{_quote(order_id)}/advance", {})[1]

    def advance_all(self) -> Dict[str, Any]:
        return self.http.request("POST", "/api/advance-all", {})[1]

    # ---- 联盟对账：按编号发起 / 续办 / 查询 ----
    def reconcile_start(self, reconciliation_id: str,
                        since: Optional[Dict[str, int]] = None) -> Dict[str, Any]:
        body: Dict[str, Any] = {"reconciliation_id": reconciliation_id}
        if since is not None:
            body["since"] = since
        return self.http.request("POST", "/api/reconciliations", body)[1]

    def reconcile_resume(self, reconciliation_id: str) -> Dict[str, Any]:
        return self.http.request(
            "POST", f"/api/reconciliations/{_quote(reconciliation_id)}/resume", {})[1]

    def reconcile_get(self, reconciliation_id: str) -> Dict[str, Any]:
        return self.http.request(
            "GET", f"/api/reconciliations/{_quote(reconciliation_id)}")[1]

    def reconcile_list(self) -> Dict[str, Any]:
        return self.http.request("GET", "/api/reconciliations")[1]

    # ---- 电镜预约 / 跨站改签（运营端入口） ----
    def booking_create(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        return self.http.request("POST", "/api/bookings", payload)

    def booking_get(self, request_id: str) -> Dict[str, Any]:
        return self.http.request("GET", f"/api/bookings/{_quote(request_id)}")[1]

    def booking_advance(self, request_id: str) -> Dict[str, Any]:
        return self.http.request(
            "POST", f"/api/bookings/{_quote(request_id)}/advance", {})[1]

    def reservation_get(self, reservation_id: str) -> Dict[str, Any]:
        return self.http.request(
            "GET", f"/api/reservations/{_quote(reservation_id)}")[1]

    def reservation_list(self) -> Dict[str, Any]:
        return self.http.request("GET", "/api/reservations")[1]

    def reschedule_create(self, payload: Dict[str, Any]) -> Tuple[int, Dict[str, Any]]:
        return self.http.request("POST", "/api/reschedules", payload)

    def reschedule_get(self, request_id: str) -> Dict[str, Any]:
        return self.http.request("GET", f"/api/reschedules/{_quote(request_id)}")[1]

    def reschedule_advance(self, request_id: str) -> Dict[str, Any]:
        return self.http.request(
            "POST", f"/api/reschedules/{_quote(request_id)}/advance", {})[1]

    def reschedule_advance_all(self) -> Dict[str, Any]:
        return self.http.request("POST", "/api/reschedules/advance-all", {})[1]

    def reservation_requests_advance_all(self) -> Dict[str, Any]:
        return self.http.request("POST", "/api/reservation-requests/advance-all", {})[1]

    # ---- 可追溯电镜结果包：发布 / 领取 / 撤回 / 查询（运营端域） ----
    def publish_package(self, package_id: str, manifest: list) -> Dict[str, Any]:
        return self.http.request("POST", "/api/packages",
                                 {"package_id": package_id, "manifest": manifest})[1]

    def fetch_package(self, package_id: str) -> Dict[str, Any]:
        return self.http.request(
            "GET", f"/api/packages/{_quote(package_id)}/contents")[1]

    def get_package(self, package_id: str) -> Dict[str, Any]:
        return self.http.request(
            "GET", f"/api/packages/{_quote(package_id)}")[1]

    def list_packages(self) -> Dict[str, Any]:
        return self.http.request("GET", "/api/packages")[1]

    def withdraw_package(self, package_id: str, reason: str = "") -> Dict[str, Any]:
        return self.http.request(
            "POST", f"/api/packages/{_quote(package_id)}/withdraw",
            {"reason": reason})[1]

    def package_references(self, package_id: str) -> Dict[str, Any]:
        return self.http.request(
            "GET", f"/api/packages/{_quote(package_id)}/references")[1]

    def package_audit(self, package_id: Optional[str] = None) -> Dict[str, Any]:
        path = (f"/api/packages/{_quote(package_id)}/audit"
                if package_id else "/api/packages/audit")
        return self.http.request("GET", path)[1]
