"""联盟运营员 HTTP 服务：一单办理的入口与状态查询。"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, Optional

from .client import StationClient
from .common import ApiError
from .booking_engine import BookingEngine
from .operator_engine import OperatorEngine
from .operator_store import OperatorStore
from .package_engine import PackageEngine
from .package_store import PackageStore
from .reconciliation import ReconciliationEngine


class OperatorContext:
    def __init__(self, store: OperatorStore, engine: OperatorEngine,
                 station_configs: Dict[str, Dict[str, Any]],
                 reconciliation: Any = None, bookings: Any = None,
                 packages: Any = None):
        self.store = store
        self.engine = engine
        self.station_configs = station_configs
        self.reconciliation = reconciliation
        self.bookings = bookings
        self.packages = packages


def make_operator_handler(ctx: OperatorContext):
    class OperatorHandler(BaseHTTPRequestHandler):
        server_version = "EMAllianceOperator/1.0"
        protocol_version = "HTTP/1.1"
        # ctx 在类创建后由工厂绑定到类属性

        def log_message(self, fmt: str, *args: Any) -> None:
            if os.environ.get("EMALLIANCE_QUIET"):
                return
            sys.stderr.write(f"[operator] {self.address_string()} {fmt % args}\n")
            sys.stderr.flush()

        def _send_json(self, status: int, obj: Dict[str, Any]) -> None:
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self) -> Dict[str, Any]:
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                raise ApiError(400, "BAD_REQUEST", "Content-Length 不合法")
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            try:
                data = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                raise ApiError(400, "BAD_JSON", "请求体不是合法 JSON")
            if not isinstance(data, dict):
                raise ApiError(400, "BAD_REQUEST", "请求体必须是 JSON 对象")
            return data

        def do_GET(self) -> None:  # noqa: N802
            self._dispatch("GET")

        def do_POST(self) -> None:  # noqa: N802
            self._dispatch("POST")

        def _dispatch(self, method: str) -> None:
            path = self.path.split("?", 1)[0]
            try:
                status, payload = self._route(method, path)
            except ApiError as e:
                self._send_json(e.status, e.to_body())
                return
            except Exception as e:
                import traceback
                traceback.print_exc()
                try:
                    self._send_json(500, {"error": "INTERNAL",
                                           "message": f"{type(e).__name__}: {e}"})
                except OSError:
                    pass
                return
            self._send_json(status, payload)

        def _route(self, method: str, path: str):
            ctx = self.ctx
            engine = ctx.engine

            if path == "/api/health" and method == "GET":
                return 200, {"ok": True, "service": "em-alliance-operator",
                             "stations": sorted(ctx.station_configs.keys())}

            if path == "/api/stations" and method == "GET":
                return 200, {"stations": list(ctx.station_configs.values())}

            # ---- 电镜预约 / 跨站改签 / 请求号查询续办 ----
            bookings = ctx.bookings
            if path == "/api/bookings" and method == "POST":
                body = self._read_json()
                snap = bookings.create_booking(body)
                return int(snap.get("http_status") or 200), snap
            # RESTful 集合别名：POST /api/reservations 等价于 POST /api/bookings
            if path == "/api/reservations" and method == "POST":
                body = self._read_json()
                snap = bookings.create_booking(body)
                return int(snap.get("http_status") or 200), snap
            if re.fullmatch(r"/api/bookings/[^/]+", path) and method == "GET":
                rid = path.split("/")[3]
                return 200, bookings.get_booking(rid)
            if re.fullmatch(r"/api/bookings/[^/]+/advance", path) and method == "POST":
                rid = path.split("/")[3]
                return 200, bookings.advance_booking(rid)

            if path == "/api/reservations" and method == "GET":
                return 200, {"reservations": bookings.list_reservations()}
            if re.fullmatch(r"/api/reservations/[^/]+", path) and method == "GET":
                rid = path.split("/")[3]
                return 200, bookings.get_reservation(rid)

            if path == "/api/reschedules" and method == "POST":
                body = self._read_json()
                snap = bookings.create_reschedule(body)
                return int(snap.get("http_status") or 200), snap
            if path == "/api/reschedules/advance-all" and method == "POST":
                return 200, bookings.advance_all_requests()
            if re.fullmatch(r"/api/reschedules/[^/]+/advance", path) and method == "POST":
                rid = path.split("/")[3]
                return 200, bookings.advance_reschedule(rid)
            if re.fullmatch(r"/api/reschedules/[^/]+", path) and method == "GET":
                rid = path.split("/")[3]
                return 200, bookings.get_reschedule(rid)
            if path == "/api/reservation-requests/advance-all" and method == "POST":
                return 200, bookings.advance_all_requests()

            if path == "/api/orders" and method == "POST":
                body = self._read_json()
                order_id = body.get("order_id")
                rows = body.get("rows")
                snapshot, duplicate = engine.create_order(order_id, rows)
                snapshot["duplicate"] = duplicate
                return (200 if duplicate else 201), snapshot

            if path == "/api/orders" and method == "GET":
                return 200, {"orders": ctx.store.list_orders()}

            if path == "/api/advance-all" and method == "POST":
                snaps = engine.advance_all()
                return 200, {"orders": snaps}

            # ---- 联盟对账：发起 / 续办 / 查询 ----
            rec = ctx.reconciliation
            if path == "/api/reconciliations" and method == "POST":
                body = self._read_json()
                rid = body.get("reconciliation_id")
                result = rec.start(rid, body.get("since"))
                return (200 if result.get("idempotent") else 201), result
            if path == "/api/reconciliations" and method == "GET":
                return 200, {"reconciliations": rec.list()}
            if (re.fullmatch(r"/api/reconciliations/[^/]+/resume", path) and
                    method == "POST"):
                rid = path.split("/")[3]
                result = rec.resume(rid)
                return (200 if result.get("idempotent") else 201), result
            if re.fullmatch(r"/api/reconciliations/[^/]+", path) and method == "GET":
                rid = path.split("/")[3]
                return 200, rec.get(rid)

            # /api/orders/<oid>/...
            parts = [p for p in path.split("/") if p]
            # ['api', 'orders', '<oid>', 'cancel'|'advance']
            if len(parts) == 4 and parts[0] == "api" and parts[1] == "orders":
                oid = parts[2]
                action = parts[3]
                if action == "cancel" and method == "POST":
                    return 200, engine.cancel_order(oid)
                if action == "advance" and method == "POST":
                    return 200, engine.advance_order(oid)

            if len(parts) == 3 and parts[0] == "api" and parts[1] == "orders" and method == "GET":
                oid = parts[2]
                order = ctx.store.get_order(oid)
                if order is None:
                    raise ApiError(404, "ORDER_NOT_FOUND", f"调拨单不存在：{oid}")
                return 200, order

            # ================= 可追溯电镜结果包：发布 / 领取 / 撤回 / 查询 =================
            pkg = ctx.packages
            if path == "/api/packages" and method == "POST":
                body = self._read_json()
                return 200, pkg.publish(body.get("package_id"), body.get("manifest"))
            if path == "/api/packages" and method == "GET":
                return 200, {"packages": pkg.store.list_packages()}
            if path == "/api/packages/audit" and method == "GET":
                return 200, {"audit": pkg.store.list_audit()}
            if (re.fullmatch(r"/api/packages/[^/]+/contents", path) and
                    method == "GET"):
                pid = path.split("/")[3]
                return 200, pkg.fetch(pid)
            if (re.fullmatch(r"/api/packages/[^/]+/references", path) and
                    method == "GET"):
                pid = path.split("/")[3]
                return 200, pkg.references(pid)
            if (re.fullmatch(r"/api/packages/[^/]+/withdraw", path) and
                    method == "POST"):
                pid = path.split("/")[3]
                body = self._read_json()
                reason = body.get("reason", "")
                if reason is not None and not isinstance(reason, str):
                    raise ApiError(400, "BAD_REQUEST", "reason 必须是字符串")
                return 200, pkg.withdraw(pid, reason or "")
            if (re.fullmatch(r"/api/packages/[^/]+/audit", path) and
                    method == "GET"):
                pid = path.split("/")[3]
                return 200, {"package_id": pid,
                             "audit": pkg.store.list_audit(pid)}
            if re.fullmatch(r"/api/packages/[^/]+", path) and method == "GET":
                pid = path.split("/")[3]
                row = pkg.store.get(pid)
                if row is None:
                    raise ApiError(404, "PACKAGE_NOT_FOUND",
                                   f"发布编号 {pid} 从未受理")
                return 200, row

            raise ApiError(404, "NOT_FOUND", f"未知路由：{method} {path}")

    OperatorHandler.ctx = ctx  # type: ignore[attr-defined]
    return OperatorHandler


def build_operator(store: OperatorStore, station_urls: Dict[str, str],
                   station_configs: Optional[Dict[str, Dict[str, Any]]] = None,
                   host: str = "127.0.0.1", port: int = 0, timeout: float = 8.0):
    clients = {sid: StationClient(sid, url, timeout=timeout) for sid, url in station_urls.items()}
    engine = OperatorEngine(store, clients)
    configs = station_configs or {sid: {"id": sid, "base_url": url}
                                  for sid, url in station_urls.items()}
    reconciliation = ReconciliationEngine(store, clients, configs)
    bookings = BookingEngine(store, clients, configs)
    # 结果包台账与调拨/预约共用同一个 operator.db（独立连接、独立表）
    package_store = PackageStore(store.db_path)
    packages = PackageEngine(package_store, clients)
    ctx = OperatorContext(store=store, engine=engine, station_configs=configs,
                          reconciliation=reconciliation, bookings=bookings,
                          packages=packages)
    handler_cls = make_operator_handler(ctx)
    httpd = ThreadingHTTPServer((host, port), handler_cls)
    httpd.daemon_threads = True
    httpd.package_store = package_store  # type: ignore[attr-defined]
    return httpd, engine


def load_station_configs(config_path: str):
    cfg = json.loads(Path(config_path).read_text(encoding="utf-8"))
    stations = cfg.get("stations", [])
    urls = {st["id"]: st["base_url"] for st in stations}
    configs = {st["id"]: st for st in stations}
    op_cfg = cfg.get("operator", {})
    return urls, configs, op_cfg


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="电镜机时联批调拨-联盟运营员服务")
    parser.add_argument("--config", default="config/stations.json",
                        help="站点演示配置（含各站 base_url 与初始分钟）")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--db", default="data/operator.db")
    parser.add_argument("--timeout", type=float, default=8.0)
    args = parser.parse_args(argv)

    urls, configs, op_cfg = load_station_configs(args.config)
    port = args.port or int(op_cfg.get("port", 8200))
    host = args.host or op_cfg.get("host", "127.0.0.1")
    db_path = args.db or op_cfg.get("db", "data/operator.db")

    store = OperatorStore(db_path)
    httpd, _engine = build_operator(store, urls, configs, host=host, port=port,
                                    timeout=args.timeout)
    actual_port = httpd.server_address[1]
    print(f"READY operator url=http://{host}:{actual_port} db={Path(db_path).resolve()} "
          f"stations={sorted(urls)}", flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.shutdown()
        httpd.server_close()
        # build_operator 内为结果包台账打开了同一 db 文件的独立连接
        package_store = getattr(httpd, "package_store", None)
        if package_store is not None:
            package_store.close()
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
