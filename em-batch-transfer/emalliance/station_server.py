"""站端 HTTP 服务：每个实验站一个进程、一个 SQLite 文件。

路由（服务本身只代表一个站，故路径不带站号）：
  GET  /api/health                     健康检查
  GET  /api/account                    查询可用/已登记/已冻结等分钟
  GET  /api/experiments                实验登记列表
  POST /api/experiments                登记已用机时 {experiment_id, minutes}（幂等）
  PUT  /api/orders/<oid>/commit        净转出承诺 {amount}（幂等）
  POST /api/orders/<oid>/release       收回承诺 {amount}（幂等，撤销/补偿）
  POST /api/orders/<oid>/settle        获准后源端结算 {amount}（幂等）
  POST /api/orders/<oid>/post-in       净转入入账 {amount}（幂等）
  GET  /api/orders/<oid>               查询本站该单状态（重启/不确定后对账）
  POST /__fault/control                演示/测试故障注入 {drop_next, match, reset}
  GET  /__fault/status                 故障状态

故障注入 drop_next：业务事务已提交后丢弃响应并直接断开连接，
对客户端表现为“响应丢失/链路中断”，而站端效果已持久化。
"""
from __future__ import annotations

import argparse
import json
import os
import re
import socket
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

from .common import (
    ApiError, CALIBRATION_ID_RE, EXPERIMENT_ID_RE, ORDER_ID_RE,
    REQUEST_ID_RE, RESERVATION_ID_RE, VERSION_RE,
    require_id, require_positive_int,
)
from .station_store import StationStore


class FaultState:
    """进程内故障开关（重启即清除，模拟真实链路故障而非持久状态）。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.drop_next = 0
        self.match: Optional[str] = None
        self.dropped_total = 0

    def arm(self, drop_next: int = 1, match: Optional[str] = None) -> None:
        with self._lock:
            self.drop_next = max(0, int(drop_next))
            self.match = match

    def reset(self) -> None:
        with self._lock:
            self.drop_next = 0
            self.match = None

    def consume_drop(self, path: str) -> bool:
        with self._lock:
            if self.drop_next > 0 and (not self.match or self.match in path):
                self.drop_next -= 1
                self.dropped_total += 1
                return True
            return False

    def status(self) -> Dict[str, Any]:
        with self._lock:
            return {"drop_next": self.drop_next, "match": self.match,
                    "dropped_total": self.dropped_total}


class StationContext:
    def __init__(self, store: StationStore, station_id: str, fault: FaultState):
        self.store = store
        self.station_id = station_id
        self.fault = fault


_ORDER_PATH_RE = re.compile(r"^/api/orders/([^/]+)/(commit|release|settle|post-in)$")
_RES_ACTION_PATH_RE = re.compile(
    r"^/api/reservations/([^/]+)/(activate|surrender|release-hold|verify)$")


def _require_epoch_minutes(body: Dict[str, Any]) -> Tuple[int, int]:
    start = body.get("start_min")
    end = body.get("end_min")
    if isinstance(start, bool) or not isinstance(start, int) or start < 0:
        raise ApiError(400, "BAD_REQUEST", "start_min 必须是非负整数（绝对 epoch 分钟）")
    if isinstance(end, bool) or not isinstance(end, int) or end <= start:
        raise ApiError(400, "BAD_REQUEST", "end_min 必须是大于 start_min 的整数")
    return start, end


def make_station_handler(ctx: StationContext):
    class StationHandler(BaseHTTPRequestHandler):
        server_version = "EMAllianceStation/1.0"
        protocol_version = "HTTP/1.1"

        # ctx 在类创建后由工厂绑定到类属性；方法内通过 self.ctx 访问

        def log_message(self, fmt: str, *args: Any) -> None:
            if os.environ.get("EMALLIANCE_QUIET"):
                return
            sys.stderr.write(f"[station {self.ctx.station_id}] {self.address_string()} {fmt % args}\n")
            sys.stderr.flush()

        # ---- 收发工具 ----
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
            if length > 1_000_000:
                raise ApiError(400, "BAD_REQUEST", "请求体过大")
            raw = self.rfile.read(length)
            try:
                data = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                raise ApiError(400, "BAD_JSON", "请求体不是合法 JSON")
            if not isinstance(data, dict):
                raise ApiError(400, "BAD_REQUEST", "请求体必须是 JSON 对象")
            return data

        def _drop_response(self) -> None:
            """业务已落库后丢弃响应：直接掐断连接，不发送任何 HTTP 应答。"""
            if not os.environ.get("EMALLIANCE_QUIET"):
                sys.stderr.write(
                    f"[station {self.ctx.station_id}] FAULT 丢弃响应 path={self.path}\n")
                sys.stderr.flush()
            self.close_connection = True
            try:
                self.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self.connection.close()
            except OSError:
                pass

        # ---- 路由 ----
        def do_GET(self) -> None:  # noqa: N802
            self._dispatch("GET")

        def do_POST(self) -> None:  # noqa: N802
            self._dispatch("POST")

        def do_PUT(self) -> None:  # noqa: N802
            self._dispatch("PUT")

        def _dispatch(self, method: str) -> None:
            path = self.path.split("?", 1)[0]
            try:
                status, payload = self._route(method, path)
            except ApiError as e:
                self._send_json(e.status, e.to_body())
                return
            except Exception as e:  # 服务端意外错误：不吞掉，返回 500（客户端按不确定重试）
                import traceback
                traceback.print_exc()
                try:
                    self._send_json(500, {"error": "INTERNAL", "message": f"{type(e).__name__}: {e}"})
                except OSError:
                    pass
                return
            # 故障注入：业务成功后、应答前丢响应
            if self.ctx.fault.consume_drop(self.path):
                self._drop_response()
                return
            self._send_json(status, payload)

        def _route(self, method: str, path: str) -> Tuple[int, Dict[str, Any]]:
            ctx = self.ctx
            store = ctx.store

            if path == "/api/health" and method == "GET":
                return 200, {"ok": True, "service": "em-alliance-station",
                              "station_id": ctx.station_id,
                              "fault": ctx.fault.status()}

            if path == "/api/account" and method == "GET":
                return 200, store.account()

            if path == "/api/reconcile/checkpoint" and method == "POST":
                body = self._read_json()
                cp_id = require_id(body.get("checkpoint_id"), "checkpoint_id", ORDER_ID_RE)
                since = body.get("since", 0)
                if isinstance(since, bool) or not isinstance(since, int) or since < 0:
                    raise ApiError(400, "BAD_REQUEST", "since 必须是非负整数")
                return 200, store.checkpoint(cp_id, since=since)

            if path == "/api/experiments":
                if method == "GET":
                    return 200, {"station_id": ctx.station_id,
                                 "experiments": store.list_experiments()}
                if method == "POST":
                    body = self._read_json()
                    exp_id = require_id(body.get("experiment_id"), "experiment_id", EXPERIMENT_ID_RE)
                    minutes = require_positive_int(body.get("minutes"), "minutes")
                    result = store.register_experiment(exp_id, minutes)
                    return 200 if result.get("duplicate") else 201, result

            # ---- 电镜预约：建约 / 改签锁定 / 激活 / 交出资格 / 释放 / 核销 / 查询 ----
            if path == "/api/reservations" and method == "GET":
                return 200, {"station_id": ctx.station_id,
                             "reservations": store.list_reservations()}

            if path in ("/api/reservations/create", "/api/reservations/hold") and method == "POST":
                body = self._read_json()
                req_id = require_id(body.get("request_id"), "request_id", REQUEST_ID_RE)
                rid = require_id(body.get("reservation_id"), "reservation_id", RESERVATION_ID_RE)
                start_min, end_min = _require_epoch_minutes(body)
                tz_label = body.get("tz", "")
                if tz_label is not None and not isinstance(tz_label, str):
                    raise ApiError(400, "BAD_REQUEST", "tz 必须是字符串")
                if path.endswith("/create"):
                    return store.create_reservation(
                        req_id, rid, start_min, end_min, tz_label)
                return store.hold_reservation(
                    req_id, rid, start_min, end_min, tz_label)

            mres = _RES_ACTION_PATH_RE.fullmatch(path)
            if mres and method == "POST":
                rid, action = mres.group(1), mres.group(2)
                body = self._read_json()
                req_id = require_id(body.get("request_id"), "request_id", REQUEST_ID_RE)
                if action == "activate":
                    seq = body.get("confirmation_seq")
                    if isinstance(seq, bool) or not isinstance(seq, int) or seq <= 0:
                        raise ApiError(400, "BAD_REQUEST", "confirmation_seq 必须是正整数")
                    return store.activate_reservation(req_id, rid, seq)
                if action == "surrender":
                    confirmation = body.get("confirmation")
                    if not isinstance(confirmation, str) or not confirmation:
                        raise ApiError(400, "BAD_REQUEST", "confirmation 不能为空")
                    return store.surrender_reservation(req_id, rid, confirmation)
                if action == "release-hold":
                    return store.release_hold(req_id, rid)
                if action == "verify":
                    confirmation = body.get("confirmation")
                    if not isinstance(confirmation, str) or not confirmation:
                        raise ApiError(400, "BAD_REQUEST", "confirmation 不能为空")
                    exp_id = require_id(body.get("experiment_id"), "experiment_id",
                                        EXPERIMENT_ID_RE)
                    return store.verify_reservation(
                        req_id, rid, confirmation, exp_id)

            if re.fullmatch(r"^/api/reservations/[^/]+$", path) and method == "GET":
                rid = path.rsplit("/", 1)[-1]
                view = store.get_reservation(rid)
                if view is None:
                    return 404, {"error": "RESERVATION_NOT_AT_STATION",
                                 "message": f"本站尚无预约 {rid} 的记录",
                                 "details": {"reservation_id": rid,
                                             "station_id": ctx.station_id}}
                return 200, view

            if path == "/__fault/control" and method == "POST":
                body = self._read_json()
                if body.get("reset"):
                    ctx.fault.reset()
                else:
                    times = body.get("drop_next", 0)
                    if times is not None:
                        if isinstance(times, bool) or not isinstance(times, int) or times < 0:
                            raise ApiError(400, "BAD_REQUEST", "drop_next 必须是非负整数")
                        ctx.fault.arm(drop_next=times, match=body.get("match"))
                return 200, {"ok": True, "fault": ctx.fault.status()}

            if path == "/__fault/status" and method == "GET":
                return 200, ctx.fault.status()

            m = _ORDER_PATH_RE.fullmatch(path)
            if m:
                order_id, action = m.group(1), m.group(2)
                if action == "commit" and method == "PUT":
                    body = self._read_json()
                    amount = require_positive_int(body.get("amount"), "amount")
                    return 200, store.commit_order(order_id, amount)
                if action == "release" and method == "POST":
                    body = self._read_json()
                    amount = require_positive_int(body.get("amount"), "amount")
                    return 200, store.release_order(order_id, amount)
                if action == "settle" and method == "POST":
                    body = self._read_json()
                    amount = require_positive_int(body.get("amount"), "amount")
                    return 200, store.settle_order(order_id, amount)
                if action == "post-in" and method == "POST":
                    body = self._read_json()
                    amount = require_positive_int(body.get("amount"), "amount")
                    return 200, store.post_incoming(order_id, amount)

            if re.fullmatch(r"^/api/orders/[^/]+$", path) and method == "GET":
                order_id = path.rsplit("/", 1)[-1]
                state = store.order_state(order_id)
                if state is None:
                    return 404, {"error": "ORDER_NOT_AT_STATION",
                                 "message": f"本站尚无调拨单 {order_id} 的任何记录",
                                 "details": {"order_id": order_id, "station_id": ctx.station_id}}
                return 200, state

            # ================= 可追溯电镜结果包：校准 / 结果版本 =================
            if path == "/api/calibrations" and method == "POST":
                body = self._read_json()
                cid = require_id(body.get("calibration_id"), "calibration_id",
                                 CALIBRATION_ID_RE)
                note = body.get("note", "")
                if note is not None and not isinstance(note, str):
                    raise ApiError(400, "BAD_REQUEST", "note 必须是字符串")
                result = store.register_calibration(cid, note or "")
                return 200 if result.get("duplicate") else 201, result

            if path == "/api/calibrations" and method == "GET":
                return 200, {"station_id": ctx.station_id,
                             "calibrations": store.list_calibrations()}

            if re.fullmatch(r"^/api/calibrations/[^/]+/confirm$", path) and method == "POST":
                cid = path.split("/")[3]
                return 200, store.confirm_calibration(cid)

            if re.fullmatch(r"^/api/calibrations/[^/]+/withdraw$", path) and method == "POST":
                cid = path.split("/")[3]
                return 200, store.withdraw_calibration_batch(cid)

            if re.fullmatch(r"^/api/calibrations/[^/]+$", path) and method == "GET":
                cid = path.rsplit("/", 1)[-1]
                view = store.get_calibration(cid)
                if view is None:
                    return 404, {"error": "CALIBRATION_NOT_FOUND",
                                 "message": f"本站尚无校准 {cid} 的记录",
                                 "details": {"calibration_id": cid,
                                             "station_id": ctx.station_id}}
                return 200, view

            if path == "/api/results" and method == "POST":
                body = self._read_json()
                exp_id = require_id(body.get("experiment_id"), "experiment_id",
                                    EXPERIMENT_ID_RE)
                version = require_id(body.get("version"), "version", VERSION_RE)
                cid = require_id(body.get("calibration_id"), "calibration_id",
                                 CALIBRATION_ID_RE)
                if "content" not in body:
                    raise ApiError(400, "BAD_REQUEST",
                                   "content 不能为空：每个结果版本固定一份小型 JSON 内容")
                return 201, store.register_result(exp_id, version, body["content"], cid)

            if path == "/api/results" and method == "GET":
                return 200, {"station_id": ctx.station_id,
                             "results": store.list_results()}

            if path == "/api/results/resolve" and method == "POST":
                # 运营端批量求值：一次只读事务返回本批来源的当前权威状态
                body = self._read_json()
                raw_refs = body.get("refs")
                if not isinstance(raw_refs, list) or not raw_refs:
                    raise ApiError(400, "BAD_REQUEST", "refs 必须是非空数组")
                refs = []
                for i, ref in enumerate(raw_refs):
                    if not isinstance(ref, dict):
                        raise ApiError(400, "BAD_REQUEST", f"refs[{i}] 必须是对象")
                    refs.append({
                        "experiment_id": require_id(
                            ref.get("experiment_id"), f"refs[{i}].experiment_id",
                            EXPERIMENT_ID_RE),
                        "version": require_id(
                            ref.get("version"), f"refs[{i}].version", VERSION_RE),
                    })
                return 200, store.resolve_refs(refs)

            if path == "/api/results/audit" and method == "GET":
                return 200, {"station_id": ctx.station_id,
                             "audit": store.list_result_audit()}

            if re.fullmatch(r"^/api/results/[^/]+/[^/]+/withdraw$", path) and method == "POST":
                # /api/results/<experiment_id>/<version>/withdraw
                parts = [p for p in path.split("/") if p]
                exp_id, version = parts[2], parts[3]
                return 200, store.withdraw_result(exp_id, version)

            if re.fullmatch(r"^/api/results/[^/]+/[^/]+$", path) and method == "GET":
                parts = [p for p in path.split("/") if p]
                exp_id, version = parts[2], parts[3]
                view = store.get_result(exp_id, version)
                if view is None:
                    return 404, {"error": "RESULT_NOT_FOUND",
                                 "message": f"本站尚无实验 {exp_id} 版本 {version} 的结果",
                                 "details": {"experiment_id": exp_id, "version": version,
                                             "station_id": ctx.station_id}}
                return 200, view

            raise ApiError(404, "NOT_FOUND", f"未知路由：{method} {path}")

    StationHandler.ctx = ctx  # type: ignore[attr-defined]
    return StationHandler


def make_station_server(store: StationStore, station_id: str,
                        host: str = "127.0.0.1", port: int = 0):
    fault = FaultState()
    ctx = StationContext(store=store, station_id=station_id, fault=fault)
    handler_cls = make_station_handler(ctx)
    httpd = ThreadingHTTPServer((host, port), handler_cls)
    httpd.daemon_threads = True
    return httpd, ctx


def _load_station_config(config_path: str, station_id: str) -> Dict[str, Any]:
    cfg = json.loads(Path(config_path).read_text(encoding="utf-8"))
    for st in cfg.get("stations", []):
        if st.get("id") == station_id:
            return st
    raise SystemExit(f"配置 {config_path} 中找不到站点 {station_id}")


def main(argv: Optional[list] = None) -> int:
    parser = argparse.ArgumentParser(description="电镜机时-站端记账服务（每站一个进程/数据库）")
    parser.add_argument("--station-id", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--db", default=None, help="SQLite 台账路径，默认 data/stations/<sid>.db")
    parser.add_argument("--initial-minutes", type=int, default=None)
    parser.add_argument("--config", default=None, help="演示配置 stations.json，用于补全端口/初始分钟")
    args = parser.parse_args(argv)

    port = args.port
    initial = args.initial_minutes
    if args.config:
        st = _load_station_config(args.config, args.station_id)
        if port is None and st.get("base_url"):
            port = int(re.search(r":(\d+)", st["base_url"]).group(1))
        if initial is None:
            initial = int(st.get("initial_minutes", 0))
    if port is None:
        parser.error("必须通过 --port 或 --config 提供端口")
    if initial is None:
        parser.error("必须通过 --initial-minutes 或 --config 提供初始可用分钟")
    db_path = args.db or f"data/stations/{args.station_id}.db"

    store = StationStore(db_path, args.station_id, initial)
    httpd, ctx = make_station_server(store, args.station_id, host=args.host, port=port)
    actual_port = httpd.server_address[1]
    print(f"READY station={args.station_id} url=http://{args.host}:{actual_port} "
          f"db={Path(db_path).resolve()} initial={initial}", flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.shutdown()
        httpd.server_close()
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
