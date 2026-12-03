"""测试公共设施：在 127.0.0.1 上启动真实 HTTP 服务 + 真实 SQLite。

与演示脚本的区别：测试用端口 0（系统分配），且服务跑在后台线程里；
restart() 会关闭服务与连接、用同一数据库文件和同一端口重新拉起，
用于验证“站端/运营员独立停机重启后凭原单号继续”。
"""
from __future__ import annotations

import os
import sys
import threading
import time
from pathlib import Path
from typing import Dict, List, Optional

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# 进程内测试服务器不打印每条 HTTP 访问日志（演示子进程的日志仍落文件）
os.environ.setdefault("EMALLIANCE_QUIET", "1")

from emalliance.client import OperatorClient, StationClient  # noqa: E402
from emalliance.operator_server import build_operator  # noqa: E402
from emalliance.operator_store import OperatorStore  # noqa: E402
from emalliance.station_server import make_station_server  # noqa: E402
from emalliance.station_store import StationStore  # noqa: E402


def wait_health(client, timeout: float = 10.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            if client.health().get("ok"):
                return True
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(0.05)
    raise AssertionError(f"服务未就绪：{last}")


class StationHarness:
    def __init__(self, tmp: Path, station_id: str, initial_minutes: int = 1000):
        self.tmp = Path(tmp)
        self.station_id = station_id
        self.initial_minutes = initial_minutes
        self.db_path = self.tmp / f"{station_id}.db"
        self.store: Optional[StationStore] = None
        self.httpd = None
        self.ctx = None
        self.thread: Optional[threading.Thread] = None
        self.port: Optional[int] = None
        self.client: Optional[StationClient] = None
        self._start(initial_minutes)

    def _start(self, initial_minutes: int) -> None:
        self.store = StationStore(str(self.db_path), self.station_id, initial_minutes)
        self.httpd, self.ctx = make_station_server(self.store, self.station_id, port=self.port or 0)
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.client = StationClient(self.station_id, f"http://127.0.0.1:{self.port}", timeout=5.0)
        wait_health(self.client)

    def stop(self) -> None:
        if self.httpd is not None:
            self.httpd.shutdown()
            self.httpd.server_close()
            self.httpd = None
        if self.store is not None:
            self.store.close()
            self.store = None

    def restart(self) -> None:
        """模拟站端进程停机后用同一数据库重启（初始分钟以库中已有台账为准）。"""
        port = self.port
        self.stop()
        self.port = port
        self._start(self.initial_minutes)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"


class OperatorHarness:
    def __init__(self, tmp: Path, stations: List[StationHarness]):
        self.tmp = Path(tmp)
        self.stations = {s.station_id: s for s in stations}
        self.db_path = self.tmp / "operator.db"
        self.store: Optional[OperatorStore] = None
        self.httpd = None
        self.engine = None
        self.thread: Optional[threading.Thread] = None
        self.port: Optional[int] = None
        self.client: Optional[OperatorClient] = None
        self._start()

    def _urls(self) -> Dict[str, str]:
        return {sid: h.url for sid, h in self.stations.items()}

    def _start(self) -> None:
        self.store = OperatorStore(str(self.db_path))
        self.httpd, self.engine = build_operator(
            self.store, self._urls(), port=self.port or 0, timeout=5.0)
        self.package_store = getattr(self.httpd, "package_store", None)
        self.port = self.httpd.server_address[1]
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.client = OperatorClient(f"http://127.0.0.1:{self.port}", timeout=5.0)
        wait_health(self.client)

    def stop(self) -> None:
        if self.httpd is not None:
            self.httpd.shutdown()
            self.httpd.server_close()
            self.httpd = None
        if self.package_store is not None:
            self.package_store.close()
            self.package_store = None
        if self.store is not None:
            self.store.close()
            self.store = None

    def restart(self) -> None:
        """模拟运营员进程重启：订单库与每站地址不变，凭原单号继续办理。"""
        port = self.port
        self.stop()
        self.port = port
        self._start()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"


def poll_until(predicate, timeout: float = 15.0, interval: float = 0.05, message: str = "条件未满足"):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except Exception as e:  # noqa: BLE001
            last = e
        time.sleep(interval)
    raise AssertionError(f"{message}（最后异常：{last}）")
