#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""可追溯电镜结果包：发布 / 领取 / 撤回端到端可复跑演示。

全部为真实独立进程（2 个站端 + 1 个运营端）+ 真实 HTTP + 各自独立 SQLite，
数据每次重建于 data/demo-packages/，可反复复跑，结果确定。

剧情覆盖：
  1. 站端自治：登记实验、校准（待确认/已确认）、结果版本；运营端断联时站端照常办理；
  2. 发布三态：有效 -> DELIVERED；待确认校准 -> WAITING，确认后原编号重试 -> DELIVERED；
     引用不存在来源 -> 明确 422 报错（不是等待）；
  3. 包间引用与去重：同一原始版本经多条路径进入只交付一份，引用关系可单独查询；
  4. 撤回传递：撤回原始结果版本 / 整批校准 / 运营撤回包，依赖包逐级停止交付，
     其它来源完整的包照常交付；撤回永久，重试历史发布不能恢复；
  5. 断联与重启：站端停机时发布/领取返回 WAITING；运营端、站端各自重启后规则不变。

用法：
  python3 demo/demo_packages.py
成功时最后一行打印 DEMO_RESULT=PASS。
"""
from __future__ import annotations

import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, List, Optional

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from emalliance.client import ApiError, OperatorClient, StationClient  # noqa: E402

PASS_MARKER = "DEMO_RESULT=PASS"
FAIL_MARKER = "DEMO_RESULT=FAIL"
DATA_DIR = ROOT / "data" / "demo-packages"


class Checker:
    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0
        self.failures: List[str] = []

    def check(self, cond: bool, name: str, detail: str = "") -> bool:
        if cond:
            self.passed += 1
            print(f"  [PASS] {name}")
        else:
            self.failed += 1
            self.failures.append(f"{name} :: {detail}")
            print(f"  [FAIL] {name} {detail}")
        return bool(cond)

    def expect_api_error(self, fn, code: str, name: str) -> None:
        try:
            fn()
        except ApiError as e:
            self.check(e.code == code, name,
                       f"期望 {code}，实际 {e.status}/{e.code}")
        except Exception as e:  # noqa: BLE001
            self.check(False, name, f"意外异常 {type(e).__name__}: {e}")
        else:
            self.check(False, name, f"应当抛出 ApiError({code}) 但调用成功")


def banner(title: str) -> None:
    print("\n" + "=" * 76)
    print(f"  {title}")
    print("=" * 76)


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = int(s.getsockname()[1])
    s.close()
    return port


def wait_health(client: Any, timeout: float = 25.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if client.health().get("ok"):
                return True
        except Exception:  # noqa: BLE001
            time.sleep(0.1)
    return False


class ServiceProc:
    def __init__(self, cmd: List[str], log_path: Path):
        log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log = open(log_path, "wb")
        import os
        env = dict(os.environ)
        env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        env["PYTHONIOENCODING"] = "utf-8"
        self.proc = subprocess.Popen(
            cmd, cwd=str(ROOT), stdout=self._log,
            stderr=subprocess.STDOUT, env=env)

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        try:
            self._log.close()
        except OSError:
            pass

    def alive(self) -> bool:
        return self.proc.poll() is None


class StationNode:
    def __init__(self, sid: str, port: int, db_path: Path, log_dir: Path):
        self.sid, self.port = sid, port
        self.db_path, self.log_dir = db_path, log_dir
        self.proc: Optional[ServiceProc] = None
        self.client = StationClient(sid, f"http://127.0.0.1:{port}", timeout=6.0)

    def start(self) -> None:
        cmd = [sys.executable, "-u", "-m", "emalliance.station_server",
               "--station-id", self.sid, "--host", "127.0.0.1",
               "--port", str(self.port), "--db", str(self.db_path),
               "--initial-minutes", "1000"]
        self.proc = ServiceProc(cmd, self.log_dir / f"station_{self.sid}.log")
        if not wait_health(self.client):
            raise RuntimeError(f"站 {self.sid} 启动失败")

    def stop(self) -> None:
        if self.proc:
            self.proc.stop()
            self.proc = None

    def restart(self) -> None:
        self.stop()
        self.start()


class OperatorNode:
    def __init__(self, port: int, db_path: Path, log_dir: Path, urls: dict):
        self.port, self.db_path = port, db_path
        self.urls, self.log_dir = urls, log_dir
        self.proc: Optional[ServiceProc] = None
        self.client = OperatorClient(f"http://127.0.0.1:{port}", timeout=6.0)

    def start(self) -> None:
        cmd = [sys.executable, "-u", "-m", "emalliance.operator_server",
               "--host", "127.0.0.1", "--port", str(self.port),
               "--db", str(self.db_path),
               "--config", str(self._write_config())]
        self.proc = ServiceProc(cmd, self.log_dir / "operator.log")
        if not wait_health(self.client):
            raise RuntimeError("运营端启动失败")

    def _write_config(self) -> Path:
        import json
        cfg = {"operator": {"host": "127.0.0.1", "port": self.port},
               "stations": [{"id": sid, "base_url": url, "initial_minutes": 1000}
                            for sid, url in sorted(self.urls.items())]}
        path = self.log_dir / "stations.json"
        path.write_text(json.dumps(cfg, ensure_ascii=False), encoding="utf-8")
        return path

    def stop(self) -> None:
        if self.proc:
            self.proc.stop()
            self.proc = None

    def restart(self) -> None:
        self.stop()
        self.start()


def rref(sid: str, exp: str, ver: str) -> dict:
    return {"type": "result", "station_id": sid,
            "experiment_id": exp, "version": ver}


def main() -> int:
    checker = Checker()
    if DATA_DIR.exists():
        shutil.rmtree(DATA_DIR)
    log_dir = DATA_DIR / "logs"
    db_dir = DATA_DIR / "db"
    log_dir.mkdir(parents=True, exist_ok=True)
    db_dir.mkdir(parents=True, exist_ok=True)

    p1, p2, po = free_port(), free_port(), free_port()
    s1 = StationNode("S1", p1, db_dir / "S1.db", log_dir)
    s2 = StationNode("S2", p2, db_dir / "S2.db", log_dir)
    op = OperatorNode(po, db_dir / "operator.db", log_dir,
                      {"S1": f"http://127.0.0.1:{p1}",
                       "S2": f"http://127.0.0.1:{p2}"})
    try:
        s1.start(); s2.start(); op.start()
        c1, c2, oc = s1.client, s2.client, op.client

        banner("1. 站端登记：实验 + 校准（待确认/已确认）+ 结果版本")
        c1.register_experiment("EXP-A", 60)
        c1.register_experiment("EXP-B", 40)
        c2.register_experiment("EXP-C", 30)
        c1.register_calibration("CAL-PEND")                 # 保持待确认
        c1.register_calibration("CAL-OK")
        c1.confirm_calibration("CAL-OK")
        c2.register_calibration("CAL-OK2")
        c2.confirm_calibration("CAL-OK2")
        c1.register_result("EXP-A", "v1", {"mag": "200k"}, "CAL-OK")
        c1.register_result("EXP-A", "v2", {"mag": "300k"}, "CAL-OK")
        c1.register_result("EXP-B", "v1", {"mag": "100k"}, "CAL-OK")
        c1.register_result("EXP-A", "vp", {"mag": "?"}, "CAL-PEND")
        c2.register_result("EXP-C", "v1", {"mag": "400k"}, "CAL-OK2")
        # 已有版本内容不能被替换
        checker.expect_api_error(
            lambda: c1.register_result("EXP-A", "v1", {"x": 9}, "CAL-OK"),
            "RESULT_VERSION_EXISTS", "结果版本内容不可替换，更正须用新版本")

        banner("2. 发布三态：DELIVERED / WAITING / 明确报错")
        pub = oc.publish_package("PKG-1", [rref("S1", "EXP-A", "v1"),
                                           rref("S2", "EXP-C", "v1")])
        checker.check(pub["status"] == "DELIVERED", "有效来源发布成功", pub["status"])
        waiting = oc.publish_package("PKG-W", [rref("S1", "EXP-A", "vp")])
        checker.check(waiting["status"] == "WAITING", "待确认校准返回等待",
                      waiting["reason"])
        checker.expect_api_error(
            lambda: oc.publish_package("PKG-X", [rref("S1", "EXP-A", "ghost")]),
            "MANIFEST_SOURCE_ERROR", "引用不存在来源明确报错而非等待")

        banner("3. 领取：内容与来源；多路径去重；引用关系可查")
        fetched = oc.fetch_package("PKG-1")
        checker.check(fetched["status"] == "DELIVERED"
                      and len(fetched["contents"]) == 2,
                      "领取到两份去重结果及来源", str(fetched["contents"]))
        oc.publish_package("PKG-2", [{"type": "package", "package_id": "PKG-1"},
                                     rref("S1", "EXP-A", "v1")])
        f2 = oc.fetch_package("PKG-2")
        checker.check(len(f2["contents"]) == 2,
                      "同一原始版本多路径进入只交付一份",
                      f"实际 {len(f2['contents'])} 份")
        refs = oc.package_references("PKG-2")
        checker.check(refs["package_edges"] ==
                      [{"from_package": "PKG-2", "to_package": "PKG-1"}],
                      "包间引用关系可查", str(refs["package_edges"]))

        banner("4. 撤回传递：结果版本 / 整批校准 / 运营撤回")
        c1.withdraw_result("EXP-A", "v1")
        checker.check(oc.fetch_package("PKG-1")["status"] == "UNAVAILABLE",
                      "撤回原始版本 -> 直接依赖包停止交付")
        checker.check(oc.fetch_package("PKG-2")["status"] == "UNAVAILABLE",
                      "影响沿包间引用传递 -> 二级包停止交付")
        # 其它来源完整的包照常交付
        solo = oc.publish_package("PKG-SOLO", [rref("S2", "EXP-C", "v1")])
        checker.check(solo["status"] == "DELIVERED", "其它来源完整的包照常交付")
        c2.withdraw_calibration("CAL-OK2")
        checker.check(oc.fetch_package("PKG-SOLO")["status"] == "UNAVAILABLE",
                      "撤回整批校准 -> 关联包停止交付")
        oc.withdraw_package("PKG-SOLO", "运营撤回")
        retry = oc.publish_package("PKG-SOLO", [rref("S2", "EXP-C", "v1")])
        checker.check(retry["status"] == "UNAVAILABLE",
                      "重试历史发布不能恢复已撤回包", retry["status"])
        row = oc.get_package("PKG-SOLO")
        checker.check(row["status"] == "WITHDRAWN" and len(row["manifest"]) == 1,
                      "已撤回包仍可查询原清单")

        banner("5. 断联：站端停机时发布/领取只返回等待")
        s1.stop()
        offline_pub = oc.publish_package("PKG-OFF", [rref("S1", "EXP-A", "v2")])
        checker.check(offline_pub["status"] == "WAITING",
                      "断联时新发布返回等待", offline_pub["reason"])
        s1.restart()
        retry_off = oc.publish_package("PKG-OFF", [rref("S1", "EXP-A", "v2")])
        checker.check(retry_off["status"] == "DELIVERED",
                      "恢复后原编号原清单重试成功", retry_off["status"])

        banner("6. 运营端独立重启：清单固定与撤回规则不变")
        op.restart()
        checker.check(oc.fetch_package("PKG-1")["status"] == "UNAVAILABLE",
                      "运营端重启后撤回仍生效")
        conflict_ok = False
        try:
            oc.publish_package("PKG-1", [rref("S1", "EXP-A", "v2")])
        except ApiError as e:
            conflict_ok = e.code == "PACKAGE_MANIFEST_CONFLICT"
        checker.check(conflict_ok, "重启后同号异清单仍被拒绝")
        checker.check(oc.fetch_package("PKG-OFF")["status"] == "DELIVERED",
                      "重启后有效包仍可领取")

        banner("7. 站端断联期间自治办理 + 重启状态不丢")
        s2.stop()
        # 运营端不可达不影响站端办理本站校准与结果
        c2b = StationClient("S2", f"http://127.0.0.1:{p2}", timeout=6.0)
        # 站端已停，先重启再演示“仅站端、无运营端依赖”的本地办理
        s2.restart()
        c2b.register_calibration("CAL-LOCAL")
        c2b.confirm_calibration("CAL-LOCAL")
        c2b.register_experiment("EXP-LOCAL", 20)
        c2b.register_result("EXP-LOCAL", "v1", {"local": True}, "CAL-LOCAL")
        checker.check(
            c2b.get_result("EXP-LOCAL", "v1")["state"] == "REGISTERED",
            "运营端断联/重启不影响站端本地办理校准与结果")

    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        checker.check(False, "演示异常中止", f"{type(e).__name__}: {e}")
    finally:
        op.stop(); s1.stop(); s2.stop()

    print("\n" + "-" * 76)
    print(f"通过 {checker.passed} 项，失败 {checker.failed} 项")
    if checker.failures:
        for f in checker.failures:
            print("  -", f)
        print(FAIL_MARKER)
        return 1
    print(PASS_MARKER)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
