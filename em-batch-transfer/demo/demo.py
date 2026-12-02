#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""联批调拨端到端可复跑演示。

演示内容（全部为真实独立进程 + 真实 HTTP + 各自独立 SQLite）：
  1. 三站隔离：独立 PID、独立数据库文件；S3 停机期间 S2 仍可登记实验；
  2. 实验登记：成功 / 同号同内容重试不重复 / 同号改内容拒绝 / 分钟不足拒绝；
  3. 联批轧差：T-001 两行链式调拨，S2 净差为 0 不动账，S1 净转出 100、S3 净转入 100；
  4. 响应丢失：S1 的 commit 业务已落库但响应被故障注入丢弃，运营员记 unknown，
     直接查站端可见承诺已成立；同原单号再推进幂等收敛；
  5. 双端重启：T-001 获准后目标 S3 离线、运营员重启；恢复后凭原单号续办至 COMPLETED；
     获准后撤销被拒（不可逆）；
  6. 撤销补偿：T-002 两个净转出站 S2/S3，S3 离线时受理撤销，S2 立即收回、
     本站其余可用分钟照常登记（被冻结额度不可用）；S3 重启后 release 落栅栏，
     晚到 commit 被拒，整单 CANCELED，任何转入都未增加；
  7. 明确不足额：T-003 中 S1 无法承诺 5000，整单 REJECTED，S2 已承诺的 100 自动收回；
  8. 终态核对：逐站打印账上分钟与三单结局，与预期公式逐项比对。

用法：
  python3 demo/demo.py                # 自动选空闲端口，数据写入 data/demo（每次重建）
  python3 demo/demo.py --fixed        # 使用 config/stations.json 的固定端口 8101-8103/8200
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import traceback
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from emalliance.client import ApiError, OperatorClient, StationClient, TransportError  # noqa: E402

PASS_MARKER = "DEMO_RESULT=PASS"
FAIL_MARKER = "DEMO_RESULT=FAIL"


# ---------------- 输出与断言收集 ----------------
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
            self.check(e.code == code, name, f"期望错误码 {code}，实际 {e.status}/{e.code}: {e.message}")
        except TransportError as e:
            self.check(False, name, f"期望业务拒绝 {code}，却得到链路不确定错误：{e}")
        except Exception as e:  # noqa: BLE001
            self.check(False, name, f"意外异常 {type(e).__name__}: {e}")
        else:
            self.check(False, name, f"应当抛出 ApiError({code}) 但调用成功")


def banner(title: str) -> None:
    print("\n" + "=" * 78)
    print(f"  {title}")
    print("=" * 78)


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


def wait_port_closed(port: int, timeout: float = 8.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        s = socket.socket()
        s.settimeout(0.2)
        try:
            s.connect(("127.0.0.1", port))
            s.close()
            time.sleep(0.1)
        except OSError:
            return
    time.sleep(0.3)


# ---------------- 进程管理 ----------------
class ServiceProc:
    def __init__(self, name: str, cmd: List[str], log_path: Path):
        self.name = name
        self.log_path = log_path
        log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_f = open(log_path, "wb")
        env = dict(os.environ)
        env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        env["PYTHONIOENCODING"] = "utf-8"
        self.proc = subprocess.Popen(
            cmd, cwd=str(ROOT), stdout=self._log_f, stderr=subprocess.STDOUT, env=env)

    @property
    def pid(self) -> int:
        return self.proc.pid

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        try:
            self._log_f.close()
        except OSError:
            pass

    def alive(self) -> bool:
        return self.proc.poll() is None


class StationNode:
    def __init__(self, sid: str, initial: int, port: int, db_path: Path, log_dir: Path):
        self.sid = sid
        self.initial = initial
        self.port = port
        self.db_path = db_path
        self.log_dir = log_dir
        self.proc: Optional[ServiceProc] = None
        self.client = StationClient(sid, f"http://127.0.0.1:{port}", timeout=6.0)

    def start(self) -> None:
        cmd = [sys.executable, "-u", "-m", "emalliance.station_server",
               "--station-id", self.sid, "--host", "127.0.0.1",
               "--port", str(self.port), "--db", str(self.db_path),
               "--initial-minutes", str(self.initial)]
        self.proc = ServiceProc(f"station-{self.sid}", cmd, self.log_dir / f"station_{self.sid}.log")
        if not wait_health(self.client):
            raise RuntimeError(f"站 {self.sid} 启动失败，见 {self.log_dir / f'station_{self.sid}.log'}")

    def stop(self) -> None:
        if self.proc:
            self.proc.stop()
            self.proc = None
            wait_port_closed(self.port)

    def restart(self) -> None:
        self.stop()
        self.start()


class OperatorNode:
    def __init__(self, port: int, db_path: Path, config_path: Path, log_dir: Path):
        self.port = port
        self.db_path = db_path
        self.config_path = config_path
        self.log_dir = log_dir
        self.proc: Optional[ServiceProc] = None
        self.client = OperatorClient(f"http://127.0.0.1:{port}", timeout=6.0)

    def start(self) -> None:
        cmd = [sys.executable, "-u", "-m", "emalliance.operator_server",
               "--config", str(self.config_path), "--host", "127.0.0.1",
               "--port", str(self.port), "--db", str(self.db_path), "--timeout", "6"]
        self.proc = ServiceProc("operator", cmd, self.log_dir / "operator.log")
        if not wait_health(self.client):
            raise RuntimeError(f"运营员启动失败，见 {self.log_dir / 'operator.log'}")

    def stop(self) -> None:
        if self.proc:
            self.proc.stop()
            self.proc = None
            wait_port_closed(self.port)

    def restart(self) -> None:
        self.stop()
        self.start()


def print_accounts(stations: Dict[str, StationNode], title: str) -> None:
    print(f"\n  --- {title} ---")
    print(f"  {'站点':<4}{'可用':>8}{'已登记':>8}{'已冻结承诺':>12}{'已转出':>8}{'已转入':>8}")
    for sid in sorted(stations):
        a = stations[sid].client.account()
        print(f"  {sid:<4}{a['available_minutes']:>8}{a['registered_minutes']:>8}"
              f"{a['committed_minutes']:>12}{a['transferred_out_minutes']:>8}"
              f"{a['posted_in_minutes']:>8}")


def order_brief(snap: Dict[str, Any]) -> str:
    parts = [f"{s['station_id']}:{s['direction']}{s['amount']}"
             f"/c={s['commit_status']},r={s['release_status']},"
             f"s={s['settle_status']},p={s['post_status']}"
             for s in snap["stations"]]
    return f"order={snap['order_id']} status={snap['status']} | " + " ; ".join(parts)


# ---------------- 主演示 ----------------
def run_demo(fixed: bool) -> int:
    root_cfg = json.loads((ROOT / "config" / "stations.json").read_text(encoding="utf-8"))
    meta = {st["id"]: st for st in root_cfg["stations"]}

    # 两种模式各自使用独立、每次重建的目录，保证预期账目确定、可反复复跑：
    # 默认 ephemeral 自动选端口；--fixed 使用配置中的规范端口但库仍在独立目录。
    data_dir = ROOT / "data" / ("demo-fixed" if fixed else "demo")
    shutil.rmtree(data_dir, ignore_errors=True)
    (data_dir / "db").mkdir(parents=True, exist_ok=True)
    log_dir = data_dir / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)

    chk = Checker()
    stations: Dict[str, StationNode] = {}
    operator: Optional[OperatorNode] = None
    started: List[Any] = []

    try:
        # ---------- 启动拓扑 ----------
        banner("0. 启动三站 + 运营员（真实进程 / 独立数据库 / 实质隔离）")
        if fixed:
            cfg_path = ROOT / "config" / "stations.json"
            op_port = int(root_cfg["operator"].get("port", 8200))
            for st in root_cfg["stations"]:
                port = int(st["base_url"].rsplit(":", 1)[1])
                db = data_dir / "db" / f"{st['id']}.db"
                node = StationNode(st["id"], int(st["initial_minutes"]), port, db, log_dir)
                stations[st["id"]] = node
                started.append(node)
            op_db = data_dir / "db" / "operator.db"
        else:
            runtime_cfg = {"operator": {"host": "127.0.0.1", "port": 0}, "stations": []}
            for st in root_cfg["stations"]:
                port = free_port()
                db = data_dir / "db" / f"{st['id']}.db"
                node = StationNode(st["id"], int(st["initial_minutes"]), port, db, log_dir)
                stations[st["id"]] = node
                started.append(node)
                runtime_cfg["stations"].append({
                    "id": st["id"], "name": st["name"],
                    "base_url": f"http://127.0.0.1:{port}",
                    "initial_minutes": int(st["initial_minutes"]),
                    "db": str(db)})
            cfg_path = data_dir / "runtime-stations.json"
            cfg_path.write_text(json.dumps(runtime_cfg, ensure_ascii=False, indent=2),
                                encoding="utf-8")
            op_port = free_port()
            op_db = data_dir / "db" / "operator.db"

        for node in stations.values():
            node.start()
            print(f"  站 {node.sid} 已启动 pid={node.proc.pid} port={node.port} "
                  f"db={node.db_path.name}")

        operator = OperatorNode(op_port, op_db, cfg_path, log_dir)
        operator.start()
        started.append(operator)
        print(f"  运营员已启动 pid={operator.proc.pid} port={op_port} db={op_db.name}")

        # 隔离证据：不同 PID、不同数据库文件
        pids = [n.proc.pid for n in stations.values()] + [operator.proc.pid]
        db_files = [n.db_path.resolve() for n in stations.values()] + [operator.db_path.resolve()]
        chk.check(len(set(pids)) == 4, "四个服务进程 PID 互不相同", f"pids={pids}")
        chk.check(len(set(db_files)) == 4 and all(p.exists() for p in db_files),
                  "四个服务各自拥有独立 SQLite 文件", f"dbs={[p.name for p in db_files]}")

        op = operator.client

        # ---------- 1. 实验登记与幂等 ----------
        banner("1. 本站实验登记：成功 / 同号重试幂等 / 改内容拒绝 / 不足拒绝")
        r = stations["S1"].client.register_experiment("EXP-001", 60)
        chk.check(r["available_minutes"] == 940 and r["registered_minutes"] == 60
                  and not r["duplicate"], "S1 登记 EXP-001=60 成功：可用 1000->940，已登记 60",
                  json.dumps(r, ensure_ascii=False))
        r2 = stations["S1"].client.register_experiment("EXP-001", 60)
        chk.check(r2["duplicate"] and r2["available_minutes"] == 940
                  and r2["registered_minutes"] == 60, "同编号同内容重试不重复产生效果")
        chk.expect_api_error(
            lambda: stations["S1"].client.register_experiment("EXP-001", 70),
            "EXPERIMENT_ID_CONFLICT", "同编号改内容(60->70)被拒绝")
        chk.expect_api_error(
            lambda: stations["S2"].client.register_experiment("EXP-002", 99999),
            "INSUFFICIENT_MINUTES", "S2 登记 99999 分钟超过可用 500 被拒绝")
        r = stations["S2"].client.register_experiment("EXP-003", 50)
        chk.check(r["available_minutes"] == 450 and r["registered_minutes"] == 50,
                  "S2 登记 EXP-003=50 成功：可用 500->450")

        # ---------- 2. T-001 链式轧差 + 响应丢失 ----------
        banner("2. 调拨 T-2026-001：S1->S2 100、S2->S3 100（轧差 S1=-100 / S2=0 / S3=+100）")
        rows1 = [{"from": "S1", "to": "S2", "minutes": 100},
                 {"from": "S2", "to": "S3", "minutes": 100}]
        st_code, created = op.create_order("T-2026-001", rows1)
        chk.check(st_code == 201 and created["status"] == "CREATED", "运营员受理 T-2026-001")
        _, retry = op.create_order("T-2026-001", rows1)
        chk.check(retry.get("duplicate") is True, "同单号同内容建单重试幂等返回原单")
        chk.expect_api_error(
            lambda: op.create_order("T-2026-001",
                                    [{"from": "S1", "to": "S2", "minutes": 101},
                                     {"from": "S2", "to": "S3", "minutes": 100}]),
            "ORDER_ID_CONTENT_CONFLICT", "同单号改内容建单被拒绝")

        # 给 S1 的 commit 注入“执行后丢响应”
        stations["S1"].client.fault_control(drop_next=1, match="commit")
        snap = op.advance_order("T-2026-001")
        print("  首次推进（S1 commit 响应丢失）：", order_brief(snap))
        chk.check(snap["status"] == "COMMITTING", "首次推进后整单停在 COMMITTING（未误判拒绝）")
        s1row = next(s for s in snap["stations"] if s["station_id"] == "S1")
        chk.check(s1row["commit_status"] == "unknown", "运营员将丢失响应的 S1 记为 unknown（不确定）")
        a1 = stations["S1"].client.account()
        chk.check(a1["available_minutes"] == 840 and a1["committed_minutes"] == 100,
                  "响应丢失但站端承诺已生效：S1 可用 840、已冻结 100（效果不丢）",
                  json.dumps(a1, ensure_ascii=False))

        # ---------- 3. T-001：目标 S3 离线 + 运营员重启 ----------
        banner("3. T-2026-001 获准兑现：S3 离线、运营员重启，恢复后凭原单号办结")
        stations["S3"].stop()
        print("  >> S3 站进程已停止（模拟链路中断/站点停机）")

        snap = op.advance_order("T-2026-001")  # 第二次：commit 幂等重试 -> 获准 -> settle -> S3 入账失败
        print("  第二次推进：", order_brief(snap))
        chk.check(snap["status"] == "APPROVED",
                  "S1 同号重试承诺成功，全部净转出齐备 -> 整单获准（不可逆点落库）")
        s3row = next(s for s in snap["stations"] if s["station_id"] == "S3")
        chk.check(s3row["post_status"] == "pending", "已获准但 S3 离线：S3 入账保持 pending，可区分待入账站")
        a1 = stations["S1"].client.account()
        chk.check(a1["committed_minutes"] == 0 and a1["transferred_out_minutes"] == 100
                  and a1["available_minutes"] == 840,
                  "S1 源端结算完成：冻结转正式转出 100，可用仍为 840")

        # 运营员重启（同一订单库）
        operator.restart()
        op = operator.client
        got = op.get_order("T-2026-001")
        chk.check(got["status"] == "APPROVED"
                  and next(s for s in got["stations"] if s["station_id"] == "S3")["post_status"] == "pending",
                  "运营员重启后订单与每站阶段持久化，仍显示 S3 待入账")
        snap = op.advance_order("T-2026-001")  # S3 仍离线：继续安全重试
        chk.check(snap["status"] == "APPROVED"
                  and next(s for s in snap["stations"] if s["station_id"] == "S3")["post_status"] == "pending",
                  "S3 仍离线时继续推进不产生错误结论")

        stations["S3"].restart()
        print("  >> S3 站以同一数据库重启完成")
        chk.check(stations["S3"].client.account()["available_minutes"] == 300,
                  "S3 重启后台账未受影响：入账前可用仍为初始 300")
        snap = op.advance_order("T-2026-001")
        print("  恢复后推进：", order_brief(snap))
        chk.check(snap["status"] == "COMPLETED", "通信恢复后凭原单号继续：T-2026-001 办结")
        a3 = stations["S3"].client.account()
        chk.check(a3["available_minutes"] == 400 and a3["posted_in_minutes"] == 100,
                  "S3 净转入 100 入账：可用 300->400（仅入账一次）")
        # 再推进 + 撤销均不可改变
        op.advance_order("T-2026-001")
        chk.expect_api_error(lambda: op.cancel_order("T-2026-001"),
                             "ORDER_APPROVED_IRREVERSIBLE", "已办结/已获准整单撤销被拒（不可逆）")

        print_accounts(stations, "T-2026-001 办结后各站账")

        # ---------- 4. T-002 撤销 + 离线净转出站补偿 ----------
        banner("4. 调拨 T-2026-002 撤销：S2->S1 80、S3->S1 40（S2=-80 / S3=-40 / S1=+120）")
        rows2 = [{"from": "S2", "to": "S1", "minutes": 80},
                 {"from": "S3", "to": "S1", "minutes": 40}]
        op.create_order("T-2026-002", rows2)

        stations["S3"].stop()
        print("  >> S3 再次停止（本次是净转出站，承诺可能未到达）")
        snap = op.advance_order("T-2026-002")
        print("  承诺阶段推进：", order_brief(snap))
        chk.check(snap["status"] == "COMMITTING", "T-002 停在 COMMITTING（S3 断联=不确定而非拒绝）")
        by2 = {s["station_id"]: s for s in snap["stations"]}
        chk.check(by2["S2"]["commit_status"] == "committed" and by2["S3"]["commit_status"] == "unknown",
                  "S2 已承诺 80；S3 链路不确定记 unknown")
        a2 = stations["S2"].client.account()
        chk.check(a2["available_minutes"] == 370 and a2["committed_minutes"] == 80,
                  "S2 承诺冻结 80：可用 450->370")

        # 承诺未决期间，本站其他可用分钟照常办理
        e4 = stations["S2"].client.register_experiment("EXP-004", 300)
        chk.check(e4["available_minutes"] == 70 and e4["registered_minutes"] == 350,
                  "S2 用剩余可用 370 登记 EXP-004=300 成功（其他可用分钟照常）")
        chk.expect_api_error(
            lambda: stations["S2"].client.register_experiment("EXP-LOCKED", 80),
            "INSUFFICIENT_MINUTES", "被冻结的 80 不能用于本站实验（仅剩 70 可用，报不足）")

        cancel = op.cancel_order("T-2026-002")
        print("  撤销受理：", order_brief(cancel))
        chk.check(cancel["status"] == "CANCELING", "运营员受理撤销，整单进入 CANCELING")
        by2 = {s["station_id"]: s for s in cancel["stations"]}
        chk.check(by2["S2"]["release_status"] == "released"
                  and by2["S3"]["release_status"] == "pending",
                  "S2 承诺立即收回；S3 离线收回挂起 pending（恢复后续做）")
        a2 = stations["S2"].client.account()
        chk.check(a2["available_minutes"] == 150 and a2["committed_minutes"] == 0
                  and a2["registered_minutes"] == 350,
                  "S2 收回 80：可用 70->150，已登记 350 不可撤销")
        chk.check(stations["S1"].client.account()["available_minutes"] == 840,
                  "撤销单任何转入都未增加：S1 仍为 T-001 后的 840（未 +120）")

        stations["S3"].restart()
        print("  >> S3 恢复（同一数据库）")
        snap = op.advance_order("T-2026-002")
        print("  恢复后补偿推进：", order_brief(snap))
        chk.check(snap["status"] == "CANCELED", "S3 恢复后收回完成，T-2026-002 -> CANCELED")
        by2 = {s["station_id"]: s for s in snap["stations"]}
        chk.check(by2["S3"]["release_status"] == "released", "S3 收回状态 released（无承诺时落栅栏）")
        chk.check(stations["S3"].client.account()["available_minutes"] == 400
                  and stations["S3"].client.account()["committed_minutes"] == 0,
                  "S3 账保持 T-001 后的 400，承诺从未占用")
        chk.check(op.cancel_order("T-2026-002")["status"] == "CANCELED", "撤销同号重试幂等返回 CANCELED")

        # 晚到消息守卫：S3 迟到的 commit 不得颠倒撤销
        chk.expect_api_error(lambda: stations["S3"].client.commit("T-2026-002", 40),
                             "COMMITMENT_RELEASED", "晚到的 S3 commit 被 released 栅栏拒绝，结果不颠倒")
        chk.check(stations["S3"].client.account()["available_minutes"] == 400,
                  "晚到 commit 后 S3 分钟仍为 400")

        print_accounts(stations, "T-2026-002 撤销完成后各站账")

        # ---------- 5. T-003 明确不足 -> 整单拒发 + 补偿 ----------
        banner("5. 调拨 T-2026-003：S2->S3 100、S1->S3 5000（S1 明确无法足额承诺）")
        rows3 = [{"from": "S2", "to": "S3", "minutes": 100},
                 {"from": "S1", "to": "S3", "minutes": 5000}]
        op.create_order("T-2026-003", rows3)
        snap = op.advance_order("T-2026-003")
        print("  推进结果：", order_brief(snap))
        chk.check(snap["status"] == "REJECTED", "任一净转出站明确不足额 -> 整单 REJECTED 不得发放")
        by3 = {s["station_id"]: s for s in snap["stations"]}
        chk.check(by3["S1"]["commit_status"] == "failed", "S1 标记为明确 failed（非 unknown）")
        chk.check(by3["S2"]["commit_status"] == "committed"
                  and by3["S2"]["release_status"] == "released",
                  "S2 先承诺的 100 已自动收回（已承诺额度可收回）")
        chk.check(stations["S2"].client.account()["available_minutes"] == 150
                  and stations["S2"].client.account()["committed_minutes"] == 0,
                  "S2 账恢复为 150（EXP-003/EXP-004 已用 350）")
        chk.check(stations["S1"].client.account()["available_minutes"] == 840,
                  "S1 仍为 840（5000 承诺被拒，无占用）")
        chk.check(stations["S3"].client.account()["available_minutes"] == 400,
                  "S3 无任何转入（400 不变）")

        # 同号重试建单仍幂等
        _, dup3 = op.create_order("T-2026-003", rows3)
        chk.check(dup3.get("duplicate") is True and dup3["status"] == "REJECTED",
                  "T-2026-003 同号同内容重试返回原拒发单，不重新办理")

        # ---------- 6. 全局结局核对 ----------
        banner("6. 最终核对：各站分钟与全部调拨结局")
        expected = {
            "S1": {"available": 840, "registered": 60, "committed": 0,
                   "transferred_out": 100, "posted_in": 0},
            "S2": {"available": 150, "registered": 350, "committed": 0,
                   "transferred_out": 0, "posted_in": 0},
            "S3": {"available": 400, "registered": 0, "committed": 0,
                   "transferred_out": 0, "posted_in": 100},
        }
        all_ok = True
        for sid, exp in expected.items():
            a = stations[sid].client.account()
            got = {"available": a["available_minutes"], "registered": a["registered_minutes"],
                   "committed": a["committed_minutes"],
                   "transferred_out": a["transferred_out_minutes"],
                   "posted_in": a["posted_in_minutes"]}
            ok = got == exp
            all_ok &= ok
            chk.check(ok, f"{sid} 台账与预期一致", f"expected={exp} got={got}")
            # 账本恒等式：available + committed + registered + transferred_out == initial + posted_in
            lhs = a["available_minutes"] + a["committed_minutes"] + a["registered_minutes"] \
                + a["transferred_out_minutes"]
            rhs = meta[sid]["initial_minutes"] + a["posted_in_minutes"]
            chk.check(lhs == rhs, f"{sid} 账本恒等式成立 {lhs} == {rhs}")

        orders = {o["order_id"]: o for o in op.list_orders()["orders"]}
        chk.check(orders["T-2026-001"]["status"] == "COMPLETED", "T-2026-001 = COMPLETED（S3 已入账后办结）")
        chk.check(orders["T-2026-002"]["status"] == "CANCELED", "T-2026-002 = CANCELED（承诺全部收回）")
        chk.check(orders["T-2026-003"]["status"] == "REJECTED", "T-2026-003 = REJECTED（不足额整单拒发并补偿）")

        print("\n  订单结局一览：")
        for oid in ("T-2026-001", "T-2026-002", "T-2026-003"):
            o = op.get_order(oid)
            print(f"    {order_brief(o)}")

        print_accounts(stations, "最终各站账（运营查询口径）")
        print(f"\n  日志目录：{log_dir}")
        print(f"  数据库目录：{data_dir / 'db'}")

        banner(f"演示断言汇总：通过 {chk.passed} 项，失败 {chk.failed} 项")
        if chk.failed:
            print(FAIL_MARKER)
            for f in chk.failures:
                print(f"    - {f}")
            return 1
        print(PASS_MARKER)
        return 0

    except Exception:
        traceback.print_exc()
        print(f"\n{FAIL_MARKER}（演示脚本发生未预期异常，日志见 {log_dir}）")
        return 1
    finally:
        for node in reversed(started):
            try:
                node.stop()
            except Exception:  # noqa: BLE001
                pass


def main(argv: Optional[List[str]] = None) -> int:
    p = argparse.ArgumentParser(description="电镜机时联批调拨可复跑演示")
    p.add_argument("--fixed", action="store_true",
                   help="使用 config/stations.json 固定端口（默认自动选空闲端口）")
    p.add_argument("--ephemeral", action="store_true",
                   help="自动选择空闲端口并重建 data/demo（默认行为，供测试调用）")
    args = p.parse_args(argv)
    return run_demo(fixed=args.fixed)


if __name__ == "__main__":
    raise SystemExit(main())
