"""站端台账：每个实验站一个独立 SQLite 文件，独立进程即可停机重启。

账本口径（account 表）：
- initial_minutes      演示配置给出的初始可用分钟（仅建库时写入）
- available            当前可用于实验登记 / 新调拨承诺的免费分钟
- committed            未完成调拨中已被承诺冻结、尚不能动用的净转出分钟
- registered           已登记实验累计使用分钟（成功登记不可撤销）
- transferred_out      已获准整单正式转出的分钟（settle 后累计）
- posted_in            已获准整单实际入账的净转入分钟

不变量：available + committed + registered + transferred_out == initial + posted_in
（每次变动都在同一事务内更新 account 与 ledger，可据此核对。）

调拨在站端按 (order_id, station_id) 维护一个状态行，操作幂等且带顺序守卫：
commit(committed) --release--> released（撤销/拒发收回）
commit(committed) --settle---> settled（获准后正式转出，不可逆）
release 先于 commit 到达时落 released 墓碑，迟到 commit 不得复活承诺；
settle 之后任何 release 都被拒绝（整单已获准，不能退还转出站）。
"""
from __future__ import annotations

import sqlite3
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional

from .common import ApiError, utc_now_iso

SCHEMA = """
CREATE TABLE IF NOT EXISTS account (
    station_id         TEXT PRIMARY KEY,
    initial_minutes    INTEGER NOT NULL,
    available          INTEGER NOT NULL,
    committed          INTEGER NOT NULL DEFAULT 0,
    registered         INTEGER NOT NULL DEFAULT 0,
    transferred_out    INTEGER NOT NULL DEFAULT 0,
    posted_in          INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS experiments (
    experiment_id TEXT PRIMARY KEY,
    minutes       INTEGER NOT NULL,
    created_at    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ledger (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    ts                 TEXT NOT NULL,
    kind               TEXT NOT NULL,
    ref                TEXT NOT NULL,
    delta_available    INTEGER NOT NULL DEFAULT 0,
    delta_committed    INTEGER NOT NULL DEFAULT 0,
    delta_registered   INTEGER NOT NULL DEFAULT 0,
    note               TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS station_orders (
    order_id    TEXT NOT NULL,
    station_id  TEXT NOT NULL,
    direction   TEXT NOT NULL CHECK (direction IN ('out','in')),
    amount      INTEGER NOT NULL CHECK (amount > 0),
    out_state   TEXT,
    in_state    TEXT,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (order_id, station_id)
);
"""


class StationStore:
    def __init__(self, db_path: str, station_id: str, initial_minutes: int):
        self.db_path = str(db_path)
        self.station_id = station_id
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.executescript(SCHEMA)
        self._seed_account(initial_minutes)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    # ---------- 基础 ----------
    def _seed_account(self, initial_minutes: int) -> None:
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                row = self._conn.execute(
                    "SELECT station_id FROM account WHERE station_id=?", (self.station_id,)
                ).fetchone()
                if row is None:
                    self._conn.execute(
                        "INSERT INTO account(station_id, initial_minutes, available) VALUES (?,?,?)",
                        (self.station_id, initial_minutes, initial_minutes),
                    )
                self._conn.execute("COMMIT")
            except BaseException:
                self._safe_rollback()
                raise

    def _safe_rollback(self) -> None:
        try:
            self._conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass

    def _account_dict_locked(self) -> Dict[str, int]:
        row = self._conn.execute(
            "SELECT * FROM account WHERE station_id=?", (self.station_id,)
        ).fetchone()
        return dict(row)

    def account(self) -> Dict[str, Any]:
        with self._lock:
            a = self._account_dict_locked()
        return {
            "station_id": a["station_id"],
            "initial_minutes": a["initial_minutes"],
            "available_minutes": a["available"],
            "committed_minutes": a["committed"],
            "registered_minutes": a["registered"],
            "transferred_out_minutes": a["transferred_out"],
            "posted_in_minutes": a["posted_in"],
        }

    def list_experiments(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT experiment_id, minutes, created_at FROM experiments"
                " ORDER BY rowid"
            ).fetchall()
        return [dict(r) for r in rows]

    def order_state(self, order_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM station_orders WHERE order_id=? AND station_id=?",
                (order_id, self.station_id),
            ).fetchone()
        return dict(row) if row else None

    def list_orders(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM station_orders WHERE station_id=? ORDER BY created_at",
                (self.station_id,),
            ).fetchall()
        return [dict(r) for r in rows]

    def _ledger(self, ts: str, kind: str, ref: str,
                d_avail: int = 0, d_commit: int = 0, d_reg: int = 0, note: str = "") -> None:
        self._conn.execute(
            "INSERT INTO ledger(ts, kind, ref, delta_available, delta_committed, delta_registered, note)"
            " VALUES (?,?,?,?,?,?,?)",
            (ts, kind, ref, d_avail, d_commit, d_reg, note),
        )

    def _account_view(self) -> Dict[str, Any]:
        a = self._account_dict_locked()
        return {
            "available_minutes": a["available"],
            "committed_minutes": a["committed"],
            "registered_minutes": a["registered"],
            "transferred_out_minutes": a["transferred_out"],
            "posted_in_minutes": a["posted_in"],
        }

    # ---------- 实验登记（幂等） ----------
    def register_experiment(self, experiment_id: str, minutes: int) -> Dict[str, Any]:
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                existing = self._conn.execute(
                    "SELECT minutes FROM experiments WHERE experiment_id=?", (experiment_id,)
                ).fetchone()
                if existing is not None:
                    if existing["minutes"] != minutes:
                        raise ApiError(
                            409, "EXPERIMENT_ID_CONFLICT",
                            f"实验编号 {experiment_id} 已按 {existing['minutes']} 分钟登记，"
                            f"同编号改报 {minutes} 分钟必须拒绝",
                            {"experiment_id": experiment_id,
                             "existing_minutes": existing["minutes"],
                             "submitted_minutes": minutes},
                        )
                    # 同编号同内容：幂等返回，不重复记账
                    view = self._account_view()
                    self._conn.execute("COMMIT")
                    return {"experiment_id": experiment_id, "minutes": minutes,
                            "duplicate": True, **view}

                acc = self._account_dict_locked()
                if acc["available"] < minutes:
                    raise ApiError(
                        409, "INSUFFICIENT_MINUTES",
                        f"本站可用机时不足：可用 {acc['available']} 分钟，实验 {experiment_id} 申请 {minutes} 分钟",
                        {"available_minutes": acc["available"], "required_minutes": minutes,
                         "experiment_id": experiment_id},
                    )
                ts = utc_now_iso()
                self._conn.execute(
                    "INSERT INTO experiments(experiment_id, minutes, created_at) VALUES (?,?,?)",
                    (experiment_id, minutes, ts),
                )
                self._conn.execute(
                    "UPDATE account SET available=available-?, registered=registered+? WHERE station_id=?",
                    (minutes, minutes, self.station_id),
                )
                self._ledger(ts, "experiment", experiment_id,
                             d_avail=-minutes, d_reg=minutes,
                             note="值班员登记已用机时（成功不可撤销）")
                view = self._account_view()
                self._conn.execute("COMMIT")
                return {"experiment_id": experiment_id, "minutes": minutes,
                        "duplicate": False, **view}
            except BaseException:
                self._safe_rollback()
                raise

    # ---------- 调拨：净转出承诺 ----------
    def commit_order(self, order_id: str, amount: int) -> Dict[str, Any]:
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                row = self._conn.execute(
                    "SELECT * FROM station_orders WHERE order_id=? AND station_id=?",
                    (order_id, self.station_id),
                ).fetchone()
                if row is not None:
                    if row["direction"] != "out" or row["amount"] != amount:
                        raise ApiError(
                            409, "ORDER_CONTENT_MISMATCH",
                            f"调拨单 {order_id} 在本站的承诺内容与首次不一致"
                            f"（已有 {row['amount']}，本次 {amount}），改内容必须拒绝",
                            {"order_id": order_id, "existing_amount": row["amount"],
                             "submitted_amount": amount},
                        )
                    state = row["out_state"]
                    if state == "committed":
                        self._conn.execute("COMMIT")
                        return {"order_id": order_id, "state": "committed", "duplicate": True,
                                **self._account_view()}
                    if state == "settled":
                        self._conn.execute("COMMIT")
                        return {"order_id": order_id, "state": "settled", "duplicate": True,
                                **self._account_view()}
                    if state == "released":
                        # 撤销/拒发已在本站生效：迟到的 commit 重试不得重新冻结
                        raise ApiError(
                            409, "COMMITMENT_RELEASED",
                            f"调拨单 {order_id} 在本站的承诺已收回，迟到的承诺请求不得重新占用额度",
                            {"order_id": order_id, "state": "released"},
                        )
                acc = self._account_dict_locked()
                if acc["available"] < amount:
                    raise ApiError(
                        409, "INSUFFICIENT_AVAILABLE",
                        f"本站无法为调拨单 {order_id} 足额承诺净转出 {amount} 分钟："
                        f"当前可用 {acc['available']} 分钟（已冻结 {acc['committed']}）",
                        {"order_id": order_id, "available_minutes": acc["available"],
                         "required_minutes": amount, "committed_minutes": acc["committed"]},
                    )
                ts = utc_now_iso()
                self._conn.execute(
                    "INSERT INTO station_orders(order_id, station_id, direction, amount,"
                    " out_state, in_state, created_at, updated_at)"
                    " VALUES (?,?,'out',?,'committed',NULL,?,?)",
                    (order_id, self.station_id, amount, ts, ts),
                )
                self._conn.execute(
                    "UPDATE account SET available=available-?, committed=committed+? WHERE station_id=?",
                    (amount, amount, self.station_id),
                )
                self._ledger(ts, "commit", order_id, d_avail=-amount, d_commit=amount,
                             note="净转出承诺冻结（未办结前不可用于实验或其他调拨）")
                self._conn.execute("COMMIT")
                return {"order_id": order_id, "state": "committed", "duplicate": False,
                        **self._account_view()}
            except BaseException:
                self._safe_rollback()
                raise

    # ---------- 调拨：收回承诺（撤销 / 拒发补偿） ----------
    def release_order(self, order_id: str, amount: int) -> Dict[str, Any]:
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                row = self._conn.execute(
                    "SELECT * FROM station_orders WHERE order_id=? AND station_id=?",
                    (order_id, self.station_id),
                ).fetchone()
                ts = utc_now_iso()
                if row is not None:
                    if row["direction"] != "out" or row["amount"] != amount:
                        raise ApiError(
                            409, "ORDER_CONTENT_MISMATCH",
                            f"调拨单 {order_id} 收回内容与承诺不一致"
                            f"（已有 {row['amount']}，本次 {amount}）",
                            {"order_id": order_id, "existing_amount": row["amount"],
                             "submitted_amount": amount},
                        )
                    if row["out_state"] == "released":
                        self._conn.execute("COMMIT")
                        return {"order_id": order_id, "state": "released", "duplicate": True,
                                "recovered_minutes": 0, **self._account_view()}
                    if row["out_state"] == "settled":
                        raise ApiError(
                            409, "ORDER_SETTLED_IRREVERSIBLE",
                            f"调拨单 {order_id} 已获准并正式转出，承诺不可再收回",
                            {"order_id": order_id, "state": "settled"},
                        )
                    # committed -> released：把冻结额度退回可用
                    self._conn.execute(
                        "UPDATE station_orders SET out_state='released', updated_at=? "
                        "WHERE order_id=? AND station_id=?",
                        (ts, order_id, self.station_id),
                    )
                    self._conn.execute(
                        "UPDATE account SET available=available+?, committed=committed-? "
                        "WHERE station_id=?",
                        (amount, amount, self.station_id),
                    )
                    self._ledger(ts, "release", order_id, d_avail=amount, d_commit=-amount,
                                 note="整单撤销/拒发，收回净转出承诺")
                    self._conn.execute("COMMIT")
                    return {"order_id": order_id, "state": "released", "duplicate": False,
                            "recovered_minutes": amount, **self._account_view()}

                # 承诺请求从未到达本站（链路中断时常见）：落 released 墓碑作为顺序栅栏，
                # 使任何迟到的 commit 重试都不能再为已撤销/拒发的单子冻结额度。
                self._conn.execute(
                    "INSERT INTO station_orders(order_id, station_id, direction, amount,"
                    " out_state, in_state, created_at, updated_at)"
                    " VALUES (?,?,'out',?,'released',NULL,?,?)",
                    (order_id, self.station_id, amount, ts, ts),
                )
                self._ledger(ts, "release_fence", order_id,
                             note="收回先于承诺到达：登记 released 栅栏，迟到承诺不得生效")
                self._conn.execute("COMMIT")
                return {"order_id": order_id, "state": "released", "duplicate": False,
                        "recovered_minutes": 0, "fence": True, **self._account_view()}
            except BaseException:
                self._safe_rollback()
                raise

    # ---------- 调拨：源端结算（获准后正式转出） ----------
    def settle_order(self, order_id: str, amount: int) -> Dict[str, Any]:
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                row = self._conn.execute(
                    "SELECT * FROM station_orders WHERE order_id=? AND station_id=?",
                    (order_id, self.station_id),
                ).fetchone()
                if row is None:
                    raise ApiError(409, "NO_COMMITMENT",
                                   f"调拨单 {order_id} 在本站没有承诺记录，无法结算")
                if row["direction"] != "out" or row["amount"] != amount:
                    raise ApiError(409, "ORDER_CONTENT_MISMATCH",
                                   f"调拨单 {order_id} 结算内容与承诺不一致")
                if row["out_state"] == "settled":
                    self._conn.execute("COMMIT")
                    return {"order_id": order_id, "state": "settled", "duplicate": True,
                            **self._account_view()}
                if row["out_state"] == "released":
                    raise ApiError(409, "RELEASED_CANNOT_SETTLE",
                                   f"调拨单 {order_id} 的承诺已收回，不能结算")
                ts = utc_now_iso()
                self._conn.execute(
                    "UPDATE station_orders SET out_state='settled', updated_at=? "
                    "WHERE order_id=? AND station_id=?",
                    (ts, order_id, self.station_id),
                )
                # commit 时 available 已扣、committed 已增；此处只把 committed 转为正式转出
                self._conn.execute(
                    "UPDATE account SET committed=committed-?, transferred_out=transferred_out+? "
                    "WHERE station_id=?",
                    (amount, amount, self.station_id),
                )
                self._ledger(ts, "settle", order_id, d_commit=-amount,
                             note="整单获准，净转出额度正式离站（不可逆）")
                self._conn.execute("COMMIT")
                return {"order_id": order_id, "state": "settled", "duplicate": False,
                        **self._account_view()}
            except BaseException:
                self._safe_rollback()
                raise

    # ---------- 调拨：净转入入账（仅获准后） ----------
    def post_incoming(self, order_id: str, amount: int) -> Dict[str, Any]:
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                row = self._conn.execute(
                    "SELECT * FROM station_orders WHERE order_id=? AND station_id=?",
                    (order_id, self.station_id),
                ).fetchone()
                if row is not None:
                    if row["direction"] != "in" or row["amount"] != amount:
                        raise ApiError(409, "ORDER_CONTENT_MISMATCH",
                                       f"调拨单 {order_id} 转入内容与首次不一致"
                                       f"（已有 {row['amount']}，本次 {amount}）")
                    if row["in_state"] == "posted":
                        self._conn.execute("COMMIT")
                        return {"order_id": order_id, "state": "posted", "duplicate": True,
                                **self._account_view()}
                ts = utc_now_iso()
                if row is None:
                    self._conn.execute(
                        "INSERT INTO station_orders(order_id, station_id, direction, amount,"
                        " out_state, in_state, created_at, updated_at)"
                        " VALUES (?,?,'in',?,NULL,'posted',?,?)",
                        (order_id, self.station_id, amount, ts, ts),
                    )
                else:
                    self._conn.execute(
                        "UPDATE station_orders SET in_state='posted', updated_at=? "
                        "WHERE order_id=? AND station_id=?",
                        (ts, order_id, self.station_id),
                    )
                self._conn.execute(
                    "UPDATE account SET available=available+?, posted_in=posted_in+? "
                    "WHERE station_id=?",
                    (amount, amount, self.station_id),
                )
                self._ledger(ts, "post_in", order_id, d_avail=amount,
                             note="整单获准兑现，净转入机时入账（可立即使用）")
                self._conn.execute("COMMIT")
                return {"order_id": order_id, "state": "posted", "duplicate": False,
                        "posted_minutes": amount, **self._account_view()}
            except BaseException:
                self._safe_rollback()
                raise
