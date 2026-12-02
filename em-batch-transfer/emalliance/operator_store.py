"""运营员 SQLite 订单库：整单状态与每站明细持久化，运营员进程可独立重启。

orders 一行 = 一个调拨单（order_id 即幂等键，payload_hash 记录不可变内容）。
order_stations 一行 = 某单在某站的净差角色与各阶段状态，
运营查询据此区分“已获准”与“仍待入账/待收回”的站点。
"""
from __future__ import annotations

import json
import sqlite3
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional

from .common import (
    APPROVED, CANCELED, COMPLETED, CREATED, REJECTED,
    POST_NONE, POST_PENDING, RELEASE_NONE, RELEASE_PENDING,
    SETTLE_NONE, SETTLE_PENDING, COMMIT_PENDING,
    ApiError, utc_now_iso,
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    order_id       TEXT PRIMARY KEY,
    status         TEXT NOT NULL,
    rows_json      TEXT NOT NULL,
    payload_hash   TEXT NOT NULL,
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL,
    approved_at    TEXT,
    canceled_at    TEXT,
    completed_at   TEXT,
    rejected_at    TEXT,
    terminal_note  TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS order_stations (
    order_id       TEXT NOT NULL,
    station_id     TEXT NOT NULL,
    net_delta      INTEGER NOT NULL,
    direction      TEXT NOT NULL CHECK (direction IN ('out','in','zero')),
    amount         INTEGER NOT NULL,
    seq            INTEGER NOT NULL,
    commit_status  TEXT NOT NULL DEFAULT 'pending',
    release_status TEXT NOT NULL DEFAULT 'none',
    settle_status  TEXT NOT NULL DEFAULT 'none',
    post_status    TEXT NOT NULL DEFAULT 'none',
    attempts       INTEGER NOT NULL DEFAULT 0,
    last_error     TEXT NOT NULL DEFAULT '',
    updated_at     TEXT NOT NULL,
    PRIMARY KEY (order_id, station_id)
);
CREATE INDEX IF NOT EXISTS idx_order_stations_order ON order_stations(order_id);
"""

# 允许通过 update_station 修改的列及其取值约束（白名单，防止拼错列名）
_STATION_FIELDS = {
    "commit_status": {"pending", "unknown", "committed", "failed", "released"},
    "release_status": {"none", "pending", "released", "failed"},
    "settle_status": {"none", "pending", "settled", "failed"},
    "post_status": {"none", "pending", "posted", "failed", "skipped"},
    "last_error": None,  # 任意字符串
}


class OperatorStore:
    def __init__(self, db_path: str):
        self.db_path = str(db_path)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(SCHEMA)

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _safe_rollback(self) -> None:
        try:
            self._conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass

    # ---------- 建单（幂等） ----------
    def create_order(self, order_id: str, rows: List[Dict[str, Any]], payload_hash: str,
                     net: Dict[str, int], first_seen: List[str]):
        """返回 (snapshot, duplicate)。同号同内容幂等；同号异内容 409。"""
        ts = utc_now_iso()
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                existing = self._conn.execute(
                    "SELECT payload_hash FROM orders WHERE order_id=?", (order_id,)
                ).fetchone()
                if existing is not None:
                    self._conn.execute("COMMIT")
                    if existing["payload_hash"] != payload_hash:
                        raise ApiError(
                            409, "ORDER_ID_CONTENT_CONFLICT",
                            f"调拨单号 {order_id} 已存在但内容不同：同编号重试必须内容一致，改内容须拒绝",
                            {"order_id": order_id,
                             "existing_hash": existing["payload_hash"],
                             "submitted_hash": payload_hash},
                        )
                    return self.get_order(order_id), True

                self._conn.execute(
                    "INSERT INTO orders(order_id, status, rows_json, payload_hash,"
                    " created_at, updated_at) VALUES (?,?,?,?,?,?)",
                    (order_id, CREATED, json.dumps(rows, ensure_ascii=False),
                     payload_hash, ts, ts),
                )
                for seq, sid in enumerate(first_seen):
                    delta = net[sid]
                    if delta < 0:
                        direction, amount = "out", -delta
                        commit_status, release_status, settle_status, post_status = \
                            COMMIT_PENDING, RELEASE_NONE, SETTLE_NONE, POST_NONE
                    elif delta > 0:
                        direction, amount = "in", delta
                        commit_status, release_status, settle_status, post_status = \
                            "none", RELEASE_NONE, SETTLE_NONE, POST_PENDING
                    else:
                        direction, amount = "zero", 0
                        commit_status, release_status, settle_status, post_status = \
                            "skipped", RELEASE_NONE, SETTLE_NONE, "skipped"
                    self._conn.execute(
                        "INSERT INTO order_stations(order_id, station_id, net_delta, direction,"
                        " amount, seq, commit_status, release_status, settle_status, post_status,"
                        " updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (order_id, sid, delta, direction, amount, seq,
                         commit_status, release_status, settle_status, post_status, ts),
                    )
                self._conn.execute("COMMIT")
            except BaseException:
                self._safe_rollback()
                raise
            return self.get_order(order_id), False

    # ---------- 查询 ----------
    def _row_to_order(self, row: sqlite3.Row) -> Dict[str, Any]:
        return dict(row)

    def get_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM orders WHERE order_id=?", (order_id,)
            ).fetchone()
            if row is None:
                return None
            order = dict(row)
            srows = self._conn.execute(
                "SELECT * FROM order_stations WHERE order_id=? ORDER BY seq", (order_id,)
            ).fetchall()
            order["rows"] = json.loads(order.pop("rows_json"))
            order["stations"] = [dict(r) for r in srows]
            order["net"] = {r["station_id"]: r["net_delta"] for r in srows}
            return order

    def list_orders(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT order_id, status, created_at, updated_at, approved_at,"
                " canceled_at, completed_at, rejected_at, terminal_note FROM orders"
                " ORDER BY created_at"
            ).fetchall()
            result = []
            for r in rows:
                item = dict(r)
                srows = self._conn.execute(
                    "SELECT station_id, direction, amount, commit_status, release_status,"
                    " settle_status, post_status FROM order_stations"
                    " WHERE order_id=? ORDER BY seq", (r["order_id"],)
                ).fetchall()
                item["stations"] = [dict(s) for s in srows]
                result.append(item)
            return result

    def list_active_order_ids(self) -> List[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT order_id FROM orders WHERE status NOT IN (?,?,?) ORDER BY created_at",
                (CANCELED, REJECTED, COMPLETED),
            ).fetchall()
            return [r["order_id"] for r in rows]

    # ---------- 状态更新 ----------
    def set_status(self, order_id: str, status: str, note: Optional[str] = None,
                   **timestamps: str) -> None:
        allowed_ts = {"approved_at", "canceled_at", "completed_at", "rejected_at"}
        sets = ["status=?", "updated_at=?"]
        params: List[Any] = [status, utc_now_iso()]
        for key, value in timestamps.items():
            if key in allowed_ts:
                sets.append(f"{key}=?")
                params.append(value)
        if note is not None:
            sets.append("terminal_note=?")
            params.append(note[:1000])
        params.append(order_id)
        with self._lock:
            self._conn.execute(f"UPDATE orders SET {', '.join(sets)} WHERE order_id=?", params)
            self._conn.commit()

    def update_station(self, order_id: str, station_id: str, **fields: Any) -> None:
        sets: List[str] = []
        params: List[Any] = []
        for key, value in fields.items():
            if key not in _STATION_FIELDS:
                raise ValueError(f"不允许更新的站点字段：{key}")
            allowed = _STATION_FIELDS[key]
            if allowed is not None and value not in allowed:
                raise ValueError(f"字段 {key} 非法取值：{value!r}，允许 {allowed}")
            sets.append(f"{key}=?")
            params.append(value)
        if not sets:
            return
        sets.append("updated_at=?")
        params.append(utc_now_iso())
        params.extend([order_id, station_id])
        with self._lock:
            self._conn.execute(
                f"UPDATE order_stations SET {', '.join(sets)} WHERE order_id=? AND station_id=?",
                params,
            )
            self._conn.commit()

    def bump_attempts(self, order_id: str, station_id: str) -> int:
        with self._lock:
            self._conn.execute(
                "UPDATE order_stations SET attempts=attempts+1, updated_at=? "
                "WHERE order_id=? AND station_id=?",
                (utc_now_iso(), order_id, station_id),
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT attempts FROM order_stations WHERE order_id=? AND station_id=?",
                (order_id, station_id),
            ).fetchone()
            return int(row["attempts"])
