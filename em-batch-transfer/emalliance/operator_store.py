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
    CANCELED, COMPLETED, CREATED, REJECTED,
    POST_NONE, POST_PENDING, RELEASE_NONE,
    SETTLE_NONE, COMMIT_PENDING,
    REQ_FAILED, REQ_PENDING, REQ_SUCCEEDED,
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
CREATE TABLE IF NOT EXISTS operator_journal (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    ts         TEXT NOT NULL,
    kind       TEXT NOT NULL,
    order_id   TEXT,
    ref_id     TEXT,
    station_id TEXT,
    phase      TEXT,
    amount     INTEGER NOT NULL DEFAULT 0,
    detail     TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS reconciliations (
    reconciliation_id TEXT PRIMARY KEY,
    status            TEXT NOT NULL,
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL,
    closed_at         TEXT,
    since_json        TEXT NOT NULL DEFAULT '{}',
    operator_since    INTEGER NOT NULL DEFAULT 0,
    operator_covered  INTEGER,
    statement_json    TEXT,
    progress_json     TEXT
);
-- 预约请求号台账：预约受理/重试/等待查询的幂等键
CREATE TABLE IF NOT EXISTS booking_requests (
    request_id     TEXT PRIMARY KEY,
    reservation_id TEXT NOT NULL UNIQUE,
    payload_hash   TEXT NOT NULL,
    params_json    TEXT NOT NULL,
    status         TEXT NOT NULL,              -- PENDING / SUCCEEDED / FAILED
    phase          TEXT NOT NULL DEFAULT 'ACCEPTED',
    result_json    TEXT,
    error_status   INTEGER,
    error_code     TEXT,
    error_message  TEXT,
    details_json   TEXT,
    attempts       INTEGER NOT NULL DEFAULT 0,
    last_error     TEXT NOT NULL DEFAULT '',
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL,
    finished_at    TEXT
);
-- 预约主镜像：运营端眼中的当前站点/时段/最新确认与核销结果（查询时向站端同步）
CREATE TABLE IF NOT EXISTS reservations (
    reservation_id       TEXT PRIMARY KEY,
    booking_request_id   TEXT NOT NULL,
    current_station      TEXT NOT NULL,
    start_min            INTEGER NOT NULL,
    end_min              INTEGER NOT NULL,
    duration_min         INTEGER NOT NULL,
    start_iso            TEXT NOT NULL DEFAULT '',
    end_iso              TEXT NOT NULL DEFAULT '',
    tz_label             TEXT NOT NULL DEFAULT '',
    confirmation_version INTEGER NOT NULL DEFAULT 1,
    current_confirmation TEXT,
    state                TEXT NOT NULL DEFAULT 'PENDING',
    experiment_id        TEXT,
    verified_at          TEXT,
    last_synced_at       TEXT,
    updated_at           TEXT NOT NULL
);
-- 改签请求号台账：跨站改签状态机的持久化阶段与原结果
CREATE TABLE IF NOT EXISTS reschedule_requests (
    request_id          TEXT PRIMARY KEY,
    reservation_id      TEXT NOT NULL,
    payload_hash        TEXT NOT NULL,
    params_json         TEXT NOT NULL,
    status              TEXT NOT NULL,         -- PENDING / SUCCEEDED / FAILED
    phase               TEXT NOT NULL,
    target_station      TEXT NOT NULL,
    start_min           INTEGER NOT NULL,
    end_min             INTEGER NOT NULL,
    duration_min        INTEGER NOT NULL,
    old_confirmation    TEXT NOT NULL DEFAULT '',
    confirmation_version INTEGER,
    result_json         TEXT,
    error_status        INTEGER,
    error_code          TEXT,
    error_message       TEXT,
    details_json        TEXT,
    attempts            INTEGER NOT NULL DEFAULT 0,
    last_error          TEXT NOT NULL DEFAULT '',
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    finished_at          TEXT
);
CREATE INDEX IF NOT EXISTS idx_reschedule_reservation
    ON reschedule_requests(reservation_id, status);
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
        self._migrate()
        self._backfill_journal()

    def _migrate(self) -> None:
        """兼容旧运营库：为运营流水补 ref_id（预约号等非调拨引用）。"""
        with self._lock:
            cols = {r["name"] for r in self._conn.execute("PRAGMA table_info(operator_journal)")}
            if "ref_id" not in cols:
                self._conn.execute("ALTER TABLE operator_journal ADD COLUMN ref_id TEXT")

    def _backfill_journal(self) -> None:
        """启用对账前已存在的订单补进运营流水，使它们进入首张对账单。"""
        with self._lock:
            if self._conn.execute("SELECT COUNT(*) AS n FROM operator_journal").fetchone()["n"]:
                return
            orders = self._conn.execute(
                "SELECT order_id, status, created_at, approved_at, canceled_at,"
                " rejected_at, completed_at FROM orders ORDER BY created_at, order_id"
            ).fetchall()
            for o in orders:
                oid = o["order_id"]
                self._conn.execute(
                    "INSERT INTO operator_journal(ts, kind, order_id, detail)"
                    " VALUES (?, 'ORDER_CREATED', ?, ?)",
                    (o["created_at"], oid, "启用对账前已存在的订单（历史补流）"),
                )
                if o["approved_at"]:
                    self._conn.execute(
                        "INSERT INTO operator_journal(ts, kind, order_id, detail)"
                        " VALUES (?, 'ORDER_APPROVED', ?, ?)",
                        (o["approved_at"], oid, "启用前已获准（历史补流）"),
                    )
                if o["canceled_at"] or o["rejected_at"]:
                    kind = "ORDER_CANCEL_DECIDED" if o["canceled_at"] else "ORDER_REJECT_DECIDED"
                    ts = o["canceled_at"] or o["rejected_at"]
                    self._conn.execute(
                        "INSERT INTO operator_journal(ts, kind, order_id, detail)"
                        " VALUES (?, ?, ?, ?)", (ts, kind, oid, "启用前已决定撤销/拒发（历史补流）"),
                    )
                    for st in self._conn.execute(
                        "SELECT station_id, direction, amount, release_status"
                        " FROM order_stations WHERE order_id=? AND direction='out'",
                        (oid,),
                    ).fetchall():
                        if st["release_status"] == "released":
                            self._conn.execute(
                                "INSERT INTO operator_journal(ts, kind, order_id, station_id,"
                                " phase, amount, detail) VALUES (?, 'RELEASE_CONFIRMED', ?, ?,"
                                " 'out', ?, ?)",
                                (ts, oid, st["station_id"], st["amount"],
                                 "启用前已确认收回（历史补流）"),
                            )
                elif o["approved_at"]:
                    for st in self._conn.execute(
                        "SELECT station_id, direction, amount, settle_status, post_status"
                        " FROM order_stations WHERE order_id=?", (oid,),
                    ).fetchall():
                        if st["direction"] == "out" and st["settle_status"] == "settled":
                            self._conn.execute(
                                "INSERT INTO operator_journal(ts, kind, order_id, station_id,"
                                " phase, amount, detail) VALUES (?, 'SETTLE_CONFIRMED', ?, ?,"
                                " 'out', ?, ?)",
                                (o["approved_at"], oid, st["station_id"], st["amount"],
                                 "启用前已确认结算（历史补流）"),
                            )
                        if st["direction"] == "in" and st["post_status"] == "posted":
                            self._conn.execute(
                                "INSERT INTO operator_journal(ts, kind, order_id, station_id,"
                                " phase, amount, detail) VALUES (?, 'POST_CONFIRMED', ?, ?,"
                                " 'in', ?, ?)",
                                (o["approved_at"], oid, st["station_id"], st["amount"],
                                 "启用前已确认入账（历史补流）"),
                            )
            self._conn.commit()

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
                   journal_kind: Optional[str] = None, journal_detail: str = "",
                   **timestamps: str) -> None:
        """状态与“运营决定”流水在同一事务提交：不会出现状态已变而决定无记录，
        也不会出现决定已写而状态未变（避免因果核对被中间态误导）。"""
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
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                self._conn.execute(
                    f"UPDATE orders SET {', '.join(sets)} WHERE order_id=?", params)
                if journal_kind:
                    self._conn.execute(
                        "INSERT INTO operator_journal(ts, kind, order_id, detail)"
                        " VALUES (?,?,?,?)",
                        (utc_now_iso(), journal_kind, order_id, journal_detail[:1000]),
                    )
                self._conn.execute("COMMIT")
            except BaseException:
                self._safe_rollback()
                raise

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

    # ---------- 运营员流水（append-only，id 即记录位置） ----------
    def journal(self, kind: str, order_id: Optional[str] = None,
                station_id: Optional[str] = None, phase: Optional[str] = None,
                amount: int = 0, detail: str = "",
                ref_id: Optional[str] = None) -> int:
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO operator_journal(ts, kind, order_id, ref_id, station_id, phase,"
                " amount, detail) VALUES (?,?,?,?,?,?,?,?)",
                (utc_now_iso(), kind, order_id, ref_id, station_id, phase,
                 amount, detail[:1000]),
            )
            self._conn.commit()
            return int(cur.lastrowid)

    def journal_rows(self, since_id: int = 0, cover_id: Optional[int] = None,
                     kinds: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        with self._lock:
            sql = ("SELECT * FROM operator_journal WHERE id > ?")
            params: List[Any] = [since_id]
            if cover_id is not None:
                sql += " AND id <= ?"
                params.append(cover_id)
            if kinds:
                sql += " AND kind IN (" + ",".join("?" for _ in kinds) + ")"
                params.extend(kinds)
            sql += " ORDER BY id"
            return [dict(r) for r in self._conn.execute(sql, params).fetchall()]

    def latest_journal_id(self) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT MAX(id) AS id FROM operator_journal").fetchone()
            return int(row["id"] or 0)

    def decision_seq(self, order_id: str, kinds: List[str]) -> Optional[int]:
        """订单某类运营决定（获准/撤销/拒发）在流水中的位置。

        取最早一条：那才是导致后续站点结果的决定；重复推进可能补写同种决定，
        不能拿更晚的一条去衡量因果。
        """
        with self._lock:
            sql = ("SELECT MIN(id) AS id FROM operator_journal WHERE order_id=?"
                   " AND kind IN (" + ",".join("?" for _ in kinds) + ")")
            row = self._conn.execute(sql, [order_id, *kinds]).fetchone()
            return int(row["id"]) if row and row["id"] is not None else None

    # ---------- 对账单 ----------
    def create_reconciliation(self, reconciliation_id: str,
                              since: Dict[str, int]) -> Dict[str, Any]:
        """同号幂等：已存在则原样返回（含任何进度/已结单 statement）。"""
        with self._lock:
            existing = self._conn.execute(
                "SELECT reconciliation_id FROM reconciliations WHERE reconciliation_id=?",
                (reconciliation_id,),
            ).fetchone()
            if existing is None:
                ts = utc_now_iso()
                self._conn.execute(
                    "INSERT INTO reconciliations(reconciliation_id, status, created_at,"
                    " updated_at, since_json, operator_since) VALUES (?, 'WAITING', ?, ?, ?, ?)",
                    (reconciliation_id, ts, ts,
                     json.dumps(since, ensure_ascii=False, sort_keys=True),
                     int(since.get("operator", 0))),
                )
                self._conn.commit()
            return self.get_reconciliation(reconciliation_id)  # type: ignore[return-value]

    def get_reconciliation(self, reconciliation_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM reconciliations WHERE reconciliation_id=?",
                (reconciliation_id,),
            ).fetchone()
            if row is None:
                return None
            out = dict(row)
            out["since"] = json.loads(out.pop("since_json") or "{}")
            out["statement"] = json.loads(out.pop("statement_json")) \
                if out.get("statement_json") else None
            out["progress"] = json.loads(out.pop("progress_json")) \
                if out.get("progress_json") else None
            return out

    def set_reconciliation_progress(self, reconciliation_id: str,
                                    operator_covered: Optional[int],
                                    progress: Dict[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE reconciliations SET operator_covered=?, progress_json=?, updated_at=?"
                " WHERE reconciliation_id=?",
                (operator_covered, json.dumps(progress, ensure_ascii=False),
                 utc_now_iso(), reconciliation_id),
            )
            self._conn.commit()

    def close_reconciliation(self, reconciliation_id: str, operator_covered: int,
                             statement: Dict[str, Any]) -> Dict[str, Any]:
        """结单：并发下只有第一次写入生效；此后同号查询同一份 statement。"""
        ts = utc_now_iso()
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                row = self._conn.execute(
                    "SELECT status FROM reconciliations WHERE reconciliation_id=?",
                    (reconciliation_id,),
                ).fetchone()
                if row is None:
                    raise ApiError(404, "RECONCILIATION_NOT_FOUND",
                                   f"对账单不存在：{reconciliation_id}")
                if row["status"] != "COMPLETED":
                    self._conn.execute(
                        "UPDATE reconciliations SET status='COMPLETED', operator_covered=?,"
                        " statement_json=?, updated_at=?, closed_at=? WHERE reconciliation_id=?",
                        (operator_covered, json.dumps(statement, ensure_ascii=False),
                         ts, ts, reconciliation_id),
                    )
                self._conn.execute("COMMIT")
            except BaseException:
                self._safe_rollback()
                raise
            return self.get_reconciliation(reconciliation_id)  # type: ignore[return-value]

    def list_reconciliations(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT reconciliation_id, status, created_at, updated_at, closed_at"
                " FROM reconciliations ORDER BY created_at, reconciliation_id"
            ).fetchall()
            return [dict(r) for r in rows]

    def prev_station_covers(self) -> Dict[str, int]:
        """上一张已结单中各站 covered_seq，作为下一张单的起点。"""
        best: Dict[str, int] = {}
        with self._lock:
            rows = self._conn.execute(
                "SELECT statement_json FROM reconciliations WHERE status='COMPLETED'"
            ).fetchall()
        for r in rows:
            if not r["statement_json"]:
                continue
            stmt = json.loads(r["statement_json"])
            for st in stmt.get("stations", []):
                best[st["station_id"]] = max(best.get(st["station_id"], 0),
                                              int(st.get("covered_seq") or 0))
        return best

    # ================= 预约 / 改签请求与预约镜像 =================
    @staticmethod
    def _booking_row(row: sqlite3.Row) -> Dict[str, Any]:
        out = dict(row)
        out["params"] = json.loads(out.pop("params_json") or "{}")
        out["result"] = json.loads(out.pop("result_json")) if out.get("result_json") else None
        out["details"] = json.loads(out.pop("details_json")) if out.get("details_json") else None
        out.pop("result_json", None)
        out.pop("details_json", None)
        return out

    @staticmethod
    def _reschedule_row(row: sqlite3.Row) -> Dict[str, Any]:
        out = dict(row)
        out["params"] = json.loads(out.pop("params_json") or "{}")
        out["result"] = json.loads(out.pop("result_json")) if out.get("result_json") else None
        out["details"] = json.loads(out.pop("details_json")) if out.get("details_json") else None
        out.pop("result_json", None)
        out.pop("details_json", None)
        return out

    @staticmethod
    def _reservation_row(row: sqlite3.Row) -> Dict[str, Any]:
        return dict(row)

    # ---------- 预约请求 ----------
    def get_booking_request(self, request_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM booking_requests WHERE request_id=?", (request_id,)
            ).fetchone()
            return self._booking_row(row) if row else None

    def insert_booking_request(self, request_id: str, reservation_id: str,
                               params: Dict[str, Any], payload_hash: str
                               ) -> tuple[Dict[str, Any], bool]:
        """受理预约请求并建立预约镜像（同一事务）。

        返回 (请求行, 是否本次新建)；并发同号提交时 PK 冲突后返回已存在行与 False，
        由引擎比对指纹并驱动/拒绝。
        """
        ts = utc_now_iso()
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                self._conn.execute(
                    "INSERT INTO booking_requests(request_id, reservation_id, payload_hash,"
                    " params_json, status, phase, created_at, updated_at)"
                    " VALUES (?,?,?,?,?,?,?,?)",
                    (request_id, reservation_id, payload_hash,
                     json.dumps(params, ensure_ascii=False, sort_keys=True),
                     REQ_PENDING, "ACCEPTED", ts, ts))
                self._conn.execute(
                    "INSERT INTO reservations(reservation_id, booking_request_id,"
                    " current_station, start_min, end_min, duration_min, start_iso, end_iso,"
                    " tz_label, confirmation_version, state, updated_at)"
                    " VALUES (?,?,?,?,?,?,?,?,?,1,'PENDING',?)",
                    (reservation_id, request_id, params["station_id"],
                     params["start_min"], params["end_min"], params["duration_min"],
                     params.get("start_iso", ""), params.get("end_iso", ""),
                     params.get("tz", ""), ts))
                self._conn.execute("COMMIT")
            except sqlite3.IntegrityError:
                self._safe_rollback()
                existing = self.get_booking_request(request_id)
                assert existing is not None
                return existing, False
            except BaseException:
                self._safe_rollback()
                raise
            return self.get_booking_request(request_id), True  # type: ignore[return-value]

    def bump_booking_attempts(self, request_id: str, last_error: str = "") -> int:
        with self._lock:
            self._conn.execute(
                "UPDATE booking_requests SET attempts=attempts+1, last_error=?,"
                " updated_at=? WHERE request_id=?",
                (last_error[:800], utc_now_iso(), request_id))
            self._conn.commit()
            row = self._conn.execute(
                "SELECT attempts FROM booking_requests WHERE request_id=?",
                (request_id,)).fetchone()
            return int(row["attempts"])

    def set_booking_phase(self, request_id: str, phase: str,
                          last_error: str = "") -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE booking_requests SET phase=?, last_error=?,"
                " updated_at=? WHERE request_id=?",
                (phase, last_error[:800], utc_now_iso(), request_id))
            self._conn.commit()

    def finish_booking_success(self, request_id: str, result: Dict[str, Any]) -> Dict[str, Any]:
        ts = utc_now_iso()
        res = result["reservation"]
        conf = res.get("confirmation") or {}
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                self._conn.execute(
                    "UPDATE booking_requests SET status=?, phase='DONE', result_json=?,"
                    " error_code=NULL, error_message=NULL, details_json=NULL,"
                    " updated_at=?, finished_at=? WHERE request_id=?",
                    (REQ_SUCCEEDED, json.dumps(result, ensure_ascii=False), ts, ts,
                     request_id))
                self._conn.execute(
                    "UPDATE reservations SET current_station=?, start_min=?, end_min=?,"
                    " duration_min=?, start_iso=?, end_iso=?, tz_label=?,"
                    " confirmation_version=?, current_confirmation=?, state=?,"
                    " last_synced_at=?, updated_at=? WHERE reservation_id=?",
                    (res["station_id"], res["slot"]["start_min"], res["slot"]["end_min"],
                     res["slot"]["duration_min"], res["slot"].get("start_iso", ""),
                     res["slot"].get("end_iso", ""), res["slot"].get("tz", ""),
                     int(conf.get("version", 1)), conf.get("token"), res["state"],
                     ts, ts, res["reservation_id"]))
                self._conn.execute("COMMIT")
            except BaseException:
                self._safe_rollback()
                raise
            return self.get_booking_request(request_id)  # type: ignore[return-value]

    def finish_booking_failure(self, request_id: str, err: ApiError,
                               phase: Optional[str] = None) -> Dict[str, Any]:
        ts = utc_now_iso()
        with self._lock:
            self._conn.execute(
                "UPDATE booking_requests SET status=?, phase=COALESCE(?, phase),"
                " error_status=?, error_code=?, error_message=?, details_json=?,"
                " updated_at=?, finished_at=? WHERE request_id=?",
                (REQ_FAILED, phase, err.status, err.code, err.message[:1000],
                 json.dumps(err.details, ensure_ascii=False), ts, ts, request_id))
            self._conn.commit()
            return self.get_booking_request(request_id)  # type: ignore[return-value]

    def list_pending_booking_ids(self) -> List[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT request_id FROM booking_requests WHERE status=? ORDER BY created_at",
                (REQ_PENDING,)).fetchall()
            return [r["request_id"] for r in rows]

    # ---------- 预约镜像 ----------
    def get_reservation(self, reservation_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM reservations WHERE reservation_id=?", (reservation_id,)
            ).fetchone()
            return self._reservation_row(row) if row else None

    def list_reservations(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM reservations ORDER BY updated_at, reservation_id"
            ).fetchall()
            return [self._reservation_row(r) for r in rows]

    def sync_reservation_from_station(self, reservation_id: str,
                                      view: Dict[str, Any]) -> Dict[str, Any]:
        """用站端权威视图同步镜像（只读查询触发；不改站点归属，除非站端状态明确）。"""
        ts = utc_now_iso()
        slot = view.get("slot") or {}
        conf = view.get("confirmation")
        ver = int(conf["version"]) if conf else None
        token = conf.get("token") if conf else None
        verification = view.get("verification")
        with self._lock:
            self._conn.execute(
                "UPDATE reservations SET state=?, confirmation_version=COALESCE(?, confirmation_version),"
                " current_confirmation=?, experiment_id=?, verified_at=?,"
                " last_synced_at=?, updated_at=? WHERE reservation_id=?",
                (view.get("state", "?"), ver, token,
                 (verification or {}).get("experiment_id"),
                 (verification or {}).get("verified_at"), ts, ts, reservation_id))
            self._conn.commit()
            return self.get_reservation(reservation_id)  # type: ignore[return-value]

    # ---------- 改签请求 ----------
    def get_reschedule_request(self, request_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM reschedule_requests WHERE request_id=?", (request_id,)
            ).fetchone()
            return self._reschedule_row(row) if row else None

    def insert_reschedule_request(self, request_id: str, reservation_id: str,
                                  params: Dict[str, Any], payload_hash: str,
                                  target_station: str, start_min: int, end_min: int,
                                  duration_min: int, old_confirmation: str
                                  ) -> tuple[Dict[str, Any], bool]:
        """受理改签请求。并发同号提交时返回已存在行与 False。"""
        ts = utc_now_iso()
        with self._lock:
            try:
                self._conn.execute(
                    "INSERT INTO reschedule_requests(request_id, reservation_id, payload_hash,"
                    " params_json, status, phase, target_station, start_min, end_min,"
                    " duration_min, old_confirmation, created_at, updated_at)"
                    " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (request_id, reservation_id, payload_hash,
                     json.dumps(params, ensure_ascii=False, sort_keys=True),
                     REQ_PENDING, "CREATED", target_station, start_min, end_min,
                     duration_min, old_confirmation, ts, ts))
                self._conn.commit()
            except sqlite3.IntegrityError:
                self._safe_rollback()
                existing = self.get_reschedule_request(request_id)
                assert existing is not None
                return existing, False
            return self.get_reschedule_request(request_id), True  # type: ignore[return-value]

    def pending_reschedule_for(self, reservation_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM reschedule_requests WHERE reservation_id=? AND status=?"
                " ORDER BY created_at LIMIT 1",
                (reservation_id, REQ_PENDING)).fetchone()
            return self._reschedule_row(row) if row else None

    def latest_reschedule_for(self, reservation_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM reschedule_requests WHERE reservation_id=?"
                " ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (reservation_id,)).fetchone()
            return self._reschedule_row(row) if row else None

    def list_pending_reschedule_ids(self) -> List[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT request_id FROM reschedule_requests WHERE status=? ORDER BY created_at",
                (REQ_PENDING,)).fetchall()
            return [r["request_id"] for r in rows]

    def bump_reschedule_attempts(self, request_id: str, last_error: str = "") -> int:
        with self._lock:
            self._conn.execute(
                "UPDATE reschedule_requests SET attempts=attempts+1, last_error=?,"
                " updated_at=? WHERE request_id=?",
                (last_error[:800], utc_now_iso(), request_id))
            self._conn.commit()
            row = self._conn.execute(
                "SELECT attempts FROM reschedule_requests WHERE request_id=?",
                (request_id,)).fetchone()
            return int(row["attempts"])

    def set_reschedule_phase(self, request_id: str, phase: str,
                             last_error: str = "") -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE reschedule_requests SET phase=?, last_error=?,"
                " updated_at=? WHERE request_id=?",
                (phase, last_error[:800], utc_now_iso(), request_id))
            self._conn.commit()

    def stash_reschedule_failure(self, request_id: str, err: ApiError,
                                 phase: str) -> None:
        """已判定改签失败但补偿（释放目标锁定）尚未完成：先持久化失败结论，
        请求仍为 PENDING/补偿阶段；释放成功后由 finish_reschedule_failure 落终态。"""
        with self._lock:
            self._conn.execute(
                "UPDATE reschedule_requests SET status=?, phase=?, error_status=?,"
                " error_code=?, error_message=?, details_json=?, last_error=?,"
                " updated_at=? WHERE request_id=?",
                (REQ_PENDING, phase, err.status, err.code, err.message[:1000],
                 json.dumps(err.details, ensure_ascii=False), err.message[:800],
                 utc_now_iso(), request_id))
            self._conn.commit()

    def finish_reschedule_success(self, request_id: str, result: Dict[str, Any],
                                  target_station: str, start_min: int, end_min: int,
                                  start_iso: str, end_iso: str, tz_label: str,
                                  version: int, token: str) -> Dict[str, Any]:
        ts = utc_now_iso()
        reservation_id = result["reservation_id"]
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                self._conn.execute(
                    "UPDATE reschedule_requests SET status=?, phase='DONE',"
                    " confirmation_version=?, result_json=?, error_status=NULL,"
                    " error_code=NULL, error_message=NULL, details_json=NULL,"
                    " updated_at=?, finished_at=? WHERE request_id=?",
                    (REQ_SUCCEEDED, version,
                     json.dumps(result, ensure_ascii=False), ts, ts, request_id))
                # 预约镜像切换到目标站与新时段、新确认；旧确认在原站交出时已失效
                self._conn.execute(
                    "UPDATE reservations SET current_station=?, start_min=?, end_min=?,"
                    " duration_min=?, start_iso=?, end_iso=?, tz_label=?,"
                    " confirmation_version=?, current_confirmation=?, state='BOOKED',"
                    " experiment_id=NULL, verified_at=NULL, last_synced_at=?,"
                    " updated_at=? WHERE reservation_id=?",
                    (target_station, start_min, end_min, end_min - start_min,
                     start_iso, end_iso, tz_label, version, token, ts, ts,
                     reservation_id))
                self._conn.execute("COMMIT")
            except BaseException:
                self._safe_rollback()
                raise
            return self.get_reschedule_request(request_id)  # type: ignore[return-value]

    def finish_reschedule_failure(self, request_id: str, err: ApiError,
                                  phase: Optional[str] = None) -> Dict[str, Any]:
        ts = utc_now_iso()
        with self._lock:
            self._conn.execute(
                "UPDATE reschedule_requests SET status=?, phase=COALESCE(?, phase),"
                " error_status=?, error_code=?, error_message=?, details_json=?,"
                " updated_at=?, finished_at=? WHERE request_id=?",
                (REQ_FAILED, phase, err.status, err.code, err.message[:1000],
                 json.dumps(err.details, ensure_ascii=False), ts, ts, request_id))
            self._conn.commit()
            return self.get_reschedule_request(request_id)  # type: ignore[return-value]
