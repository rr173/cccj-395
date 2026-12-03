"""运营端结果包 SQLite 台账（与调拨/预约共用同一个 operator.db 文件）。

结果包以发布编号 package_id 为幂等键：
- 第一次受理即固定所列来源（manifest_json 与指纹落库后永不变更）；
- 同号提交不同清单一律 409 拒绝，重试历史发布也不能绕过；
- 撤回（status=WITHDRAWN）永久生效，不删除行：已发布或已撤回的包仍可查询原清单。

发布包本身不缓存任何站端结果内容：每次发布/领取都实时向涉及站点求值，
因此“本次办理期间确实同时有效的全套来源”由当次求值保证，重启后规则不变。
"""
from __future__ import annotations

import json
import sqlite3
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional

from .common import (
    PKG_PUBLISHED, PKG_WITHDRAWN, ApiError,
    manifest_fingerprint, utc_now_iso,
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS result_packages (
    package_id      TEXT PRIMARY KEY,
    status          TEXT NOT NULL CHECK (status IN ('PUBLISHED','WITHDRAWN')),
    manifest_json   TEXT NOT NULL,          -- 第一次受理即固定的来源清单
    manifest_hash   TEXT NOT NULL,          -- 内容指纹：同号异清单拒绝
    created_at      TEXT NOT NULL,
    published_at    TEXT,
    withdrawn_at    TEXT,
    withdraw_reason TEXT NOT NULL DEFAULT ''
);
-- 追加式审计：受理/发布/撤回均可追溯
CREATE TABLE IF NOT EXISTS package_audit (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    ts          TEXT NOT NULL,
    action      TEXT NOT NULL,
    package_id  TEXT NOT NULL,
    detail      TEXT NOT NULL DEFAULT '',
    payload_json TEXT
);
"""

AUDIT_ACCEPTED = "package_accepted"
AUDIT_PUBLISHED = "package_published"
AUDIT_WITHDRAWN = "package_withdrawn"


class PackageStore:
    def __init__(self, db_path: str):
        self.db_path = str(db_path)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(
            self.db_path, check_same_thread=False, isolation_level=None)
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

    def _audit_locked(self, action: str, package_id: str, detail: str = "",
                      payload: Any = None) -> None:
        self._conn.execute(
            "INSERT INTO package_audit(ts, action, package_id, detail, payload_json)"
            " VALUES (?,?,?,?,?)",
            (utc_now_iso(), action, package_id, detail,
             json.dumps(payload, ensure_ascii=False) if payload is not None else None))

    # ---------- 受理（第一次受理固定清单；同号异清单拒绝） ----------
    def accept_if_new(self, package_id: str, entries: List[Dict[str, Any]]
                      ) -> Dict[str, Any]:
        """受理一份清单。返回 {"row":..., "created": bool}。

        仅当编号从未受理过时插入；已存在则校验指纹，同清单幂等、异清单 409。
        插入时状态为 PUBLISHED 但 published_at 为空表示“已受理未发布成功”，
        发布成功后再写 published_at（见 mark_published）。
        """
        fingerprint = manifest_fingerprint(entries)
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                existing = self._conn.execute(
                    "SELECT * FROM result_packages WHERE package_id=?",
                    (package_id,)).fetchone()
                if existing is not None:
                    self._conn.execute("COMMIT")
                    if existing["manifest_hash"] != fingerprint:
                        raise ApiError(
                            409, "PACKAGE_MANIFEST_CONFLICT",
                            f"发布编号 {package_id} 已受理过不同清单："
                            "同号提交不同清单必须拒绝，重试只能沿用原编号和清单",
                            {"package_id": package_id,
                             "existing_hash": existing["manifest_hash"],
                             "submitted_hash": fingerprint})
                    return {"row": self._view(existing), "created": False}
                ts = utc_now_iso()
                self._conn.execute(
                    "INSERT INTO result_packages(package_id, status, manifest_json,"
                    " manifest_hash, created_at) VALUES (?,?,?,?,?)",
                    (package_id, PKG_PUBLISHED,
                     json.dumps(entries, ensure_ascii=False), fingerprint, ts))
                self._audit_locked(AUDIT_ACCEPTED, package_id,
                                   "第一次受理，固定所列来源", {"manifest": entries})
                row = self._conn.execute(
                    "SELECT * FROM result_packages WHERE package_id=?",
                    (package_id,)).fetchone()
                self._conn.execute("COMMIT")
                return {"row": self._view(row), "created": True}
            except BaseException:
                self._safe_rollback()
                raise

    def mark_published(self, package_id: str) -> None:
        """发布成功：写 published_at（重复发布幂等，不覆盖首次时间）。"""
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                row = self._conn.execute(
                    "SELECT published_at FROM result_packages WHERE package_id=?",
                    (package_id,)).fetchone()
                if row is not None and not row["published_at"]:
                    ts = utc_now_iso()
                    self._conn.execute(
                        "UPDATE result_packages SET published_at=? WHERE package_id=?",
                        (ts, package_id))
                    self._audit_locked(AUDIT_PUBLISHED, package_id,
                                       "全套来源同时有效，发布成功")
                self._conn.execute("COMMIT")
            except BaseException:
                self._safe_rollback()
                raise

    def withdraw(self, package_id: str, reason: str = "") -> Dict[str, Any]:
        """运营员永久撤回某个包；重复撤回幂等，撤回后仍可查询原清单。"""
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                row = self._conn.execute(
                    "SELECT * FROM result_packages WHERE package_id=?",
                    (package_id,)).fetchone()
                if row is None:
                    raise ApiError(404, "PACKAGE_NOT_FOUND",
                                   f"发布编号 {package_id} 从未受理，无法撤回",
                                   {"package_id": package_id})
                duplicate = row["status"] == PKG_WITHDRAWN
                if not duplicate:
                    ts = utc_now_iso()
                    self._conn.execute(
                        "UPDATE result_packages SET status=?, withdrawn_at=?,"
                        " withdraw_reason=? WHERE package_id=?",
                        (PKG_WITHDRAWN, ts, reason, package_id))
                    self._audit_locked(AUDIT_WITHDRAWN, package_id,
                                       reason or "运营员永久撤回结果包")
                row = self._conn.execute(
                    "SELECT * FROM result_packages WHERE package_id=?",
                    (package_id,)).fetchone()
                self._conn.execute("COMMIT")
                view = self._view(row)
                view["duplicate"] = duplicate
                return view
            except BaseException:
                self._safe_rollback()
                raise

    # ---------- 查询 ----------
    @staticmethod
    def _view(row: sqlite3.Row) -> Dict[str, Any]:
        view = dict(row)
        view["manifest"] = json.loads(row["manifest_json"])
        del view["manifest_json"]
        view["is_published"] = bool(row["published_at"])
        return view

    def get(self, package_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM result_packages WHERE package_id=?",
                (package_id,)).fetchone()
            return self._view(row) if row else None

    def list_packages(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM result_packages ORDER BY rowid").fetchall()
            return [self._view(r) for r in rows]

    def list_audit(self, package_id: Optional[str] = None,
                   limit: int = 200) -> List[Dict[str, Any]]:
        with self._lock:
            if package_id is None:
                rows = self._conn.execute(
                    "SELECT * FROM package_audit ORDER BY id DESC LIMIT ?",
                    (int(limit),)).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM package_audit WHERE package_id=?"
                    " ORDER BY id DESC LIMIT ?", (package_id, int(limit))).fetchall()
            return [dict(r) for r in rows]
