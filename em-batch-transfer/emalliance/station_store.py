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

import json
import sqlite3
import threading
import hmac
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .common import (
    ApiError, PHASE_COMMIT, PHASE_POST, PHASE_RELEASE, PHASE_SETTLE,
    RS_BOOKED, RS_HOLDING, RS_RELEASED, RS_SURRENDERED, RS_VERIFIED,
    CAL_PENDING, CAL_CONFIRMED, CAL_WITHDRAWN,
    RESULT_REGISTERED, RESULT_WITHDRAWN,
    canonical_hash, new_confirmation_token, utc_now_iso,
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS account (
    station_id         TEXT PRIMARY KEY,
    initial_minutes    INTEGER NOT NULL,
    available          INTEGER NOT NULL,
    committed          INTEGER NOT NULL DEFAULT 0,
    registered         INTEGER NOT NULL DEFAULT 0,
    transferred_out    INTEGER NOT NULL DEFAULT 0,
    posted_in          INTEGER NOT NULL DEFAULT 0,
    seeded_at          TEXT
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
    posted_ledger_id INTEGER,
    PRIMARY KEY (order_id, station_id)
);
CREATE TABLE IF NOT EXISTS station_journal (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    ts          TEXT NOT NULL,
    kind        TEXT NOT NULL,
    order_id    TEXT,
    phase       TEXT,
    amount      INTEGER NOT NULL DEFAULT 0,
    ledger_id   INTEGER,
    causal_id   INTEGER NOT NULL DEFAULT 0,
    note        TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_station_journal_order
    ON station_journal(order_id, phase, id);

-- 电镜预约：每个预约号在本站至多一行（同一预约跨站改签时，新旧站各持一行，
-- 旧站行为 SURRENDERED/VERIFIED 墓碑；本站库只服务一个站）。
-- 时段为带时区时间归一化后的绝对 epoch 分钟，区间 [start_min, end_min)。
CREATE TABLE IF NOT EXISTS reservations (
    reservation_id        TEXT PRIMARY KEY,
    station_id            TEXT NOT NULL,
    start_min             INTEGER NOT NULL,
    end_min               INTEGER NOT NULL,
    duration_min          INTEGER NOT NULL CHECK (duration_min > 0),
    tz_label              TEXT NOT NULL DEFAULT '',
    state                 TEXT NOT NULL,
    confirmation_seq      INTEGER NOT NULL DEFAULT 1,
    active_token          TEXT,
    create_request_id     TEXT,
    hold_request_id       TEXT,
    activate_request_id   TEXT,
    surrender_request_id  TEXT,
    release_request_id    TEXT,
    verify_request_id     TEXT,
    experiment_id          TEXT,
    verify_minutes        INTEGER,
    verified_at           TEXT,
    surrendered_at        TEXT,
    released_at           TEXT,
    confirmation_json     TEXT,
    created_at            TEXT NOT NULL,
    updated_at            TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_reservations_slot_state
    ON reservations(state, start_min, end_min);
-- 站端预约类请求的幂等记录：(操作, 请求号) 为主键，同号同参重放原结果，
-- 同号异参拒绝；业务失败也落记录，使同号重试得到原办理结论。
CREATE TABLE IF NOT EXISTS station_requests (
    op            TEXT NOT NULL,
    request_id    TEXT NOT NULL,
    payload_hash  TEXT NOT NULL,
    status        TEXT NOT NULL,              -- OK / FAILED
    http_status   INTEGER NOT NULL DEFAULT 200,
    response_json TEXT,
    error_code    TEXT,
    error_message TEXT,
    details_json  TEXT,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    PRIMARY KEY (op, request_id)
);

-- 可追溯电镜结果包（站端域）：校准、结果版本与追加式审计。
-- 全部只依赖本站 SQLite：运营端断联时站端仍可登记/确认/撤回。
CREATE TABLE IF NOT EXISTS calibrations (
    calibration_id TEXT PRIMARY KEY,
    state          TEXT NOT NULL CHECK (state IN ('PENDING','CONFIRMED','WITHDRAWN')),
    note           TEXT NOT NULL DEFAULT '',
    created_at     TEXT NOT NULL,
    confirmed_at   TEXT,
    withdrawn_at   TEXT
);
-- 一个结果版本固定一份小型 JSON 内容和一个本站校准编号；内容登记后不可替换，
-- 更正只能以新版本登记。撤回为永久终态。
CREATE TABLE IF NOT EXISTS results (
    experiment_id  TEXT NOT NULL,
    version        TEXT NOT NULL,
    content_json   TEXT NOT NULL,
    calibration_id TEXT NOT NULL,
    state          TEXT NOT NULL CHECK (state IN ('REGISTERED','WITHDRAWN')),
    created_at     TEXT NOT NULL,
    withdrawn_at   TEXT,
    PRIMARY KEY (experiment_id, version),
    FOREIGN KEY (experiment_id) REFERENCES experiments(experiment_id),
    FOREIGN KEY (calibration_id) REFERENCES calibrations(calibration_id)
);
CREATE INDEX IF NOT EXISTS idx_results_calibration ON results(calibration_id);
-- 追加式审计：结果包的每一次登记/确认/撤回都可追溯
CREATE TABLE IF NOT EXISTS result_audit (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    ts          TEXT NOT NULL,
    action      TEXT NOT NULL,
    ref_type    TEXT NOT NULL,               -- calibration / result
    ref_id      TEXT NOT NULL,
    detail      TEXT NOT NULL DEFAULT '',
    payload_json TEXT
);
"""

# 站端流水 kind（对账单的因果核对以它为准，而不是 HTTP 送达顺序/时钟）
J_SEED = "seed"
J_EXPERIMENT = "experiment"
J_COMMIT = "commit"
J_RELEASE = "release"
J_RELEASE_FENCE = "release_fence"
J_SETTLE = "settle"
J_POST_IN = "post_in"
# 预约域事件（order_id 恒为 NULL，不参与调拨因果核对；核销仍写 J_EXPERIMENT）
J_RES_BOOKED = "reservation_booked"
J_RES_HOLD = "reservation_hold"
J_RES_CONFIRMED = "reservation_confirmed"
J_RES_SURRENDER = "reservation_surrender"
J_RES_RELEASED = "reservation_released"

JOURNAL_KINDS = {J_SEED, J_EXPERIMENT, J_COMMIT, J_RELEASE, J_RELEASE_FENCE,
                 J_SETTLE, J_POST_IN, J_RES_BOOKED, J_RES_HOLD, J_RES_CONFIRMED,
                 J_RES_SURRENDER, J_RES_RELEASED}

# 站端预约操作名（station_requests.op 取值）
OP_CREATE = "reservation_create"
OP_HOLD = "reservation_hold"
OP_ACTIVATE = "reservation_activate"
OP_SURRENDER = "reservation_surrender"
OP_RELEASE_HOLD = "reservation_release_hold"
OP_VERIFY = "reservation_verify"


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
        self._migrate()
        self._seed_account(initial_minutes)

    def _migrate(self) -> None:
        """兼容已有台账：按当前表结构补列，并把既有记录补进流水（不生成启用前的对账单）。"""
        with self._lock:
            cols = {r["name"] for r in self._conn.execute("PRAGMA table_info(account)")}
            if "seeded_at" not in cols:
                self._conn.execute("ALTER TABLE account ADD COLUMN seeded_at TEXT")
            cols = {r["name"] for r in self._conn.execute("PRAGMA table_info(station_orders)")}
            if "posted_ledger_id" not in cols:
                self._conn.execute("ALTER TABLE station_orders ADD COLUMN posted_ledger_id INTEGER")
            if self._conn.execute("SELECT COUNT(*) AS n FROM station_journal").fetchone()["n"]:
                return  # 已启用过对账流水，无需回填
            self._backfill_journal()

    def _backfill_journal(self) -> None:
        """为启用功能前已存在的账目/未结订单补流水，使它们进入首个对账单。"""
        # 初始额度：以账户创建时间（无则用最早流水/空）作为“播种”记录
        acc = self._conn.execute(
            "SELECT * FROM account WHERE station_id=?", (self.station_id,)
        ).fetchone()
        if acc is None:
            return
        seeded_at = acc["seeded_at"]
        if not seeded_at:
            first = self._conn.execute("SELECT MIN(ts) AS ts FROM ledger").fetchone()["ts"]
            seeded_at = first or utc_now_iso()
            self._conn.execute("UPDATE account SET seeded_at=? WHERE station_id=?",
                               (seeded_at, self.station_id))
        self._conn.execute(
            "INSERT INTO station_journal(ts, kind, order_id, phase, amount, causal_id, note)"
            " VALUES (?, 'seed', NULL, NULL, ?, 0, ?)",
            (seeded_at, acc["initial_minutes"], "账户初始额度（对账启用前已存在）"),
        )
        # 已登记实验
        for r in self._conn.execute(
            "SELECT experiment_id, minutes, created_at FROM experiments ORDER BY rowid"
        ).fetchall():
            self._conn.execute(
                "INSERT INTO station_journal(ts, kind, order_id, phase, amount, causal_id, note)"
                " VALUES (?, ?, NULL, NULL, ?, 0, ?)",
                (r["created_at"], J_EXPERIMENT, r["minutes"], "启用前已登记的本地实验"),
            )
        # 未结/已结订单：按站端已有状态补各阶段记录
        for r in self._conn.execute("SELECT * FROM station_orders ORDER BY created_at").fetchall():
            oid, amount = r["order_id"], r["amount"]
            ts = r["created_at"]
            if r["direction"] == "out":
                if r["out_state"] in ("committed", "settled"):
                    lid = self._conn.execute(
                        "INSERT INTO ledger(ts, kind, ref, delta_available, delta_committed, note)"
                        " VALUES (?, ?, ?, 0, 0, '启用前已存在的承诺（历史补流）')",
                        (ts, J_COMMIT, oid),
                    ).lastrowid
                    cid = self._conn.execute(
                        "INSERT INTO station_journal(ts, kind, order_id, phase, amount,"
                        " ledger_id, causal_id, note) VALUES (?, ?, ?, 'commit', ?, ?, 0, ?)",
                        (ts, J_COMMIT, oid, amount, lid, "启用前已存在的净转出承诺"),
                    ).lastrowid
                    if r["out_state"] == "settled":
                        lid2 = self._conn.execute(
                            "INSERT INTO ledger(ts, kind, ref, delta_available, delta_committed, note)"
                            " VALUES (?, ?, ?, 0, 0, '启用前已存在的结算（历史补流）')",
                            (ts, J_SETTLE, oid),
                        ).lastrowid
                        self._conn.execute(
                            "INSERT INTO station_journal(ts, kind, order_id, phase, amount,"
                            " ledger_id, causal_id, note)"
                            " VALUES (?, ?, ?, 'settle', ?, ?, ?, '启用前已存在的源端结算')",
                            (ts, J_SETTLE, oid, amount, lid2, cid),
                        )
                elif r["out_state"] == "released":
                    self._conn.execute(
                        "INSERT INTO station_journal(ts, kind, order_id, phase, amount,"
                        " causal_id, note) VALUES (?, ?, ?, 'release', ?, 0, ?)",
                        (r["updated_at"], J_RELEASE, oid, amount,
                         "启用前已收回/已落栅栏的承诺"),
                    )
            elif r["direction"] == "in" and r["in_state"] == "posted":
                lid = self._conn.execute(
                    "INSERT INTO ledger(ts, kind, ref, delta_available, note)"
                    " VALUES (?, ?, ?, 0, '启用前已入账的净转入（历史补流）')",
                    (ts, J_POST_IN, oid),
                ).lastrowid
                self._conn.execute(
                    "INSERT INTO station_journal(ts, kind, order_id, phase, amount,"
                    " ledger_id, causal_id, note) VALUES (?, ?, ?, 'post_in', ?, ?, 0, ?)",
                    (ts, J_POST_IN, oid, amount, lid, "启用前已入账的净转入"),
                )
                self._conn.execute(
                    "UPDATE station_orders SET posted_ledger_id=? WHERE order_id=? AND station_id=?",
                    (lid, oid, self.station_id),
                )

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
                    ts = utc_now_iso()
                    self._conn.execute(
                        "INSERT INTO account(station_id, initial_minutes, available, seeded_at)"
                        " VALUES (?,?,?,?)",
                        (self.station_id, initial_minutes, initial_minutes, ts),
                    )
                    self._journal(ts, J_SEED, None, None, initial_minutes, None, 0,
                                  "账户初始额度")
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
                d_avail: int = 0, d_commit: int = 0, d_reg: int = 0, note: str = "") -> int:
        cur = self._conn.execute(
            "INSERT INTO ledger(ts, kind, ref, delta_available, delta_committed, delta_registered, note)"
            " VALUES (?,?,?,?,?,?,?)",
            (ts, kind, ref, d_avail, d_commit, d_reg, note),
        )
        return int(cur.lastrowid)

    def _journal(self, ts: str, kind: str, order_id: Optional[str],
                 phase: Optional[str], amount: int, ledger_id: Optional[int],
                 causal_id: int = 0, note: str = "") -> int:
        cur = self._conn.execute(
            "INSERT INTO station_journal(ts, kind, order_id, phase, amount, ledger_id,"
            " causal_id, note) VALUES (?,?,?,?,?,?,?,?)",
            (ts, kind, order_id, phase, amount, ledger_id, causal_id, note),
        )
        return int(cur.lastrowid)

    def _latest_journal_id(self, order_id: str, phase: str) -> int:
        row = self._conn.execute(
            "SELECT MAX(id) AS id FROM station_journal WHERE order_id=? AND phase=?",
            (order_id, phase),
        ).fetchone()
        return int(row["id"] or 0)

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
                self._journal(ts, J_EXPERIMENT, None, None, minutes, None, 0,
                              f"本地实验 {experiment_id} 登记成功")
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
                self._journal(ts, J_COMMIT, order_id, PHASE_COMMIT, amount, None, 0,
                              "本地承诺实际落库")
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
                    causal = self._latest_journal_id(order_id, PHASE_COMMIT)
                    self._journal(ts, J_RELEASE, order_id, PHASE_RELEASE, amount, None,
                                  causal, "本地收回承诺实际落库")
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
                self._journal(ts, J_RELEASE_FENCE, order_id, PHASE_RELEASE, amount, None, 0,
                              "本站无承诺记录，收回先到并落栅栏")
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
                causal = self._latest_journal_id(order_id, PHASE_COMMIT)
                self._journal(ts, J_SETTLE, order_id, PHASE_SETTLE, amount, None,
                              causal, "运营决定已获准，源端结算实际落库")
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
                lid = self._ledger(ts, "post_in", order_id, d_avail=amount,
                                   note="整单获准兑现，净转入机时入账（可立即使用）")
                self._conn.execute(
                    "UPDATE station_orders SET posted_ledger_id=? WHERE order_id=? AND station_id=?",
                    (lid, order_id, self.station_id),
                )
                self._journal(ts, J_POST_IN, order_id, PHASE_POST, amount, lid, 0,
                              "本地净转入实际入账")
                self._conn.execute("COMMIT")
                return {"order_id": order_id, "state": "posted", "duplicate": False,
                        "posted_minutes": amount, **self._account_view()}
            except BaseException:
                self._safe_rollback()
                raise

    # ---------- 对账：确认一段已发生的本地记账范围（checkpoint） ----------
    def _journal_rows(self, since_id: int, cover_id: int) -> List[sqlite3.Row]:
        return self._conn.execute(
            "SELECT * FROM station_journal WHERE id > ? AND id <= ? ORDER BY id",
            (since_id, cover_id),
        ).fetchall()

    def _journal_summary(self, rows: List[sqlite3.Row]) -> Dict[str, int]:
        s = {"seed": 0, "registered": 0, "posted_in": 0, "committed": 0,
             "transferred_out": 0, "released": 0, "fence": 0}
        for r in rows:
            k, amount = r["kind"], int(r["amount"])
            if k == J_SEED:
                s["seed"] += amount
            elif k == J_EXPERIMENT:
                s["registered"] += amount
            elif k == J_POST_IN:
                s["posted_in"] += amount
            elif k == J_COMMIT:
                s["committed"] += amount
            elif k == J_SETTLE:
                s["committed"] -= amount
                s["transferred_out"] += amount
            elif k == J_RELEASE:
                s["committed"] -= amount
                s["released"] += amount
            elif k == J_RELEASE_FENCE:
                s["fence"] += amount
        return s

    def _latest_journal_id_locked(self) -> int:
        row = self._conn.execute("SELECT MAX(id) AS id FROM station_journal").fetchone()
        return int(row["id"] or 0)

    def latest_journal_id(self) -> int:
        with self._lock:
            return self._latest_journal_id_locked()

    def _row_view(self, r: sqlite3.Row) -> Dict[str, Any]:
        return {"seq": int(r["id"]), "kind": r["kind"], "ts": r["ts"],
                "order_id": r["order_id"], "phase": r["phase"],
                "amount": int(r["amount"]), "ledger_id": r["ledger_id"],
                "causal_seq": int(r["causal_id"]), "note": r["note"]}

    def _order_stages_at(self, covered: int) -> Dict[str, Dict[str, Any]]:
        """截至 covered 的逐单调拨阶段位置（与账户投影同一时点，含更早历史）。

        只报告 <= covered 的记录，因此对账单不会把覆盖之后才发生的入账/结算
        误当成覆盖时点已存在的结果。
        """
        rows = self._conn.execute(
            "SELECT order_id, phase, MAX(id) AS seq, SUM(amount) AS amount,"
            " MAX(ledger_id) AS ledger_id FROM station_journal"
            " WHERE id <= ? AND order_id IS NOT NULL AND phase IS NOT NULL"
            " GROUP BY order_id, phase", (covered,),
        ).fetchall()
        out: Dict[str, Dict[str, Any]] = {}
        for r in rows:
            out.setdefault(r["order_id"], {})[r["phase"]] = {
                "seq": int(r["seq"]), "amount": int(r["amount"]),
                "ledger_id": r["ledger_id"],
            }
        return out

    def checkpoint(self, checkpoint_id: str, since: Optional[int] = None) -> Dict[str, Any]:
        """报告 (since, 本地尾部] 这段连续历史，并给出可供对账选定的安全位置。

        站端不锁定、不暂停写入：它只是把当前本地记录尾部告诉对账方。
        对账方在所有参与方的“安全位置”交互对齐后再选定同一时点（见 reconciliation.py）。
        本站的安全位置 = 尾部中满足本地因果顺序（结果不早于其原因）的最大连续位置。
        本方法幂等、只读，不改变任何账目。
        """
        with self._lock:
            latest = self._latest_journal_id_locked()
            start = 0 if since is None else int(since)
            if start < 0:
                raise ApiError(400, "BAD_REQUEST", "since 必须是非负整数")
            if start > latest:
                # 起点比本地历史还新：说明本地历史缺失/被重置，不能假装已覆盖，
                # 否则会静默跳过 (latest, since] 之间的记录。
                raise ApiError(
                    409, "SINCE_BEYOND_LOCAL_HISTORY",
                    f"对账起点 {start} 超过本站本地流水尾 {latest}，拒绝以缺史结果继续",
                    {"since": start, "local_tail": latest})
            rows = self._journal_rows(start, latest)
            safe = min(self._safe_position(rows, start), latest)
            view = self._account_at(safe)
            return {
                "station_id": self.station_id,
                "checkpoint_id": checkpoint_id,
                "since": start,
                "local_tail": latest,
                "safe_position": safe,
                "rows": [self._row_view(r) for r in self._journal_rows(start, safe)],
                "order_stages": self._order_stages_at(safe),
                "account": view,
                "account_is_tail": safe == latest,
            }

    def _safe_position(self, rows: List[sqlite3.Row], since: int = 0) -> int:
        """本地因果允许的最小连续前缀尾：任何记录若其依赖尚未出现，则不能越过它。"""
        by_id = {int(r["id"]): r for r in rows}
        stop = None
        for r in rows:
            rid, kind = int(r["id"]), r["kind"]
            dep: Optional[int] = None
            if kind in (J_RELEASE, J_SETTLE):
                dep = int(r["causal_id"])
            elif kind == J_POST_IN:
                dep = self._post_in_dependency(r["order_id"])
            if dep is not None and dep not in by_id:
                stop = rid if stop is None else min(stop, rid)
        if stop is not None:
            return max(stop - 1, since)
        return max(int(rows[-1]["id"]) if rows else 0, since)

    def _post_in_dependency(self, order_id: Optional[str]) -> Optional[int]:
        row = self._conn.execute(
            "SELECT id FROM station_journal WHERE order_id=? AND phase=? "
            "ORDER BY id DESC LIMIT 1", (order_id, PHASE_COMMIT),
        ).fetchone()
        return int(row["id"]) if row else None

    def _account_at(self, covered: int) -> Dict[str, Any]:
        """用实时账户减去 covered 之后已发生的增量，得到覆盖时点的账户投影。

        覆盖之后若有记录继续发生（对账进行中照常登记/调拨），投影仍然准确；
        因此无需暂停写入或等台账静默。
        """
        revert = self._journal_summary(
            self._journal_rows(covered, self._latest_journal_id_locked()))
        live = self._account_dict_locked()
        view = {
            "initial_minutes": live["initial_minutes"],
            "available_minutes": live["available"] + revert["registered"]
            - revert["posted_in"] + revert["committed"] + revert["transferred_out"],
            "committed_minutes": live["committed"] - revert["committed"],
            "registered_minutes": live["registered"] - revert["registered"],
            "transferred_out_minutes": live["transferred_out"] - revert["transferred_out"],
            "posted_in_minutes": live["posted_in"] - revert["posted_in"],
        }
        view["projection_reconciles"] = (
            view["available_minutes"] + view["committed_minutes"]
            + view["registered_minutes"] + view["transferred_out_minutes"]
            == view["initial_minutes"] + view["posted_in_minutes"])
        return view

    # ================= 电镜预约 / 跨站改签站端动作 =================
    # 所有预约写操作都在 self._lock 串行化的 BEGIN IMMEDIATE 事务内完成，
    # 因此“时段重叠检查→插入”“确认凭据校验→状态翻转→扣账→实验登记”
    # 在多线程并发与进程内重入下都是原子的；SQLite 写锁同时兜底跨进程。

    def _req_record_locked(self, op: str, request_id: str) -> Optional[sqlite3.Row]:
        return self._conn.execute(
            "SELECT * FROM station_requests WHERE op=? AND request_id=?",
            (op, request_id)).fetchone()

    @staticmethod
    def _replay_request(rec: sqlite3.Row) -> Tuple[int, Dict[str, Any]]:
        """重放已受理请求的原办理结果（成功返回原响应；失败抛原业务错误）。"""
        if rec["status"] == "OK":
            body = json.loads(rec["response_json"] or "{}")
            body["duplicate"] = True
            return 200, body
        raise ApiError(
            int(rec["http_status"] or 409),
            rec["error_code"] or "REQUEST_FAILED",
            rec["error_message"] or "该请求此前已失败",
            json.loads(rec["details_json"] or "{}"))

    def _save_request_ok_locked(self, op: str, request_id: str, ph: str,
                                http_status: int, body: Dict[str, Any]) -> None:
        self._conn.execute(
            "INSERT INTO station_requests(op, request_id, payload_hash, status,"
            " http_status, response_json, created_at, updated_at)"
            " VALUES (?,?,?,'OK',?,?,?,?)",
            (op, request_id, ph, http_status,
             json.dumps(body, ensure_ascii=False), utc_now_iso(), utc_now_iso()))

    def _record_request_failure(self, op: str, request_id: str, ph: str,
                                e: ApiError) -> None:
        """业务失败结论持久化（独立事务），使同号重试得到同一失败。"""
        ts = utc_now_iso()
        try:
            self._conn.execute("BEGIN IMMEDIATE")
            self._conn.execute(
                "INSERT OR IGNORE INTO station_requests(op, request_id, payload_hash,"
                " status, http_status, error_code, error_message, details_json,"
                " created_at, updated_at) VALUES (?,?,?,'FAILED',?,?,?,?,?,?)",
                (op, request_id, ph, e.status, e.code, e.message,
                 json.dumps(e.details, ensure_ascii=False), ts, ts))
            self._conn.execute("COMMIT")
        except sqlite3.Error:
            self._safe_rollback()

    def _check_request_hash_locked(self, rec: sqlite3.Row, ph: str) -> None:
        if rec["payload_hash"] != ph:
            raise ApiError(
                409, "REQUEST_CONTENT_CONFLICT",
                f"请求号 {rec['request_id']} 已以不同参数受理：同号重试必须内容一致，"
                "同号异参一律拒绝",
                {"op": rec["op"], "request_id": rec["request_id"]})

    def reservation_view(self, r: sqlite3.Row) -> Dict[str, Any]:
        confirmation = None
        if r["state"] == RS_BOOKED and r["active_token"]:
            confirmation = {"version": int(r["confirmation_seq"]),
                            "token": r["active_token"]}
        verification = None
        if r["state"] == RS_VERIFIED:
            verification = {"experiment_id": r["experiment_id"],
                            "minutes": r["verify_minutes"],
                            "verified_at": r["verified_at"],
                            "request_id": r["verify_request_id"]}
        return {
            "reservation_id": r["reservation_id"],
            "station_id": r["station_id"],
            "slot": {"start_min": r["start_min"], "end_min": r["end_min"],
                     "duration_min": r["duration_min"], "tz": r["tz_label"]},
            "state": r["state"],
            "confirmation_seq": int(r["confirmation_seq"]),
            "confirmation": confirmation,
            "verification": verification,
            "request_ids": {
                "create": r["create_request_id"], "hold": r["hold_request_id"],
                "activate": r["activate_request_id"], "surrender": r["surrender_request_id"],
                "release_hold": r["release_request_id"], "verify": r["verify_request_id"],
            },
            "created_at": r["created_at"], "updated_at": r["updated_at"],
            "surrendered_at": r["surrendered_at"], "released_at": r["released_at"],
        }

    def get_reservation(self, reservation_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM reservations WHERE reservation_id=?", (reservation_id,)
            ).fetchone()
            return self.reservation_view(row) if row else None

    def list_reservations(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM reservations WHERE station_id=? "
                "ORDER BY start_min, created_at, reservation_id", (self.station_id,)
            ).fetchall()
            return [self.reservation_view(r) for r in rows]

    def _find_conflict_locked(self, start_min: int, end_min: int,
                              exclude_rid: Optional[str] = None) -> Optional[sqlite3.Row]:
        """在占用状态（BOOKED/HOLDING/VERIFIED）中找半开区间重叠的预约。"""
        sql = ("SELECT * FROM reservations WHERE state IN (?,?,?) "
               "AND start_min < ? AND ? < end_min")
        params: List[Any] = [RS_BOOKED, RS_HOLDING, RS_VERIFIED, end_min, start_min]
        if exclude_rid:
            sql += " AND reservation_id != ?"
            params.append(exclude_rid)
        sql += " ORDER BY start_min"
        return self._conn.execute(sql, params).fetchone()

    @staticmethod
    def _slot_conflict_error(row: sqlite3.Row, start_min: int, end_min: int) -> ApiError:
        return ApiError(
            409, "SLOT_CONFLICT",
            f"本站时段 [{start_min}, {end_min}) 与预约 {row['reservation_id']} "
            f"（状态 {row['state']}，时段 [{row['start_min']}, {row['end_min']})）冲突",
            {"station_id": row["station_id"],
             "requested": {"start_min": start_min, "end_min": end_min},
             "conflicting_reservation_id": row["reservation_id"],
             "conflicting_state": row["state"],
             "conflicting_slot": {"start_min": row["start_min"],
                                  "end_min": row["end_min"]}})

    def _fresh_reservation_locked(self, rid: str) -> sqlite3.Row:
        row = self._conn.execute(
            "SELECT * FROM reservations WHERE reservation_id=?", (rid,)).fetchone()
        assert row is not None
        return row

    # ---------- 建约（运营员受理预约后在本站落正式预约与首版确认） ----------
    def create_reservation(self, request_id: str, reservation_id: str,
                          start_min: int, end_min: int,
                          tz_label: str = "") -> Tuple[int, Dict[str, Any]]:
        payload = {"op": OP_CREATE, "request_id": request_id,
                   "reservation_id": reservation_id,
                   "start_min": start_min, "end_min": end_min, "tz": tz_label}
        ph = canonical_hash(payload)
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                rec = self._req_record_locked(OP_CREATE, request_id)
                if rec is not None:
                    self._check_request_hash_locked(rec, ph)
                    self._conn.execute("COMMIT")
                    return self._replay_request(rec)
                if self._conn.execute(
                        "SELECT 1 FROM reservations WHERE reservation_id=?",
                        (reservation_id,)).fetchone() is not None:
                    raise ApiError(409, "RESERVATION_ID_ALREADY_AT_STATION",
                                   f"预约号 {reservation_id} 已存在于本站")
                conflict = self._find_conflict_locked(start_min, end_min)
                if conflict is not None:
                    raise self._slot_conflict_error(conflict, start_min, end_min)
                ts = utc_now_iso()
                token = new_confirmation_token()
                duration = end_min - start_min
                self._conn.execute(
                    "INSERT INTO reservations(reservation_id, station_id, start_min,"
                    " end_min, duration_min, tz_label, state, confirmation_seq,"
                    " active_token, create_request_id, created_at, updated_at)"
                    " VALUES (?,?,?,?,?,?,?,1,?,?,?,?)",
                    (reservation_id, self.station_id, start_min, end_min, duration,
                     tz_label, RS_BOOKED, token, request_id, ts, ts))
                self._journal(ts, J_RES_BOOKED, None, None, duration, None, 0,
                              f"预约 {reservation_id} 本站建约，签发确认版本 1")
                view = self.reservation_view(self._fresh_reservation_locked(reservation_id))
                view["confirmation"]["issued_at"] = ts  # type: ignore[index]
                body = {"duplicate": False, "request_id": request_id, **view}
                self._save_request_ok_locked(OP_CREATE, request_id, ph, 201, body)
                self._conn.execute("COMMIT")
                return 201, body
            except ApiError as e:
                self._safe_rollback()
                self._record_request_failure(OP_CREATE, request_id, ph, e)
                raise
            except BaseException:
                self._safe_rollback()
                raise

    # ---------- 改签目标锁定（HOLDING 也占用时段日历） ----------
    def hold_reservation(self, request_id: str, reservation_id: str,
                         start_min: int, end_min: int,
                         tz_label: str = "") -> Tuple[int, Dict[str, Any]]:
        payload = {"op": OP_HOLD, "request_id": request_id,
                   "reservation_id": reservation_id,
                   "start_min": start_min, "end_min": end_min, "tz": tz_label}
        ph = canonical_hash(payload)
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                rec = self._req_record_locked(OP_HOLD, request_id)
                if rec is not None:
                    self._check_request_hash_locked(rec, ph)
                    self._conn.execute("COMMIT")
                    return self._replay_request(rec)
                duration = end_min - start_min
                ts = utc_now_iso()
                row = self._conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id=?",
                    (reservation_id,)).fetchone()
                if row is None:
                    conflict = self._find_conflict_locked(start_min, end_min)
                    if conflict is not None:
                        raise self._slot_conflict_error(conflict, start_min, end_min)
                    self._conn.execute(
                        "INSERT INTO reservations(reservation_id, station_id, start_min,"
                        " end_min, duration_min, tz_label, state, confirmation_seq,"
                        " active_token, hold_request_id, created_at, updated_at)"
                        " VALUES (?,?,?,?,?,?,?,0,NULL,?,?,?)",
                        (reservation_id, self.station_id, start_min, end_min, duration,
                         tz_label, RS_HOLDING, request_id, ts, ts))
                    self._journal(ts, J_RES_HOLD, None, None, duration, None, 0,
                                  f"改签 {request_id}：目标站锁定时段 [{start_min},{end_min})")
                    status = 201
                else:
                    if row["state"] == RS_VERIFIED:
                        raise ApiError(
                            409, "RESERVATION_ALREADY_VERIFIED",
                            f"预约 {reservation_id} 在本站已核销，不能作为改签目标",
                            {"reservation_id": reservation_id,
                             "experiment_id": row["experiment_id"]})
                    if row["state"] == RS_BOOKED:
                        raise ApiError(
                            409, "RESERVATION_ALREADY_ACTIVE",
                            f"预约 {reservation_id} 当前有效确认就在本站，不能重复锁定",
                            {"reservation_id": reservation_id, "state": RS_BOOKED})
                    if row["state"] == RS_HOLDING and row["hold_request_id"] != request_id:
                        raise ApiError(
                            409, "RESERVATION_STATE_CONFLICT",
                            f"预约 {reservation_id} 在本站已被另一改签请求锁定",
                            {"reservation_id": reservation_id,
                             "existing_request_id": row["hold_request_id"]})
                    if row["state"] in (RS_SURRENDERED, RS_RELEASED):
                        # 该预约曾在本站生活过（如“改回原站”）：复用墓碑行重新锁定
                        conflict = self._find_conflict_locked(
                            start_min, end_min, exclude_rid=reservation_id)
                        if conflict is not None:
                            raise self._slot_conflict_error(conflict, start_min, end_min)
                        self._conn.execute(
                            "UPDATE reservations SET start_min=?, end_min=?, duration_min=?,"
                            " tz_label=?, state=?, confirmation_seq=0, active_token=NULL,"
                            " hold_request_id=?, updated_at=? WHERE reservation_id=?",
                            (start_min, end_min, duration, tz_label, RS_HOLDING,
                             request_id, ts, reservation_id))
                        self._journal(ts, J_RES_HOLD, None, None, duration, None, 0,
                                      f"改签 {request_id}：复用本站历史预约行重新锁定时段")
                    else:  # HOLDING 且同请求号（业务幂等兜底）
                        ts = row["updated_at"]
                    status = 200 if row["state"] == RS_HOLDING and \
                        row["hold_request_id"] == request_id else 201
                view = self.reservation_view(self._fresh_reservation_locked(reservation_id))
                body = {"duplicate": status == 200, "held": True,
                        "request_id": request_id, **view}
                self._save_request_ok_locked(OP_HOLD, request_id, ph, status, body)
                self._conn.execute("COMMIT")
                return status, body
            except ApiError as e:
                self._safe_rollback()
                self._record_request_failure(OP_HOLD, request_id, ph, e)
                raise
            except BaseException:
                self._safe_rollback()
                raise

    # ---------- 目标锁定激活：签发该轮唯一新确认（重试返回同一凭据） ----------
    def activate_reservation(self, request_id: str, reservation_id: str,
                             confirmation_seq: int) -> Tuple[int, Dict[str, Any]]:
        if isinstance(confirmation_seq, bool) or not isinstance(confirmation_seq, int) \
                or confirmation_seq <= 0:
            raise ApiError(400, "BAD_REQUEST", "confirmation_seq 必须是正整数")
        payload = {"op": OP_ACTIVATE, "request_id": request_id,
                   "reservation_id": reservation_id, "confirmation_seq": confirmation_seq}
        ph = canonical_hash(payload)
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                rec = self._req_record_locked(OP_ACTIVATE, request_id)
                if rec is not None:
                    self._check_request_hash_locked(rec, ph)
                    self._conn.execute("COMMIT")
                    return self._replay_request(rec)
                row = self._fresh_reservation_locked(reservation_id)
                if row["state"] == RS_BOOKED and row["activate_request_id"] == request_id:
                    view = self.reservation_view(row)
                    body = {"duplicate": True, "request_id": request_id, **view}
                    self._save_request_ok_locked(OP_ACTIVATE, request_id, ph, 200, body)
                    self._conn.execute("COMMIT")
                    return 200, body
                if row["state"] != RS_HOLDING or row["hold_request_id"] != request_id:
                    raise ApiError(
                        409, "HOLD_NOT_ACTIVATABLE",
                        f"预约 {reservation_id} 在本站不是改签 {request_id} 锁定的 HOLDING 状态"
                        f"（state={row['state']}, hold={row['hold_request_id']}）",
                        {"reservation_id": reservation_id, "state": row["state"]})
                ts = utc_now_iso()
                token = new_confirmation_token()
                self._conn.execute(
                    "UPDATE reservations SET state=?, active_token=?, confirmation_seq=?,"
                    " activate_request_id=?, updated_at=? WHERE reservation_id=?",
                    (RS_BOOKED, token, confirmation_seq, request_id, ts, reservation_id))
                self._journal(ts, J_RES_CONFIRMED, None, None, int(row["duration_min"]),
                              None, 0,
                              f"改签 {request_id} 目标站签发新确认版本 {confirmation_seq}")
                view = self.reservation_view(self._fresh_reservation_locked(reservation_id))
                view["confirmation"]["issued_at"] = ts  # type: ignore[index]
                body = {"duplicate": False, "request_id": request_id, **view}
                self._save_request_ok_locked(OP_ACTIVATE, request_id, ph, 200, body)
                self._conn.execute("COMMIT")
                return 200, body
            except ApiError as e:
                self._safe_rollback()
                self._record_request_failure(OP_ACTIVATE, request_id, ph, e)
                raise
            except BaseException:
                self._safe_rollback()
                raise

    # ---------- 原站交出核销资格（与核销竞态的关键栅栏） ----------
    def surrender_reservation(self, request_id: str, reservation_id: str,
                              confirmation: str) -> Tuple[int, Dict[str, Any]]:
        payload = {"op": OP_SURRENDER, "request_id": request_id,
                   "reservation_id": reservation_id, "confirmation": confirmation}
        ph = canonical_hash(payload)
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                rec = self._req_record_locked(OP_SURRENDER, request_id)
                if rec is not None:
                    self._check_request_hash_locked(rec, ph)
                    self._conn.execute("COMMIT")
                    return self._replay_request(rec)
                row = self._conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id=?",
                    (reservation_id,)).fetchone()
                if row is None:
                    raise ApiError(404, "RESERVATION_NOT_AT_STATION",
                                   f"本站没有预约 {reservation_id} 的记录")
                if row["state"] == RS_VERIFIED:
                    # 核销先成功：改签必须失败，目标锁定由运营员释放
                    raise ApiError(
                        409, "RESERVATION_ALREADY_VERIFIED",
                        f"预约 {reservation_id} 已在本站核销（实验编号 "
                        f"{row['experiment_id']}），核销先于资格交出",
                        {"reservation_id": reservation_id,
                         "experiment_id": row["experiment_id"],
                         "verified_at": row["verified_at"],
                         "minutes": row["verify_minutes"]})
                if row["state"] == RS_SURRENDERED:
                    if row["surrender_request_id"] == request_id:
                        view = self.reservation_view(row)
                        body = {"duplicate": True, "surrendered": True,
                                "old_confirmation_revoked": True,
                                "request_id": request_id, **view}
                        self._save_request_ok_locked(OP_SURRENDER, request_id, ph, 200, body)
                        self._conn.execute("COMMIT")
                        return 200, body
                    raise ApiError(
                        409, "RESERVATION_ALREADY_SURRENDERED",
                        f"预约 {reservation_id} 已由另一改签请求交出资格",
                        {"reservation_id": reservation_id,
                         "existing_request_id": row["surrender_request_id"]})
                if row["state"] != RS_BOOKED:
                    raise ApiError(
                        409, "RESERVATION_STATE_CONFLICT",
                        f"预约 {reservation_id} 当前状态 {row['state']}，不能交出资格")
                active = row["active_token"]
                if not active or not hmac.compare_digest(active, confirmation or ""):
                    raise ApiError(
                        409, "CONFIRMATION_INVALID",
                        "改签指定的当前确认与本站有效确认不一致，原预约状态保持不变",
                        {"reservation_id": reservation_id})
                ts = utc_now_iso()
                self._conn.execute(
                    "UPDATE reservations SET state=?, active_token=NULL,"
                    " surrender_request_id=?, surrendered_at=?, updated_at=?"
                    " WHERE reservation_id=?",
                    (RS_SURRENDERED, request_id, ts, ts, reservation_id))
                self._journal(ts, J_RES_SURRENDER, None, None, int(row["duration_min"]),
                              None, 0,
                              f"改签 {request_id}：原站交出核销资格，旧凭据即刻失效，"
                              "原时段释放可重新预约")
                view = self.reservation_view(self._fresh_reservation_locked(reservation_id))
                body = {"duplicate": False, "surrendered": True,
                        "old_confirmation_revoked": True,
                        "request_id": request_id, **view}
                self._save_request_ok_locked(OP_SURRENDER, request_id, ph, 200, body)
                self._conn.execute("COMMIT")
                return 200, body
            except ApiError as e:
                self._safe_rollback()
                self._record_request_failure(OP_SURRENDER, request_id, ph, e)
                raise
            except BaseException:
                self._safe_rollback()
                raise

    # ---------- 改签失败补偿：释放目标时段锁定 ----------
    def release_hold(self, request_id: str, reservation_id: str) -> Tuple[int, Dict[str, Any]]:
        payload = {"op": OP_RELEASE_HOLD, "request_id": request_id,
                   "reservation_id": reservation_id}
        ph = canonical_hash(payload)
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                rec = self._req_record_locked(OP_RELEASE_HOLD, request_id)
                if rec is not None:
                    self._check_request_hash_locked(rec, ph)
                    self._conn.execute("COMMIT")
                    return self._replay_request(rec)
                row = self._conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id=?",
                    (reservation_id,)).fetchone()
                ts = utc_now_iso()
                if row is None:
                    body = {"reservation_id": reservation_id, "station_id": self.station_id,
                            "state": RS_RELEASED, "released": True, "duplicate": False,
                            "no_record": True, "request_id": request_id}
                    self._save_request_ok_locked(OP_RELEASE_HOLD, request_id, ph, 200, body)
                    self._conn.execute("COMMIT")
                    return 200, body
                if row["state"] == RS_BOOKED:
                    raise ApiError(
                        409, "RESERVATION_ALREADY_CONFIRMED",
                        f"预约 {reservation_id} 的目标锁定已激活为有效确认，不得释放")
                if row["state"] == RS_VERIFIED:
                    raise ApiError(
                        409, "RESERVATION_ALREADY_VERIFIED",
                        f"预约 {reservation_id} 已核销，锁定不能释放")
                if row["state"] == RS_RELEASED and row["release_request_id"] == request_id:
                    view = self.reservation_view(row)
                    body = {"duplicate": True, "released": True,
                            "request_id": request_id, **view}
                    self._save_request_ok_locked(OP_RELEASE_HOLD, request_id, ph, 200, body)
                    self._conn.execute("COMMIT")
                    return 200, body
                if row["state"] == RS_HOLDING and row["hold_request_id"] != request_id:
                    raise ApiError(
                        409, "RESERVATION_STATE_CONFLICT",
                        "目标锁定属于另一改签请求，不能由本请求释放",
                        {"existing_request_id": row["hold_request_id"]})
                if row["state"] == RS_HOLDING:
                    self._conn.execute(
                        "UPDATE reservations SET state=?, active_token=NULL,"
                        " release_request_id=?, released_at=?, updated_at=?"
                        " WHERE reservation_id=?",
                        (RS_RELEASED, request_id, ts, ts, reservation_id))
                    self._journal(ts, J_RES_RELEASED, None, None,
                                  int(row["duration_min"]), None, 0,
                                  f"改签 {request_id} 失败补偿：释放目标时段锁定")
                view = self.reservation_view(self._fresh_reservation_locked(reservation_id))
                body = {"duplicate": False, "released": True,
                        "request_id": request_id, **view}
                self._save_request_ok_locked(OP_RELEASE_HOLD, request_id, ph, 200, body)
                self._conn.execute("COMMIT")
                return 200, body
            except ApiError as e:
                self._safe_rollback()
                self._record_request_failure(OP_RELEASE_HOLD, request_id, ph, e)
                raise
            except BaseException:
                self._safe_rollback()
                raise

    # ---------- 站端离线核销：凭据 + 实验编号，原子扣时长并写现有台账 ----------
    def verify_reservation(self, request_id: str, reservation_id: str,
                           confirmation: str, experiment_id: str) -> Tuple[int, Dict[str, Any]]:
        payload = {"op": OP_VERIFY, "request_id": request_id,
                   "reservation_id": reservation_id,
                   "confirmation": confirmation, "experiment_id": experiment_id}
        ph = canonical_hash(payload)
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                rec = self._req_record_locked(OP_VERIFY, request_id)
                if rec is not None:
                    self._check_request_hash_locked(rec, ph)
                    self._conn.execute("COMMIT")
                    return self._replay_request(rec)
                row = self._conn.execute(
                    "SELECT * FROM reservations WHERE reservation_id=?",
                    (reservation_id,)).fetchone()
                if row is None:
                    raise ApiError(404, "RESERVATION_NOT_AT_STATION",
                                   f"本站没有预约 {reservation_id} 的记录，无法核销")
                if row["state"] == RS_VERIFIED:
                    raise ApiError(
                        409, "RESERVATION_ALREADY_VERIFIED",
                        f"预约 {reservation_id} 已成功核销（实验编号 "
                        f"{row['experiment_id']}），同一预约只能核销一次",
                        {"reservation_id": reservation_id,
                         "experiment_id": row["experiment_id"],
                         "verified_at": row["verified_at"],
                         "original_request_id": row["verify_request_id"]})
                if row["state"] != RS_BOOKED:
                    raise ApiError(
                        409, "CONFIRMATION_INVALID",
                        f"预约 {reservation_id} 当前状态为 {row['state']}："
                        "确认凭据已失效（预约可能已改签交出资格），不能核销")
                active = row["active_token"]
                if not active or not hmac.compare_digest(active, confirmation or ""):
                    raise ApiError(
                        409, "CONFIRMATION_INVALID",
                        "核销确认凭据无效：请使用该预约当前有效确认",
                        {"reservation_id": reservation_id})
                # 实验编号唯一：已被任何登记（含正常入口与其他核销）占用即失败，
                # 预约状态与凭据保持不变，值班员可换新实验编号用新请求号重试。
                exp = self._conn.execute(
                    "SELECT minutes FROM experiments WHERE experiment_id=?",
                    (experiment_id,)).fetchone()
                if exp is not None:
                    raise ApiError(
                        409, "EXPERIMENT_ID_CONFLICT",
                        f"实验编号 {experiment_id} 已被其他登记占用"
                        f"（已登记 {exp['minutes']} 分钟），核销失败且预约仍可用",
                        {"experiment_id": experiment_id,
                         "existing_minutes": exp["minutes"]})
                duration = int(row["duration_min"])
                acc = self._account_dict_locked()
                if acc["available"] < duration:
                    raise ApiError(
                        409, "INSUFFICIENT_MINUTES",
                        f"本站可用机时不足：可用 {acc['available']} 分钟，"
                        f"预约 {reservation_id} 时长 {duration} 分钟；核销失败，预约仍可用",
                        {"available_minutes": acc["available"],
                         "required_minutes": duration, "reservation_id": reservation_id})
                ts = utc_now_iso()
                # 与 POST /api/experiments 完全相同的台账写法：experiments 行 +
                # account 扣减 + ledger 流水 + 对账 journal，保证现有台账可查可对账。
                self._conn.execute(
                    "INSERT INTO experiments(experiment_id, minutes, created_at)"
                    " VALUES (?,?,?)", (experiment_id, duration, ts))
                self._conn.execute(
                    "UPDATE account SET available=available-?, registered=registered+?"
                    " WHERE station_id=?", (duration, duration, self.station_id))
                lid = self._ledger(
                    ts, J_EXPERIMENT, experiment_id,
                    d_avail=-duration, d_reg=duration,
                    note=f"预约 {reservation_id} 核销：扣减预约时长 {duration} 分钟"
                         f"（确认版本 {row['confirmation_seq']}）")
                self._journal(ts, J_EXPERIMENT, None, None, duration, lid, 0,
                              f"预约 {reservation_id} 核销产生实验登记 {experiment_id}")
                self._conn.execute(
                    "UPDATE reservations SET state=?, active_token=NULL,"
                    " experiment_id=?, verify_minutes=?, verified_at=?,"
                    " verify_request_id=?, updated_at=? WHERE reservation_id=?",
                    (RS_VERIFIED, experiment_id, duration, ts, request_id, ts,
                     reservation_id))
                view = self.reservation_view(self._fresh_reservation_locked(reservation_id))
                body = {
                    "reservation_id": reservation_id,
                    "station_id": self.station_id,
                    "state": RS_VERIFIED,
                    "experiment_id": experiment_id,
                    "minutes": duration,
                    "verified_at": ts,
                    "duplicate": False,
                    "request_id": request_id,
                    **self._account_view(),
                    "reservation": view,
                }
                self._save_request_ok_locked(OP_VERIFY, request_id, ph, 201, body)
                self._conn.execute("COMMIT")
                return 201, body
            except ApiError as e:
                self._safe_rollback()
                self._record_request_failure(OP_VERIFY, request_id, ph, e)
                raise
            except BaseException:
                self._safe_rollback()
                raise

    # ================= 可追溯电镜结果包：校准 / 结果版本 =================
    # 校准与结果都由本站管理，所有写操作只碰本站 SQLite，运营端断联时照常办理。
    # 撤回是永久终态；结果版本内容一经登记不可替换，更正只能登记新版本。

    AUDIT_CAL_REGISTER = "calibration_registered"
    AUDIT_CAL_CONFIRM = "calibration_confirmed"
    AUDIT_CAL_WITHDRAW = "calibration_withdrawn"
    AUDIT_RESULT_REGISTER = "result_registered"
    AUDIT_RESULT_WITHDRAW = "result_withdrawn"

    def _audit_locked(self, action: str, ref_type: str, ref_id: str,
                      detail: str = "", payload: Any = None) -> None:
        self._conn.execute(
            "INSERT INTO result_audit(ts, action, ref_type, ref_id, detail, payload_json)"
            " VALUES (?,?,?,?,?,?)",
            (utc_now_iso(), action, ref_type, ref_id, detail,
             json.dumps(payload, ensure_ascii=False) if payload is not None else None))

    def _calibration_view(self, row: sqlite3.Row) -> Dict[str, Any]:
        return {"calibration_id": row["calibration_id"], "state": row["state"],
                "note": row["note"], "created_at": row["created_at"],
                "confirmed_at": row["confirmed_at"], "withdrawn_at": row["withdrawn_at"]}

    def register_calibration(self, calibration_id: str, note: str = "") -> Dict[str, Any]:
        """登记校准，初始为待确认 PENDING（同号重试幂等，且不改变既有状态）。"""
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                row = self._conn.execute(
                    "SELECT * FROM calibrations WHERE calibration_id=?",
                    (calibration_id,)).fetchone()
                if row is not None:
                    self._conn.execute("COMMIT")
                    view = self._calibration_view(row)
                    view["duplicate"] = True
                    return view
                ts = utc_now_iso()
                self._conn.execute(
                    "INSERT INTO calibrations(calibration_id, state, note, created_at)"
                    " VALUES (?,?,?,?)", (calibration_id, CAL_PENDING, note, ts))
                self._audit_locked(self.AUDIT_CAL_REGISTER, "calibration",
                                   calibration_id, "校准登记为待确认", {"note": note})
                row = self._conn.execute(
                    "SELECT * FROM calibrations WHERE calibration_id=?",
                    (calibration_id,)).fetchone()
                self._conn.execute("COMMIT")
                view = self._calibration_view(row)
                view["duplicate"] = False
                return view
            except BaseException:
                self._safe_rollback()
                raise

    def confirm_calibration(self, calibration_id: str) -> Dict[str, Any]:
        """确认校准通过。待确认 -> 已确认；重复确认幂等；已撤回的永久不可恢复。"""
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                row = self._conn.execute(
                    "SELECT * FROM calibrations WHERE calibration_id=?",
                    (calibration_id,)).fetchone()
                if row is None:
                    raise ApiError(404, "CALIBRATION_NOT_FOUND",
                                   f"本站没有校准 {calibration_id} 的记录，无法确认",
                                   {"calibration_id": calibration_id})
                if row["state"] == CAL_WITHDRAWN:
                    raise ApiError(
                        409, "CALIBRATION_WITHDRAWN",
                        f"校准 {calibration_id} 已撤回，撤回永久生效，不能再确认",
                        {"calibration_id": calibration_id, "state": CAL_WITHDRAWN})
                duplicate = row["state"] == CAL_CONFIRMED
                if not duplicate:
                    ts = utc_now_iso()
                    self._conn.execute(
                        "UPDATE calibrations SET state=?, confirmed_at=? "
                        "WHERE calibration_id=?", (CAL_CONFIRMED, ts, calibration_id))
                    self._audit_locked(self.AUDIT_CAL_CONFIRM, "calibration",
                                       calibration_id, "校准确认通过")
                row = self._conn.execute(
                    "SELECT * FROM calibrations WHERE calibration_id=?",
                    (calibration_id,)).fetchone()
                self._conn.execute("COMMIT")
                view = self._calibration_view(row)
                view["duplicate"] = duplicate
                return view
            except BaseException:
                self._safe_rollback()
                raise

    def get_calibration(self, calibration_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM calibrations WHERE calibration_id=?",
                (calibration_id,)).fetchone()
            return self._calibration_view(row) if row else None

    def list_calibrations(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM calibrations ORDER BY rowid").fetchall()
            return [self._calibration_view(r) for r in rows]

    def _result_view(self, row: sqlite3.Row) -> Dict[str, Any]:
        return {
            "experiment_id": row["experiment_id"], "version": row["version"],
            "content": json.loads(row["content_json"]),
            "calibration_id": row["calibration_id"], "state": row["state"],
            "created_at": row["created_at"], "withdrawn_at": row["withdrawn_at"],
        }

    def register_result(self, experiment_id: str, version: str,
                        content: Any, calibration_id: str) -> Dict[str, Any]:
        """按本站已登记实验编号 + 版本号登记一份结果。

        - 实验与校准都必须已在本站登记（普通实验登记、预约核销产生的实验均可，
          过去登记的实验也可补录结果）；
        - 同一 (实验, 版本) 只能登记一次，已有版本内容不能被替换，更正用新版本；
        - 登记时不要求校准已确认（可先登记，确认通过后关联结果才有资格发布），
          但校准必须存在。
        """
        # 小型 JSON 内容：HTTP 层已解析，这里再确保可序列化且非二进制等非法类型
        try:
            content_text = json.dumps(content, ensure_ascii=False)
        except (TypeError, ValueError) as e:
            raise ApiError(400, "BAD_REQUEST", f"content 必须是可 JSON 序列化的值：{e}")
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                if self._conn.execute(
                        "SELECT 1 FROM experiments WHERE experiment_id=?",
                        (experiment_id,)).fetchone() is None:
                    raise ApiError(
                        404, "EXPERIMENT_NOT_FOUND",
                        f"本站没有实验 {experiment_id} 的登记，不能为其登记结果；"
                        "请先登记实验（含预约核销产生的实验）",
                        {"experiment_id": experiment_id})
                cal = self._conn.execute(
                    "SELECT * FROM calibrations WHERE calibration_id=?",
                    (calibration_id,)).fetchone()
                if cal is None:
                    raise ApiError(
                        404, "CALIBRATION_NOT_FOUND",
                        f"结果引用的校准 {calibration_id} 在本站不存在，须先登记校准",
                        {"calibration_id": calibration_id})
                existing = self._conn.execute(
                    "SELECT * FROM results WHERE experiment_id=? AND version=?",
                    (experiment_id, version)).fetchone()
                if existing is not None:
                    raise ApiError(
                        409, "RESULT_VERSION_EXISTS",
                        f"实验 {experiment_id} 的版本 {version} 已登记，"
                        "已有版本内容不能被替换；更正结果请登记新版本",
                        {"experiment_id": experiment_id, "version": version,
                         "state": existing["state"]})
                ts = utc_now_iso()
                self._conn.execute(
                    "INSERT INTO results(experiment_id, version, content_json,"
                    " calibration_id, state, created_at) VALUES (?,?,?,?,?,?)",
                    (experiment_id, version, content_text, calibration_id,
                     RESULT_REGISTERED, ts))
                self._audit_locked(
                    self.AUDIT_RESULT_REGISTER, "result",
                    f"{experiment_id}/{version}",
                    f"登记结果版本，关联校准 {calibration_id}",
                    {"experiment_id": experiment_id, "version": version,
                     "calibration_id": calibration_id, "content": content})
                row = self._conn.execute(
                    "SELECT * FROM results WHERE experiment_id=? AND version=?",
                    (experiment_id, version)).fetchone()
                self._conn.execute("COMMIT")
                return self._result_view(row)
            except BaseException:
                self._safe_rollback()
                raise

    def withdraw_result(self, experiment_id: str, version: str) -> Dict[str, Any]:
        """值班员撤回一个结果版本，永久生效；重复撤回执上幂等。"""
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                row = self._conn.execute(
                    "SELECT * FROM results WHERE experiment_id=? AND version=?",
                    (experiment_id, version)).fetchone()
                if row is None:
                    raise ApiError(
                        404, "RESULT_NOT_FOUND",
                        f"本站没有实验 {experiment_id} 版本 {version} 的结果记录",
                        {"experiment_id": experiment_id, "version": version})
                duplicate = row["state"] == RESULT_WITHDRAWN
                if not duplicate:
                    ts = utc_now_iso()
                    self._conn.execute(
                        "UPDATE results SET state=?, withdrawn_at=?"
                        " WHERE experiment_id=? AND version=?",
                        (RESULT_WITHDRAWN, ts, experiment_id, version))
                    self._audit_locked(
                        self.AUDIT_RESULT_WITHDRAW, "result",
                        f"{experiment_id}/{version}",
                        f"值班员撤回结果版本（关联校准 {row['calibration_id']}）")
                row = self._conn.execute(
                    "SELECT * FROM results WHERE experiment_id=? AND version=?",
                    (experiment_id, version)).fetchone()
                self._conn.execute("COMMIT")
                view = self._result_view(row)
                view["duplicate"] = duplicate
                return view
            except BaseException:
                self._safe_rollback()
                raise

    def withdraw_calibration_batch(self, calibration_id: str) -> Dict[str, Any]:
        """撤回整批校准：校准本身与其关联的全部结果版本一并永久撤回。

        同一校准可覆盖多个实验，因此这里按 calibration_id 批量撤回所有关联结果；
        已撤回的结果/校准保持终态，重复调用幂等。
        """
        with self._lock:
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                cal = self._conn.execute(
                    "SELECT * FROM calibrations WHERE calibration_id=?",
                    (calibration_id,)).fetchone()
                if cal is None:
                    raise ApiError(
                        404, "CALIBRATION_NOT_FOUND",
                        f"本站没有校准 {calibration_id} 的记录，无法整批撤回",
                        {"calibration_id": calibration_id})
                ts = utc_now_iso()
                affected = self._conn.execute(
                    "SELECT experiment_id, version, state FROM results"
                    " WHERE calibration_id=? AND state=?",
                    (calibration_id, RESULT_REGISTERED)).fetchall()
                for r in affected:
                    self._conn.execute(
                        "UPDATE results SET state=?, withdrawn_at=?"
                        " WHERE experiment_id=? AND version=?",
                        (RESULT_WITHDRAWN, ts, r["experiment_id"], r["version"]))
                    self._audit_locked(
                        self.AUDIT_RESULT_WITHDRAW, "result",
                        f"{r['experiment_id']}/{r['version']}",
                        f"整批撤回校准 {calibration_id} 联动撤回结果版本")
                cal_duplicate = cal["state"] == CAL_WITHDRAWN
                if not cal_duplicate:
                    self._conn.execute(
                        "UPDATE calibrations SET state=?, withdrawn_at=?"
                        " WHERE calibration_id=?",
                        (CAL_WITHDRAWN, ts, calibration_id))
                    self._audit_locked(
                        self.AUDIT_CAL_WITHDRAW, "calibration", calibration_id,
                        f"整批撤回校准，联动撤回结果版本 {len(affected)} 个",
                        {"affected_results": [
                            {"experiment_id": r["experiment_id"], "version": r["version"]}
                            for r in affected]})
                cal_row = self._conn.execute(
                    "SELECT * FROM calibrations WHERE calibration_id=?",
                    (calibration_id,)).fetchone()
                self._conn.execute("COMMIT")
                return {
                    "calibration": self._calibration_view(cal_row),
                    "withdrawn_results": [
                        {"experiment_id": r["experiment_id"], "version": r["version"]}
                        for r in affected],
                    "duplicate": cal_duplicate,
                }
            except BaseException:
                self._safe_rollback()
                raise

    def get_result(self, experiment_id: str, version: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM results WHERE experiment_id=? AND version=?",
                (experiment_id, version)).fetchone()
            return self._result_view(row) if row else None

    def list_results(self) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM results ORDER BY rowid").fetchall()
            return [self._result_view(r) for r in rows]

    # ---------- 运营端批量求值：一次调用拿到本批引用的当前权威状态 ----------
    # 单次只读事务保证“本次办理期间”同一批引用取自同一数据库快照（同时有效口径）。
    def resolve_refs(self, refs: List[Dict[str, str]]) -> Dict[str, Any]:
        with self._lock:
            out: List[Dict[str, Any]] = []
            for ref in refs:
                exp_id, version = ref["experiment_id"], ref["version"]
                row = self._conn.execute(
                    "SELECT r.*, c.state AS cal_state FROM results r"
                    " JOIN calibrations c ON c.calibration_id = r.calibration_id"
                    " WHERE r.experiment_id=? AND r.version=?",
                    (exp_id, version)).fetchone()
                item: Dict[str, Any] = {"experiment_id": exp_id, "version": version}
                if row is None:
                    # 区分“结果从不存在”与“实验存在但无此版本”，原因都明确报错而非等待
                    exp_exists = self._conn.execute(
                        "SELECT 1 FROM experiments WHERE experiment_id=?",
                        (exp_id,)).fetchone() is not None
                    item.update(state="not_found",
                                reason="RESULT_VERSION_NOT_FOUND",
                                experiment_registered=exp_exists)
                elif row["state"] == RESULT_WITHDRAWN:
                    item.update(state="result_withdrawn",
                                reason="RESULT_VERSION_WITHDRAWN",
                                calibration_id=row["calibration_id"],
                                calibration_state=row["cal_state"])
                elif row["cal_state"] == CAL_WITHDRAWN:
                    item.update(state="calibration_withdrawn",
                                reason="CALIBRATION_WITHDRAWN",
                                calibration_id=row["calibration_id"],
                                calibration_state=CAL_WITHDRAWN)
                elif row["cal_state"] == CAL_PENDING:
                    item.update(state="pending",
                                reason="CALIBRATION_PENDING",
                                calibration_id=row["calibration_id"],
                                calibration_state=CAL_PENDING)
                else:
                    item.update(state="valid", reason="OK",
                                calibration_id=row["calibration_id"],
                                calibration_state=CAL_CONFIRMED,
                                content=json.loads(row["content_json"]))
                out.append(item)
            return {"station_id": self.station_id, "results": out}

    def list_result_audit(self, limit: int = 200) -> List[Dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM result_audit ORDER BY id DESC LIMIT ?", (int(limit),)
            ).fetchall()
            return [dict(r) for r in rows]
