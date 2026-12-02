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

from .common import (
    ApiError, PHASE_COMMIT, PHASE_POST, PHASE_RELEASE, PHASE_SETTLE, utc_now_iso,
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
"""

# 站端流水 kind（对账单的因果核对以它为准，而不是 HTTP 送达顺序/时钟）
J_SEED = "seed"
J_EXPERIMENT = "experiment"
J_COMMIT = "commit"
J_RELEASE = "release"
J_RELEASE_FENCE = "release_fence"
J_SETTLE = "settle"
J_POST_IN = "post_in"

JOURNAL_KINDS = {J_SEED, J_EXPERIMENT, J_COMMIT, J_RELEASE, J_RELEASE_FENCE,
                 J_SETTLE, J_POST_IN}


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
