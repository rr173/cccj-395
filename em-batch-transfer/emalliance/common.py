"""共享领域定义：错误、校验、净差轧差、订单状态机常量。"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

# 编号只允许常见安全字符，避免路径/日志注入
ORDER_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
EXPERIMENT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")
STATION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$")

# ---- 整单状态机（运营员侧持久化） ----
CREATED = "CREATED"            # 已建单，尚未开始承诺
COMMITTING = "COMMITTING"      # 正在向各净转出站争取承诺
CANCELING = "CANCELING"        # 撤销已受理，正在收回承诺（可能受链路中断影响）
CANCELED = "CANCELED"          # 终态：撤销完成，所有承诺已收回
REJECTING = "REJECTING"        # 某净转出站明确无法足额承诺，正在补偿已承诺额度
REJECTED = "REJECTED"          # 终态：整单拒发，补偿完成
APPROVED = "APPROVED"          # 不可逆点：全部净转出承诺齐备，正在兑现
COMPLETED = "COMPLETED"        # 终态：所有净转入站均已入账

TERMINAL_STATUSES = {CANCELED, REJECTED, COMPLETED}
# 越过此状态即不可逆：不能再撤销/退款到转出站
IRREVERSIBLE_STATUSES = {APPROVED, COMPLETED}

# 站端调拨单状态
COMMIT_PENDING = "pending"
COMMIT_UNKNOWN = "unknown"     # 链路不确定：可能已生效，必须同号重试查询
COMMIT_COMMITTED = "committed"
COMMIT_FAILED = "failed"       # 明确不足额拒绝

RELEASE_NONE = "none"
RELEASE_PENDING = "pending"
RELEASE_RELEASED = "released"

SETTLE_NONE = "none"
SETTLE_PENDING = "pending"
SETTLE_SETTLED = "settled"

POST_NONE = "none"
POST_PENDING = "pending"
POST_POSTED = "posted"

# ---- 联盟对账（按编号发起 / 续办 / 查询） ----
RECON_WAITING = "WAITING"      # 仍有参与方未确认（失联/尚未记到所需位置），不得结单
RECON_COMPLETED = "COMPLETED"  # 已结单，statement 固定落库

# 运营员流水（append-only，id 即“记录位置”，供对账单核对因果与覆盖范围）
J_ORDER_CREATED = "ORDER_CREATED"
J_ATTEMPT_COMMIT = "ATTEMPT_COMMIT"
J_COMMIT_CONFIRMED = "COMMIT_CONFIRMED"
J_COMMIT_FAILED = "COMMIT_FAILED"
J_COMMIT_UNKNOWN = "COMMIT_UNKNOWN"
J_ORDER_APPROVED = "ORDER_APPROVED"
J_ORDER_CANCEL_DECIDED = "ORDER_CANCEL_DECIDED"
J_ORDER_REJECT_DECIDED = "ORDER_REJECT_DECIDED"
J_ATTEMPT_RELEASE = "ATTEMPT_RELEASE"
J_RELEASE_CONFIRMED = "RELEASE_CONFIRMED"
J_RELEASE_UNKNOWN = "RELEASE_UNKNOWN"
J_ATTEMPT_SETTLE = "ATTEMPT_SETTLE"
J_SETTLE_CONFIRMED = "SETTLE_CONFIRMED"
J_SETTLE_UNKNOWN = "SETTLE_UNKNOWN"
J_ATTEMPT_POST = "ATTEMPT_POST"
J_POST_CONFIRMED = "POST_CONFIRMED"
J_POST_UNKNOWN = "POST_UNKNOWN"

# 站端调拨阶段 -> 站端流水 kind
PHASE_COMMIT = "commit"
PHASE_RELEASE = "release"
PHASE_SETTLE = "settle"
PHASE_POST = "post_in"


class ApiError(Exception):
    """业务/协议错误。status 为 HTTP 状态码，code 为稳定机器可读错误码。"""

    def __init__(self, status: int, code: str, message: str, details: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details or {}

    def to_body(self) -> Dict[str, Any]:
        return {"error": self.code, "message": self.message, "details": self.details}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def require_positive_int(value: Any, field: str) -> int:
    # bool 是 int 的子类，显式排除
    if isinstance(value, bool) or not isinstance(value, int):
        raise ApiError(400, "BAD_REQUEST", f"{field} 必须是正整数，收到 {type(value).__name__}")
    if value <= 0:
        raise ApiError(400, "BAD_REQUEST", f"{field} 必须是正整数，收到 {value}")
    return value


def require_id(value: Any, field: str, pattern: re.Pattern = ORDER_ID_RE) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ApiError(400, "BAD_REQUEST", f"{field} 不能为空")
    value = value.strip()
    if not pattern.match(value):
        raise ApiError(400, "BAD_REQUEST", f"{field} 格式不合法：{value!r}")
    return value


def normalize_rows(raw_rows: Any, known_stations: Optional[set] = None) -> List[Dict[str, Any]]:
    """校验调拨行。每行 from != to；分钟为正整数；站点须在配置内。"""
    if not isinstance(raw_rows, list) or not raw_rows:
        raise ApiError(400, "BAD_REQUEST", "rows 必须是非空数组")
    rows: List[Dict[str, Any]] = []
    for i, raw in enumerate(raw_rows):
        if not isinstance(raw, dict):
            raise ApiError(400, "BAD_REQUEST", f"rows[{i}] 必须是对象")
        src = require_id(raw.get("from"), f"rows[{i}].from", STATION_ID_RE)
        dst = require_id(raw.get("to"), f"rows[{i}].to", STATION_ID_RE)
        minutes = require_positive_int(raw.get("minutes"), f"rows[{i}].minutes")
        if src == dst:
            raise ApiError(400, "BAD_REQUEST", f"rows[{i}] 的转出站与转入站不能相同：{src}")
        if known_stations is not None:
            unknown = [s for s in (src, dst) if s not in known_stations]
            if unknown:
                raise ApiError(400, "UNKNOWN_STATION", f"调拨行引用了未配置的站点：{', '.join(sorted(set(unknown)))}")
        rows.append({"from": src, "to": dst, "minutes": minutes})
    return rows


def payload_hash(order_id: str, rows: List[Dict[str, Any]]) -> str:
    """同单号内容指纹。行序不影响整单轧差语义，故按 (from,to,minutes) 规范化后哈希。"""
    canonical = json.dumps(
        {"order_id": order_id, "rows": sorted(rows, key=lambda r: (r["from"], r["to"], r["minutes"]))},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def net_deltas(rows: List[Dict[str, Any]]) -> Tuple[Dict[str, int], List[str]]:
    """整单轧差。

    返回 (net, first_seen_order)：
    - net[sid] 为带符号净分钟：负数=净转出（须承诺 -net），正数=净转入（入账 net），0=无变动；
    - first_seen_order 为站点在各行中首次出现的顺序，用于确定性地编排承诺顺序。
    """
    net: Dict[str, int] = {}
    first_seen: List[str] = []
    for r in rows:
        for sid, delta in ((r["from"], -r["minutes"]), (r["to"], r["minutes"])):
            if sid not in net:
                net[sid] = 0
                first_seen.append(sid)
            net[sid] += delta
    return net, first_seen


def direction_of(delta: int) -> str:
    if delta < 0:
        return "out"
    if delta > 0:
        return "in"
    return "zero"
