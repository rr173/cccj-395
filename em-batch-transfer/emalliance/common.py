"""共享领域定义：错误、校验、净差轧差、订单状态机常量。"""
from __future__ import annotations

import hashlib
import json
import re
import secrets
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

# 编号只允许常见安全字符，避免路径/日志注入
ORDER_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
EXPERIMENT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")
STATION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$")
# 校准编号 / 结果包发布编号：与订单号同形（字母数字与 . _ -）
CALIBRATION_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
PACKAGE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
# 结果版本号：允许冒号（如 v1:rc2），与实验编号同形
VERSION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")
# 预约号由运营员生成（R- 前缀 + 随机十六进制）；也兼容外部给出的同形编号
RESERVATION_ID_RE = re.compile(r"^R-[A-Za-z0-9][A-Za-z0-9._-]{1,63}$")
# 预约/改签/核销的客户端请求号（三类操作各自独立幂等空间）
REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")

# ---- 预约时段与确认状态 ----
# 站端预约行状态：
#   HOLDING      改签目标时段已锁定、尚未发出新确认（等待原站交出资格）
#   BOOKED       当前有效预约，持有可核销确认凭据
#   SURRENDERED  原站已交出核销资格：旧凭据即刻失效，原时段释放可再约
#   VERIFIED     已核销（实验登记已入账）；时段仍算占用
#   RELEASED     改签失败补偿：目标锁定已释放（墓碑，不再占用时段）
RS_HOLDING = "HOLDING"
RS_BOOKED = "BOOKED"
RS_SURRENDERED = "SURRENDERED"
RS_VERIFIED = "VERIFIED"
RS_RELEASED = "RELEASED"
# 仍占用站端时段日历的状态（已核销时段同样不可重叠再卖）
RS_OCCUPYING = {RS_BOOKED, RS_HOLDING, RS_VERIFIED}

# 运营端请求状态（预约/改签请求号的办理结论）
REQ_PENDING = "PENDING"        # 已受理但结果未明/仍在推进，可查询等待、凭号续办
REQ_SUCCEEDED = "SUCCEEDED"   # 已办结，重试返回原结果
REQ_FAILED = "FAILED"         # 确定性业务失败，重试返回原失败结论

# 改签状态机阶段（持久化，重启后凭原请求号继续）
RS_PHASE_CREATED = "CREATED"
RS_PHASE_TARGET_HELD = "TARGET_HELD"          # 目标站已锁定等长时段
RS_PHASE_SURRENDERED = "SURRENDERED"          # 原站已交出资格、旧凭据失效
RS_PHASE_TARGET_CONFIRMED = "TARGET_CONFIRMED"  # 目标站已发新确认
RS_PHASE_RELEASING = "RELEASING_TARGET"       # 失败补偿：释放目标锁定


def new_reservation_id() -> str:
    return "R-" + secrets.token_hex(8).upper()


def new_confirmation_token() -> str:
    """确认凭据明文：只在签发响应中给出一次；站端库存其明文用于离线核销比对
    （本系统为联盟内小规模部署，与实验编号/订单号同属本地 SQLite 台账）。"""
    return "conf_" + secrets.token_hex(24)


def canonical_hash(obj: Any) -> str:
    """请求内容指纹：同号异参判定用；键排序保证语义一致。"""
    canonical = json.dumps(obj, ensure_ascii=False, sort_keys=True,
                           separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def parse_slot_bound(value: Any, field: str) -> Tuple[int, str]:
    """把带时区的整分钟时间解析为 (绝对 epoch 分钟, 规范化 ISO 字符串)。

    区间语义 [start, end)： epoch 分钟为“自 1970-01-01T00:00Z 起的整分钟数”，
    不同时区的同一绝对时刻得到相同值，因此跨站时段冲突按绝对时间比较。
    """
    if not isinstance(value, str) or not value.strip():
        raise ApiError(400, "BAD_REQUEST", f"{field} 必须是带时区的 ISO 8601 整分钟时间字符串")
    text = value.strip()
    if text.endswith("Z") or text.endswith("z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        raise ApiError(400, "BAD_REQUEST", f"{field} 不是合法 ISO 8601 时间：{value!r}")
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ApiError(400, "TIMEZONE_REQUIRED",
                      f"{field} 必须带时区偏移（例如 2026-12-10T09:00+08:00 或 ...Z）")
    if dt.second != 0 or dt.microsecond != 0:
        raise ApiError(400, "NOT_WHOLE_MINUTE",
                        f"{field} 必须是整分钟（秒与微秒为 0）：{value!r}")
    epoch_min = int(dt.timestamp()) // 60
    offset = dt.utcoffset()
    total_min = int(offset.total_seconds() // 60) if offset is not None else 0
    sign = "+" if total_min >= 0 else "-"
    total_min = abs(total_min)
    tz_label = f"{sign}{total_min // 60:02d}:{total_min % 60:02d}"
    return epoch_min, dt.isoformat(timespec="minutes"), tz_label


def parse_slot(start: Any, end: Any) -> Dict[str, Any]:
    """校验并归一化一个预约时段；返回 epoch 分钟区间与时长。"""
    s_min, s_iso, tz = parse_slot_bound(start, "start")
    e_min, e_iso, _tz = parse_slot_bound(end, "end")
    if e_min <= s_min:
        raise ApiError(400, "BAD_SLOT_RANGE",
                        f"end 必须严格晚于 start：start={start!r}, end={end!r}")
    return {"start_min": s_min, "end_min": e_min,
            "duration_min": e_min - s_min, "start_iso": s_iso, "end_iso": e_iso,
            "tz": tz}


def intervals_overlap(a_start: int, a_end: int, b_start: int, b_end: int) -> bool:
    """半开区间 [a_start, a_end) 与 [b_start, b_end) 是否相交。
    首尾相接（a_end == b_start）不算冲突。"""
    return a_start < b_end and b_start < a_end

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

# ---- 可追溯电镜结果包：校准 / 结果版本 / 发布包状态 ----
# 校准生命周期：PENDING（待确认）-> CONFIRMED（确认通过）；WITHDRAWN 为永久终态
CAL_PENDING = "PENDING"
CAL_CONFIRMED = "CONFIRMED"
CAL_WITHDRAWN = "WITHDRAWN"

# 结果版本生命周期：REGISTERED（已登记）-> WITHDRAWN（值班员撤回，永久终态）
RESULT_REGISTERED = "REGISTERED"
RESULT_WITHDRAWN = "WITHDRAWN"

# 运营端发布包生命周期：
#   PUBLISHED  发布成功（每次领取仍实时校验全部来源）
#   WITHDRAWN  运营员永久撤回
PKG_PUBLISHED = "PUBLISHED"
PKG_WITHDRAWN = "WITHDRAWN"

# 一次办理（发布/领取）对整套来源同时求值的结论（响应只给状态和原因）：
EVAL_DELIVERED = "DELIVERED"        # 全套来源同时有效，可发布/可交付
EVAL_WAITING = "WAITING"            # 校准待确认，或断联等原因暂时无法确认所需状态
EVAL_UNAVAILABLE = "UNAVAILABLE"    # 有依赖被撤回，永久不可用
EVAL_ERROR = "ERROR"                # 引用了不存在的来源 / 结构非法（明确报错，非等待）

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


# ================= 可追溯电镜结果包：清单规范化 =================
REF_RESULT = "result"    # 明确引用：站点 + 实验编号 + 版本
REF_PACKAGE = "package"  # 引用已发布的结果包


def normalize_manifest(raw_manifest: Any,
                       known_stations: Optional[set] = None) -> List[Dict[str, str]]:
    """校验并规范化发布清单。

    清单必须是非空数组；每个条目要么是明确来源
    ``{"type":"result","station_id","experiment_id","version"}``，
    要么是包间引用 ``{"type":"package","package_id"}``。
    规范化只做结构校验与编号裁剪，不判断来源是否存在（存在性由求值阶段判定，
    且“不存在”是明确报错而不是等待）。返回键序固定的新列表，保留条目原顺序——
    第一次受理即按该顺序固定所列来源。
    """
    if not isinstance(raw_manifest, list) or not raw_manifest:
        raise ApiError(400, "BAD_REQUEST", "manifest 必须是非空数组")
    entries: List[Dict[str, str]] = []
    for i, raw in enumerate(raw_manifest):
        if not isinstance(raw, dict):
            raise ApiError(400, "BAD_REQUEST", f"manifest[{i}] 必须是对象")
        ref_type = raw.get("type")
        if ref_type == REF_RESULT:
            sid = require_id(raw.get("station_id"), f"manifest[{i}].station_id",
                             STATION_ID_RE)
            if known_stations is not None and sid not in known_stations:
                raise ApiError(
                    400, "UNKNOWN_STATION",
                    f"manifest[{i}] 引用了未配置的站点：{sid}",
                    {"index": i, "station_id": sid})
            exp_id = require_id(raw.get("experiment_id"),
                                f"manifest[{i}].experiment_id", EXPERIMENT_ID_RE)
            version = require_id(raw.get("version"), f"manifest[{i}].version", VERSION_RE)
            entries.append({"type": REF_RESULT, "station_id": sid,
                            "experiment_id": exp_id, "version": version})
        elif ref_type == REF_PACKAGE:
            pkg_id = require_id(raw.get("package_id"), f"manifest[{i}].package_id",
                                PACKAGE_ID_RE)
            entries.append({"type": REF_PACKAGE, "package_id": pkg_id})
        else:
            raise ApiError(
                400, "BAD_REQUEST",
                f"manifest[{i}].type 只能是 'result' 或 'package'，收到 {ref_type!r}")
    return entries


def manifest_fingerprint(entries: List[Dict[str, Any]]) -> str:
    """清单内容指纹：同号提交不同清单即据此拒绝（条目顺序也是清单的一部分）。"""
    return canonical_hash(entries)


def result_ref_key(station_id: str, experiment_id: str, version: str) -> str:
    """同一原始结果版本的去重键：同站同实验同版本，无论经几条引用路径进入只交付一份。"""
    return f"{station_id}/{experiment_id}/{version}"
