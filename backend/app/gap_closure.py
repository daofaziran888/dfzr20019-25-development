"""监测空窗结案与覆盖率快照领域服务（耐久存储 + HTTP 接口）。

业务背景
--------
归集批次在某桥梁分段、某采集时段内没有可用读数时，需要结案处置。结案申请必须
区分三种空窗原因，统计覆盖率时口径不同：

* ``planned_stop`` 计划停采：计划内停止采集，**排除**在覆盖率应采分母之外，
  不得计为计划缺失；
* ``no_data`` 未收到数据：链路/网关未上报任何读数，属于漏报，**保留**在应采
  分母中；
* ``quality_rejected`` 全部被质量拦截：读数全部被质量规则拒绝，**保留所拒读数
  的依据**（读数编号/质量标记），同样保留在应采分母中。

关键不变量
----------
1. 结案申请以 ``申请编号`` 幂等：同一编号重复提交/重复查询返回同一份原始回执；
   同编号不同内容返回 409。
2. 回执一经办结即不可变；网关迟到的处理证明只能追加为补充证据，不能默默覆盖
   原回执。
3. 迟到证明按其**真实采集时段**（桥段 + 时段）归属到唯一窗口；同一桥段不同
   时段的两个窗口原因与证据相互独立。
4. 跨结案点的迟到证明生成可办更正事项；统计快照默认消费办结凭据的已核准口径，
   负责人可维持原口径或应用更正生成新版本快照。

存储沿用 ``dispatch_feature`` 的做法：每次操作打开 SQLite 连接、
``BEGIN IMMEDIATE`` 串行化写事务，数据库路径按调用时的环境变量解析，便于测试
用临时目录隔离。
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import time
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Body, HTTPException, Query, Request

__all__ = [
    "REASON_PLANNED",
    "REASON_NO_DATA",
    "REASON_QUALITY",
    "REASON_LABELS",
    "GapError",
    "database",
    "db_path",
    "reset_gap_store",
    "normalize_payload",
    "resolve_reason",
    "submit_application",
    "attach_late_evidence_to_application",
    "get_application",
    "list_applications",
    "register_window",
    "list_windows",
    "register_evidence",
    "list_evidence",
    "list_corrections",
    "resolve_correction",
    "compute_coverage",
    "generate_snapshot",
    "get_snapshot",
    "list_snapshots",
    "overview",
    "close_gap",
    "create_gap_closure",
    "submit_gap_closure",
    "close_window_gap",
    "query_gap_closure",
    "get_gap_closure",
    "list_gap_closures",
    "add_late_evidence",
    "register_late_certificate",
    "create_coverage_snapshot",
    "generate_coverage_snapshot",
    "build_coverage_snapshot",
    "get_coverage_snapshot",
    "list_coverage_snapshots",
    "resolve_gap_correction",
    "gap_overview",
    "build_gap_router",
    "gap_routers",
    "coverage_router",
    "stats_bridge_router",
    "router",
]

# ---------------------------------------------------------------------------
# 常量与原因口径
# ---------------------------------------------------------------------------

REASON_PLANNED = "planned_stop"
REASON_NO_DATA = "no_data"
REASON_QUALITY = "quality_rejected"

REASON_LABELS: dict[str, str] = {
    REASON_PLANNED: "计划停采",
    REASON_NO_DATA: "未收到数据",
    REASON_QUALITY: "全部被质量拦截",
}
# 叙事中对第三种原因的简称，响应中同时带回，避免口径歧义。
REASON_SHORT: dict[str, str] = {
    REASON_PLANNED: "计划停采",
    REASON_NO_DATA: "漏报/未收到",
    REASON_QUALITY: "质量全拒",
}

DECISION_UPHOLD = "uphold_caliber"
DECISION_APPLY = "apply_correction"
DECISION_REJECT = "reject"

CALIBER_APPROVED = "approved"
CALIBER_CORRECTED = "corrected"


class GapError(Exception):
    """领域校验/冲突错误，携带建议的 HTTP 状态码。"""

    def __init__(self, message: str, status_code: int = 400):
        super().__init__(message)
        self.message = message
        self.status_code = status_code


# ---------------------------------------------------------------------------
# 键名归一化：同时接受中文业务字段、英文蛇形/驼峰字段
# ---------------------------------------------------------------------------

CANONICAL_FIELDS = [
    "application_no",
    "idempotency_key",
    "bridge",
    "window_no",
    "period_start",
    "period_end",
    "period_label",
    "time_window",
    "stat_period",
    "scope_label",
    "reason",
    "reason_raw",
    "applicant",
    "owner",
    "expected_count",
    "received_count",
    "accepted_count",
    "rejected_count",
    "rejected_readings",
    "evidence",
    "certificate",
    "evidence_id",
    "kind",
    "source",
    "title",
    "arrived_at",
    "crossed",
    "note",
    "decision",
    "operator",
    "caliber",
    "application_numbers",
]

_ALIASES: dict[str, tuple[str, ...]] = {
    "application_no": (
        "application_no", "applicationNo", "application_id", "applicationId",
        "apply_no", "applyNo", "close_application_no", "申请编号", "申请号",
        "结案申请编号", "结案编号", "申请单号", "原申请编号",
    ),
    "idempotency_key": (
        "idempotency_key", "idempotencyKey", "request_id", "requestId",
        "idem_key", "幂等键", "请求编号", "去重编号",
    ),
    "bridge": (
        "bridge", "bridge_segment", "bridge_seg", "bridge_id", "segment",
        "bridgeName", "覆盖桥段", "桥段", "桥梁分段", "所属桥段", "桥段",
    ),
    "window_no": (
        "window_no", "windowNo", "window_id", "windowId", "gap_window_no",
        "窗口编号", "空窗编号", "窗号", "监测窗口编号",
    ),
    "period_start": (
        "period_start", "periodStart", "start", "start_time", "startTime",
        "begin_time", "beginTime", "started_at",
        "开始时间", "窗口开始", "开始时刻", "采集开始", "起始时刻", "时段开始",
    ),
    "period_end": (
        "period_end", "periodEnd", "end", "end_time", "endTime",
        "finish_time", "finishTime", "ended_at",
        "结束时间", "窗口结束", "结束时刻", "采集结束", "截止时刻", "时段结束",
    ),
    "period_label": (
        "period_label", "periodLabel", "window_label", "windowLabel",
        "label", "shift", "shift_name",
        "窗口名称", "时段标签", "班次", "窗口标签",
    ),
    "time_window": (
        "time_window", "timeWindow", "window", "window_period", "period",
        "collection_period", "collectionPeriod", "collect_period",
        "时间窗口", "窗口", "采集时段", "采集时间", "真实采集时段", "监测时段",
        "时段", "采集窗口",
    ),
    "stat_period": (
        "stat_period", "statPeriod", "statistics_period", "统计时段",
        "统计周期", "快照时段",
    ),
    "scope_label": ("scope_label", "scopeLabel", "scope", "范围", "统计范围"),
    "reason": (
        "reason", "gap_reason", "gapReason", "close_reason", "closeReason",
        "close_type", "空窗原因", "原因", "结案原因", "窗口原因", "空窗类型",
        "结案类型",
    ),
    "applicant": (
        "applicant", "operator", "duty_officer", "dutyOfficer", "officer",
        "submitted_by", "值守人员", "值守人", "值班人员", "值班员", "申请人",
        "提交人", "经办人",
    ),
    "owner": (
        "owner", "assignee", "responsible", "responsible_person",
        "responsiblePerson", "manager", "负责人", "责任人", "处理负责人",
        "更正负责人",
    ),
    "expected_count": (
        "expected_count", "expectedCount", "expected_readings",
        "expectedReadings", "expected_total", "expectedTotal", "plan_count",
        "应采读数", "应采数", "应采", "应有读数", "计划读数", "应采集数",
        "应采条数", "分母读数",
    ),
    "received_count": (
        "received_count", "receivedCount", "received_readings",
        "receivedReadings", "received_total", "收到读数", "接收读数",
        "实收读数", "收到条数", "上报读数", "到达读数",
    ),
    "accepted_count": (
        "accepted_count", "acceptedCount", "accepted_readings",
        "acceptedReadings", "valid_count", "validCount", "valid_readings",
        "validReadings", "effective_count", "有效读数", "可用读数", "合格读数",
        "通过读数", "采纳读数", "有效条数",
    ),
    "rejected_count": (
        "rejected_count", "rejectedCount", "rejected_readings_count",
        "quality_rejected_count", "blocked_count",
        "被拒读数", "拦截读数", "质量拦截数", "拒绝读数数", "驳回数",
        "被拦截数", "质量拒绝数", "拒读数",
    ),
    "rejected_readings": (
        "rejected_readings", "rejectedReadings", "rejected_items",
        "rejectedItems", "rejected_basis", "rejectedBasis", "reading_basis",
        "readingBasis", "quality_basis", "被拒读数清单", "所拒读数依据",
        "拒绝读数清单", "质量拦截依据", "拦截读数清单", "被拒读数依据",
        "质量标记依据", "拒读依据",
    ),
    "evidence": (
        "evidence", "evidences", "evidence_items", "evidenceItems",
        "evidence_list", "证据", "证据清单", "佐证材料", "证据列表",
    ),
    "certificate": (
        "certificate", "cert", "processing_certificate",
        "processingCertificate", "proof", "gateway_certificate",
        "处理证明", "证明", "网关证明", "处理凭证", "处理证书", "迟到证明",
    ),
    "evidence_id": (
        "evidence_id", "evidenceId", "certificate_no", "certificateNo",
        "cert_no", "certNo", "proof_no", "proofNo", "evidence_no",
        "evidenceNo", "证明编号", "证书编号", "凭据编号", "证据编号",
        "处理证明编号",
    ),
    "kind": ("kind", "evidence_kind", "evidenceKind", "type", "类型", "证据类型", "证明类型"),
    "source": ("source", "gateway", "sender", "来源", "上报方", "提供方"),
    "title": ("title", "name", "subject", "标题", "名称", "证明名称"),
    "arrived_at": (
        "arrived_at", "arrivedAt", "arrival_time", "arrivalTime",
        "received_at", "receivedAt", "delivered_at", "deliveredAt",
        "到达时刻", "送达时刻", "到达时间", "送达时间", "收到时刻",
    ),
    "crossed": (
        "crossed", "crosses_closing", "crossesClosing", "cross_closing",
        "crossClosing", "late", "is_late", "isLate", "late_arrival",
        "crossed_closing", "跨结案点", "跨结案", "迟到", "是否迟到", "是否跨结案",
    ),
    "note": ("note", "remark", "remarks", "comment", "memo", "备注", "说明", "备注说明"),
    "decision": (
        "decision", "action", "resolution", "resolve_decision", "verdict",
        "处理决定", "结论", "处理结论", "处置决定", "决定",
    ),
    "operator": (
        "operator", "resolver", "handler", "processed_by", "处理人",
        "办理人", "核准人", "值守人员",
    ),
    "caliber": (
        "caliber", "stat_caliber", "statCaliber", "coverage_caliber",
        "口径", "统计口径", "核准口径", "快照口径",
    ),
    "application_numbers": (
        "application_numbers", "applicationNumbers", "application_nos",
        "applicationNos", "refs", "credential_refs", "credentialRefs",
        "applications", "申请编号列表", "关联申请", "关联凭据", "凭据列表",
        "空窗凭据", "办结凭据",
    ),
}

_KEY_TO_CANONICAL: dict[str, str] = {}
for _canonical, _aliases in _ALIASES.items():
    for _alias in (_canonical, *_aliases):
        # 同一中文/英文键可能在不同动作里语义相近（如 operator 既可指值守提交人
        # 也可指更正处理人）；按字段注册表顺序优先归属更具体的业务字段，
        # 其余读取处再做回退，保证结案提交人的信息不被覆盖。
        _KEY_TO_CANONICAL.setdefault(
            re.sub(r"[\s_\-\.\[\]]+", "", str(_alias).strip().lower()), _canonical
        )


def norm_key(value: Any) -> str:
    """归一化键/枚举文本：去空白、下划线、连字符并小写（中文原样保留）。"""
    if value is None:
        return ""
    return re.sub(r"[\s_\-\.\[\]]+", "", str(value).strip().lower())


# 原因别名 -> 标准代码（键经过 norm_key）
_REASON_ALIAS_RAW: dict[str, str] = {
    # 标准中文枚举（与任务叙述一致）
    "计划停采": REASON_PLANNED,
    "计划停止": REASON_PLANNED,
    "计划内停采": REASON_PLANNED,
    "计划停运": REASON_PLANNED,
    "停采": REASON_PLANNED,
    "planned_stop": REASON_PLANNED,
    "plannedstop": REASON_PLANNED,
    "planned": REASON_PLANNED,
    "scheduled_stop": REASON_PLANNED,
    "scheduledstop": REASON_PLANNED,
    "planned_outage": REASON_PLANNED,
    "plannedoutage": REASON_PLANNED,
    "stop": REASON_PLANNED,
    "shutdown": REASON_PLANNED,
    # 未收到数据（漏报）
    "未收到数据": REASON_NO_DATA,
    "未收到": REASON_NO_DATA,
    "未收到读数": REASON_NO_DATA,
    "无数据": REASON_NO_DATA,
    "没有数据": REASON_NO_DATA,
    "数据未到达": REASON_NO_DATA,
    "数据缺失": REASON_NO_DATA,
    "漏报": REASON_NO_DATA,
    "无读数": REASON_NO_DATA,
    "没有读数": REASON_NO_DATA,
    "零读数": REASON_NO_DATA,
    "no_data": REASON_NO_DATA,
    "nodata": REASON_NO_DATA,
    "not_received": REASON_NO_DATA,
    "notreceived": REASON_NO_DATA,
    "missing_data": REASON_NO_DATA,
    "missingdata": REASON_NO_DATA,
    "data_missing": REASON_NO_DATA,
    "datamissing": REASON_NO_DATA,
    "missing": REASON_NO_DATA,
    "no_reading": REASON_NO_DATA,
    "noreading": REASON_NO_DATA,
    "zero_reading": REASON_NO_DATA,
    "zeroreading": REASON_NO_DATA,
    "no_readings": REASON_NO_DATA,
    # 全部被质量拦截（质量全拒）
    "全部被质量拦截": REASON_QUALITY,
    "全部质量拦截": REASON_QUALITY,
    "全被质量拦截": REASON_QUALITY,
    "全部被质量拒绝": REASON_QUALITY,
    "质量全拒": REASON_QUALITY,
    "质量全拒绝": REASON_QUALITY,
    "全部拦截": REASON_QUALITY,
    "质量拦截": REASON_QUALITY,
    "质量拒绝": REASON_QUALITY,
    "全拒": REASON_QUALITY,
    "quality_rejected": REASON_QUALITY,
    "qualityrejected": REASON_QUALITY,
    "quality_blocked": REASON_QUALITY,
    "qualityblocked": REASON_QUALITY,
    "all_rejected": REASON_QUALITY,
    "allrejected": REASON_QUALITY,
    "all_quality_rejected": REASON_QUALITY,
    "allqualityrejected": REASON_QUALITY,
    "quality": REASON_QUALITY,
    "rejected": REASON_QUALITY,
}
REASON_ALIASES: dict[str, str] = {norm_key(k): v for k, v in _REASON_ALIAS_RAW.items()}

_EVIDENCE_KIND_ALIASES: dict[str, str] = {
    norm_key("late_certificate"): "late_certificate",
    norm_key("late"): "late_certificate",
    norm_key("certificate"): "late_certificate",
    norm_key("proof"): "late_certificate",
    norm_key("处理证明"): "late_certificate",
    norm_key("迟到证明"): "late_certificate",
    norm_key("网关证明"): "late_certificate",
    norm_key("处理凭证"): "late_certificate",
    norm_key("处理证书"): "late_certificate",
    norm_key("closing_evidence"): "closing_evidence",
    norm_key("结案证据"): "closing_evidence",
    norm_key("结案快照"): "closing_evidence",
    norm_key("rejected_reading"): "rejected_reading",
    norm_key("所拒读数依据"): "rejected_reading",
    norm_key("质量依据"): "rejected_reading",
}

_DECISION_ALIASES: dict[str, str] = {
    norm_key("uphold_caliber"): DECISION_UPHOLD,
    norm_key("uphold"): DECISION_UPHOLD,
    norm_key("confirm"): DECISION_UPHOLD,
    norm_key("approve"): DECISION_UPHOLD,
    norm_key("maintain"): DECISION_UPHOLD,
    norm_key("keep"): DECISION_UPHOLD,
    norm_key("核准口径"): DECISION_UPHOLD,
    norm_key("采用已核准口径"): DECISION_UPHOLD,
    norm_key("维持原口径"): DECISION_UPHOLD,
    norm_key("确认原口径"): DECISION_UPHOLD,
    norm_key("维持核准口径"): DECISION_UPHOLD,
    norm_key("apply_correction"): DECISION_APPLY,
    norm_key("apply"): DECISION_APPLY,
    norm_key("correct"): DECISION_APPLY,
    norm_key("correction"): DECISION_APPLY,
    norm_key("accept"): DECISION_APPLY,
    norm_key("应用更正"): DECISION_APPLY,
    norm_key("采纳更正"): DECISION_APPLY,
    norm_key("执行更正"): DECISION_APPLY,
    norm_key("更正"): DECISION_APPLY,
    norm_key("应用更正口径"): DECISION_APPLY,
    norm_key("reject"): DECISION_REJECT,
    norm_key("dismiss"): DECISION_REJECT,
    norm_key("驳回"): DECISION_REJECT,
    norm_key("拒绝更正"): DECISION_REJECT,
}

_CALIBER_ALIASES: dict[str, str] = {
    norm_key("approved"): CALIBER_APPROVED,
    norm_key("核准"): CALIBER_APPROVED,
    norm_key("已核准口径"): CALIBER_APPROVED,
    norm_key("核准口径"): CALIBER_APPROVED,
    norm_key("official"): CALIBER_APPROVED,
    norm_key("v1"): CALIBER_APPROVED,
    norm_key("corrected"): CALIBER_CORRECTED,
    norm_key("correction"): CALIBER_CORRECTED,
    norm_key("更正"): CALIBER_CORRECTED,
    norm_key("更正口径"): CALIBER_CORRECTED,
    norm_key("已更正"): CALIBER_CORRECTED,
    norm_key("v2"): CALIBER_CORRECTED,
}


# ---------------------------------------------------------------------------
# 基础工具
# ---------------------------------------------------------------------------

def db_path() -> Path:
    """数据库路径按调用时环境变量解析（与 dispatch_feature 同样的隔离方式）。"""
    raw = (
        os.environ.get("GAP_CLOSURE_DB")
        or os.environ.get("GAP_DB")
        or os.environ.get("GAP_CLOSE_DB")
        or "runtime/gap_closure.sqlite3"
    )
    return Path(raw)


def reset_gap_store() -> None:
    """删除当前配置的库文件，仅供测试在每个用例前清理。"""
    path = db_path()
    for suffix in ("", "-wal", "-shm"):
        try:
            Path(str(path) + suffix).unlink()
        except FileNotFoundError:
            pass


def _new_no(prefix: str) -> str:
    return f"{prefix}-{datetime.now().strftime('%Y%m%d')}-{uuid4().hex[:8].upper()}"


def _iso(ts: float | None) -> str:
    if ts is None:
        return ""
    return datetime.fromtimestamp(float(ts)).strftime("%Y-%m-%d %H:%M:%S")


def _as_int(value: Any, default: int = 0) -> int:
    if value is None or value == "":
        return default
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float)):
        return int(value)
    match = re.search(r"-?\d+", str(value).replace(",", ""))
    return int(match.group()) if match else default


def _truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return False
    if isinstance(value, (int, float)):
        return value != 0
    return norm_key(value) in {"true", "1", "yes", "y", "on", "是", "迟到", "跨结案", "已跨结案", "真"}


_TIME_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%dT%H:%M",
    "%Y/%m/%d %H:%M:%S",
    "%Y/%m/%d %H:%M",
    "%Y/%m/%d",
    "%Y-%m-%d",
)


def parse_time(value: Any) -> float | None:
    """把常见时间文本解析为 epoch 秒；无法解析返回 None。"""
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    text = str(value).strip()
    if not text:
        return None
    for fmt in _TIME_FORMATS:
        try:
            return datetime.strptime(text, fmt).timestamp()
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


_DATE_PREFIX = re.compile(r"(\d{4})[-/](\d{1,2})[-/](\d{1,2})")


def date_prefix_ts(value: Any) -> float | None:
    """从 ``2026-12-04夜班`` 这类标签里提取日期零点。"""
    if value is None:
        return None
    match = _DATE_PREFIX.search(str(value))
    if not match:
        return None
    try:
        return datetime(int(match.group(1)), int(match.group(2)), int(match.group(3))).timestamp()
    except ValueError:
        return None


_RANGE_SPLIT = re.compile(r"\s*(?:~|～|—|–|至|到|→|(?<=\s)-(?=\s))\s*")


def _split_range(text: str) -> tuple[str | None, str | None]:
    parts = [p.strip() for p in _RANGE_SPLIT.split(text) if p.strip()]
    if len(parts) >= 2:
        return parts[0], parts[1]
    return None, None


def normalize_payload(payload: Any) -> dict[str, Any]:
    """把任意中文/英文键的请求体归一化为规范字段字典。"""
    if payload is None:
        payload = {}
    if not isinstance(payload, dict):
        raise GapError("请求体必须是 JSON 对象", 422)

    data: dict[str, Any] = {field: None for field in CANONICAL_FIELDS}
    extra: dict[str, Any] = {}
    raw: dict[str, Any] = {}
    for key, value in payload.items():
        if key is None:
            continue
        key_text = str(key)
        raw[key_text] = value
        canonical = _KEY_TO_CANONICAL.get(norm_key(key_text))
        if canonical is None:
            extra[key_text] = value
            continue
        current = data.get(canonical)
        empty = current is None or current == "" or current == [] or current == {}
        if empty and value not in (None, "", [], {}):
            data[canonical] = value

    data["_raw"] = raw
    data["_extra"] = extra

    # 单个“时间窗口/采集时段”字段可能是区间字符串、二元组或 {start,end}。
    window_value = data.get("time_window")
    if isinstance(window_value, str):
        start, end = _split_range(window_value)
        if start and not data.get("period_start"):
            data["period_start"] = start
        if end and not data.get("period_end"):
            data["period_end"] = end
        # 能拆成区间说明它是时段表达式而非窗口名称；只有纯标签才作为 period_label。
        if not start and not end and not data.get("period_label"):
            data["period_label"] = window_value
    elif isinstance(window_value, (list, tuple)) and len(window_value) >= 2:
        if not data.get("period_start"):
            data["period_start"] = window_value[0]
        if not data.get("period_end"):
            data["period_end"] = window_value[1]
        if not data.get("period_label"):
            data["period_label"] = "~".join(str(v) for v in window_value[:2])
    elif isinstance(window_value, dict):
        if not data.get("period_start"):
            data["period_start"] = window_value.get("start") or window_value.get("开始时间") or window_value.get("start_time")
        if not data.get("period_end"):
            data["period_end"] = window_value.get("end") or window_value.get("结束时间") or window_value.get("end_time")
        if not data.get("period_label"):
            data["period_label"] = window_value.get("label") or window_value.get("窗口")

    # 嵌套在 raw 里的采集时段对象（键名未命中别名时也兜底）。
    for key, value in raw.items():
        if norm_key(key) in {norm_key(k) for k in ("采集时段", "collection_period", "collectionPeriod")}:
            if isinstance(value, str) and not data.get("period_start"):
                start, end = _split_range(value)
                data["period_start"] = data.get("period_start") or start
                data["period_end"] = data.get("period_end") or end
                if not start and not end:
                    data["period_label"] = data.get("period_label") or value
    return data


def resolve_reason(value: Any) -> str:
    if value is None or (isinstance(value, str) and not value.strip()):
        raise GapError(
            "结案必须明确空窗原因，只允许：计划停采、未收到数据、全部被质量拦截",
            422,
        )
    code = REASON_ALIASES.get(norm_key(value))
    if code is None and isinstance(value, str):
        code = _REASON_ALIAS_RAW.get(value.strip())
    if code is None:
        raise GapError(
            f"无法识别的空窗原因「{value}」；只允许：计划停采、未收到数据、全部被质量拦截",
            422,
        )
    return code


def resolve_evidence_kind(value: Any) -> str:
    if value is None or not str(value).strip():
        return "late_certificate"
    mapped = _EVIDENCE_KIND_ALIASES.get(norm_key(value))
    return mapped or str(value).strip()


def resolve_decision(value: Any) -> str:
    if value is None or not str(value).strip():
        raise GapError("更正处理必须给出决定：uphold_caliber（维持已核准口径）/ apply_correction（应用更正）/ reject（驳回）", 422)
    decision = _DECISION_ALIASES.get(norm_key(value))
    if decision is None:
        raise GapError(f"无法识别的更正决定「{value}」", 422)
    return decision


def resolve_caliber(value: Any) -> str:
    if value is None or not str(value).strip():
        return CALIBER_APPROVED
    return _CALIBER_ALIASES.get(norm_key(value), CALIBER_APPROVED)


def split_refs(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        return [str(v).strip() for v in value if str(v).strip()]
    return [part.strip() for part in re.split(r"[、,;；\s]+", str(value)) if part.strip()]


def basis_items(data: dict[str, Any]) -> list[dict[str, Any]]:
    """把所拒读数依据规范化为字典列表，原始编号一律保留。"""
    refs = data.get("rejected_readings")
    items: list[dict[str, Any]] = []
    if isinstance(refs, str):
        refs = [p.strip() for p in re.split(r"[、,;；\n]+", refs) if p.strip()]
    if isinstance(refs, dict):
        refs = [refs]
    if isinstance(refs, (list, tuple)):
        for index, item in enumerate(refs):
            if isinstance(item, dict):
                record = dict(item)
                record.setdefault("ref", str(
                    item.get("读数编号") or item.get("reading_id")
                    or item.get("原始读数编号") or item.get("id") or f"rejected-{index + 1}"
                ))
                items.append(record)
            else:
                items.append({"ref": str(item), "读数编号": str(item)})
    return items


def evidence_items(data: dict[str, Any]) -> list[dict[str, Any]]:
    raw = data.get("evidence")
    if not raw:
        return []
    if isinstance(raw, str):
        return [{"说明": part.strip()} for part in re.split(r"[、,;；\n]+", raw) if part.strip()]
    if isinstance(raw, dict):
        return [dict(raw)]
    if isinstance(raw, (list, tuple)):
        result = []
        for item in raw:
            result.append(dict(item) if isinstance(item, dict) else {"说明": str(item)})
        return result
    return [{"说明": str(raw)}]


# ---------------------------------------------------------------------------
# 耐久存储
# ---------------------------------------------------------------------------

_SCHEMA = """
CREATE TABLE IF NOT EXISTS gap_windows (
    window_no TEXT PRIMARY KEY,
    bridge TEXT NOT NULL DEFAULT '',
    period_start TEXT NOT NULL DEFAULT '',
    period_end TEXT NOT NULL DEFAULT '',
    period_start_ts REAL,
    period_end_ts REAL,
    period_label TEXT NOT NULL DEFAULT '',
    expected_count INTEGER NOT NULL DEFAULT 0,
    note TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS gap_applications (
    application_no TEXT PRIMARY KEY,
    idempotency_key TEXT NOT NULL,
    window_no TEXT NOT NULL,
    bridge TEXT NOT NULL DEFAULT '',
    period_start TEXT NOT NULL DEFAULT '',
    period_end TEXT NOT NULL DEFAULT '',
    period_start_ts REAL,
    period_end_ts REAL,
    period_label TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL,
    reason_raw TEXT NOT NULL DEFAULT '',
    applicant TEXT NOT NULL DEFAULT '',
    owner TEXT NOT NULL DEFAULT '',
    expected_count INTEGER NOT NULL DEFAULT 0,
    received_count INTEGER NOT NULL DEFAULT 0,
    accepted_count INTEGER NOT NULL DEFAULT 0,
    rejected_count INTEGER NOT NULL DEFAULT 0,
    assessment TEXT NOT NULL,
    receipt_no TEXT NOT NULL UNIQUE,
    receipt TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT '已办结',
    caliber_version TEXT NOT NULL DEFAULT 'v1',
    content_fingerprint TEXT NOT NULL DEFAULT '',
    closed_at REAL NOT NULL,
    closed_at_text TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS gap_evidence (
    evidence_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    application_no TEXT,
    window_no TEXT,
    bridge TEXT NOT NULL DEFAULT '',
    period_start TEXT NOT NULL DEFAULT '',
    period_end TEXT NOT NULL DEFAULT '',
    period_start_ts REAL,
    period_end_ts REAL,
    period_label TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    arrived_at REAL,
    arrived_text TEXT NOT NULL DEFAULT '',
    payload TEXT NOT NULL,
    attribution TEXT NOT NULL DEFAULT 'unmatched',
    crossed_closing INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS gap_corrections (
    correction_no TEXT PRIMARY KEY,
    application_no TEXT NOT NULL DEFAULT '',
    window_no TEXT NOT NULL DEFAULT '',
    evidence_id TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL DEFAULT 'late_proof_crossed_close',
    status TEXT NOT NULL DEFAULT '待处理',
    assignee TEXT NOT NULL DEFAULT '',
    reason TEXT NOT NULL DEFAULT '',
    detail TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL,
    resolved_at REAL,
    resolution TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS gap_snapshots (
    snapshot_no TEXT PRIMARY KEY,
    scope_key TEXT NOT NULL DEFAULT '',
    scope_label TEXT NOT NULL DEFAULT '',
    bridge TEXT NOT NULL DEFAULT '',
    caliber TEXT NOT NULL DEFAULT 'approved',
    version INTEGER NOT NULL DEFAULT 1,
    based_on TEXT,
    denominator INTEGER NOT NULL DEFAULT 0,
    numerator INTEGER NOT NULL DEFAULT 0,
    coverage_rate REAL,
    coverage_percent REAL,
    summary TEXT NOT NULL,
    credential_refs TEXT NOT NULL DEFAULT '[]',
    created_by TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    created_at_text TEXT NOT NULL DEFAULT ''
);
"""


@contextmanager
def database():
    path = db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.executescript(_SCHEMA)
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 中央业务库的最佳努力关联（所拒读数依据可回溯到 raw_reading/quality_flag）
# ---------------------------------------------------------------------------

def enrich_basis(basis: list[dict[str, Any]]) -> list[dict[str, Any]]:
    try:
        from app.store import store
    except Exception:
        return basis
    enriched: list[dict[str, Any]] = []
    for item in basis:
        record = dict(item)
        ref = record.get("ref") or record.get("读数编号") or record.get("原始读数编号") or record.get("登记编号")
        if ref and not record.get("原始记录"):
            found = None
            if isinstance(ref, int):
                found = store.find("raw_reading", ref) or store.find("quality_flag", ref)
            if found is None:
                for module in ("raw_reading", "quality_flag"):
                    for row in store.rows(module):
                        if str(row.get("登记编号", "")) == str(ref) or str(
                            row.get("原始读数编号", "")
                        ) == str(ref) or str(row.get("传感器编号", "")) == str(ref):
                            found = row
                            break
                    if found:
                        break
            if found:
                record["原始记录"] = found
        enriched.append(record)
    return enriched


# ---------------------------------------------------------------------------
# 窗口归属
# ---------------------------------------------------------------------------

def _coordinates(data: dict[str, Any]) -> tuple[float | None, float | None, str, str, str]:
    start_raw = data.get("period_start") or ""
    end_raw = data.get("period_end") or ""
    label = data.get("period_label") or data.get("time_window") or ""
    start_ts = parse_time(start_raw) or date_prefix_ts(start_raw)
    end_ts = parse_time(end_raw) or date_prefix_ts(end_raw)
    if end_ts is None and start_ts is not None and end_raw == "":
        # 只有日期/起点时，窗口按一个采集班次（8 小时）保守兜底，仅用于区间重叠判断。
        end_ts = start_ts + 8 * 3600
    return start_ts, end_ts, str(label or ""), str(start_raw or ""), str(end_raw or "")


def resolve_window(conn: sqlite3.Connection, data: dict[str, Any]) -> sqlite3.Row:
    """按窗口编号或（桥段 + 真实时段）解析/创建窗口，保证同一时段收敛到同一窗口。"""
    hint_no = str(data.get("window_no") or "").strip()
    if hint_no:
        row = conn.execute("SELECT * FROM gap_windows WHERE window_no=?", (hint_no,)).fetchone()
        if row is not None:
            return row

    bridge = str(data.get("bridge") or "").strip()
    start_ts, end_ts, label, start_raw, end_raw = _coordinates(data)

    if hint_no:
        window_no = hint_no
    else:
        seed = f"{bridge.lower()}|{start_ts or ''}|{end_ts or ''}|{norm_key(label)}"
        window_no = "GW-" + hashlib.sha1(seed.encode("utf-8")).hexdigest()[:12].upper()

    row = None
    if start_ts is not None and end_ts is not None:
        row = conn.execute(
            "SELECT * FROM gap_windows WHERE bridge=? AND period_start_ts=? AND period_end_ts=?",
            (bridge, start_ts, end_ts),
        ).fetchone()
    if row is None and label:
        row = conn.execute(
            "SELECT * FROM gap_windows WHERE bridge=? AND COALESCE(period_label,'')=?",
            (bridge, label),
        ).fetchone()
    if row is not None:
        return row

    now = time.time()
    conn.execute(
        """INSERT INTO gap_windows
           (window_no, bridge, period_start, period_end, period_start_ts, period_end_ts,
            period_label, expected_count, note, created_at)
           VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (
            window_no, bridge, start_raw, end_raw, start_ts, end_ts, label,
            _as_int(data.get("expected_count")), str(data.get("note") or ""), now,
        ),
    )
    return conn.execute("SELECT * FROM gap_windows WHERE window_no=?", (window_no,)).fetchone()


def match_window(conn: sqlite3.Connection, data: dict[str, Any]) -> sqlite3.Row | None:
    """按真实采集时段把证明匹配到唯一窗口；证据只能归属其真实时段。"""
    bridge = str(data.get("bridge") or "").strip()
    start_ts, end_ts, label, _, _ = _coordinates(data)
    hint_no = str(data.get("window_no") or "").strip()

    best: sqlite3.Row | None = None
    best_score = 0
    for window in conn.execute("SELECT * FROM gap_windows").fetchall():
        score = 0
        wb = norm_key(window["bridge"])
        nb = norm_key(bridge)
        if hint_no and norm_key(hint_no) == norm_key(window["window_no"]):
            score += 10
        if nb and wb:
            if nb == wb:
                score += 3
            elif nb in wb or wb in nb:
                score += 1
        ws, we = window["period_start_ts"], window["period_end_ts"]
        if start_ts is not None and end_ts is not None and ws is not None and we is not None:
            if start_ts == ws and end_ts == we:
                score += 5
            elif start_ts < we and end_ts > ws:  # 半开区间重叠
                score += 4
            elif ws <= start_ts <= we or ws <= end_ts <= we:
                score += 3
        elif start_ts is not None and ws is not None and abs(start_ts - ws) <= 2 * 86400:
            score += 2
        if label:
            nl, nw = norm_key(label), norm_key(window["period_label"])
            if nl and nw:
                if nl == nw:
                    score += 5
                elif nl in nw or nw in nl:
                    score += 3
        if score > best_score:
            best, best_score = window, score
    # 至少要有时段/标签/编号级别的命中，避免仅凭同桥段错误归属到另一段窗口。
    return best if best_score >= 4 else None


def register_window(payload: dict[str, Any]) -> dict[str, Any]:
    data = normalize_payload(payload)
    if not str(data.get("bridge") or "").strip() and not str(data.get("window_no") or "").strip():
        raise GapError("登记窗口必须指定覆盖桥段或窗口编号", 422)
    with database() as conn:
        row = resolve_window(conn, data)
        return window_public(row)


def list_windows(filters: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    filters = filters or {}
    sql = "SELECT * FROM gap_windows WHERE 1=1"
    params: list[Any] = []
    if filters.get("bridge"):
        sql += " AND bridge LIKE ?"
        params.append(f"%{filters['bridge']}%")
    if filters.get("window_no"):
        sql += " AND window_no = ?"
        params.append(str(filters["window_no"]))
    sql += " ORDER BY created_at ASC, rowid ASC"
    with database() as conn:
        return [window_public(row) for row in conn.execute(sql, params).fetchall()]


def window_public(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "window_no": row["window_no"],
        "窗口编号": row["window_no"],
        "bridge": row["bridge"],
        "覆盖桥段": row["bridge"],
        "period_start": row["period_start"],
        "开始时刻": row["period_start"],
        "period_end": row["period_end"],
        "结束时刻": row["period_end"],
        "period_label": row["period_label"],
        "时间窗口": row["period_label"],
        "expected_count": row["expected_count"],
        "应采读数": row["expected_count"],
        "note": row["note"],
        "备注说明": row["note"],
    }


# ---------------------------------------------------------------------------
# 公共序列化
# ---------------------------------------------------------------------------

def evidence_public(row: sqlite3.Row, *, replayed: bool = False) -> dict[str, Any]:
    try:
        payload = json.loads(row["payload"] or "{}")
    except json.JSONDecodeError:
        payload = {"raw": row["payload"]}
    return {
        "evidence_id": row["evidence_id"],
        "证明编号": row["evidence_id"],
        "kind": row["kind"],
        "证据类型": row["kind"],
        "application_no": row["application_no"],
        "申请编号": row["application_no"],
        "window_no": row["window_no"],
        "窗口编号": row["window_no"],
        "bridge": row["bridge"],
        "覆盖桥段": row["bridge"],
        "period_start": row["period_start"],
        "采集开始": row["period_start"],
        "period_end": row["period_end"],
        "采集结束": row["period_end"],
        "period_label": row["period_label"],
        "采集时段": row["period_label"],
        "source": row["source"],
        "来源": row["source"],
        "title": row["title"],
        "标题": row["title"],
        "arrived_at": row["arrived_at"],
        "arrived_text": row["arrived_text"],
        "到达时刻": row["arrived_text"],
        "payload": payload,
        "证明内容": payload,
        "attribution": row["attribution"],
        "归属状态": {"attributed": "已归属真实采集时段", "unmatched": "未匹配窗口"}.get(
            row["attribution"], row["attribution"]
        ),
        "crossed_closing": bool(row["crossed_closing"]),
        "跨结案点": bool(row["crossed_closing"]),
        "replayed": replayed,
    }


def correction_public(row: sqlite3.Row, *, replayed: bool = False) -> dict[str, Any]:
    try:
        resolution = json.loads(row["resolution"] or "{}")
    except json.JSONDecodeError:
        resolution = {}
    try:
        detail = json.loads(row["detail"] or "{}")
    except json.JSONDecodeError:
        detail = {}
    return {
        "correction_no": row["correction_no"],
        "更正编号": row["correction_no"],
        "application_no": row["application_no"],
        "申请编号": row["application_no"],
        "window_no": row["window_no"],
        "窗口编号": row["window_no"],
        "evidence_id": row["evidence_id"],
        "证明编号": row["evidence_id"],
        "kind": row["kind"],
        "status": row["status"],
        "处理状态": row["status"],
        "assignee": row["assignee"],
        "负责人": row["assignee"],
        "reason": row["reason"],
        "更正原因": row["reason"],
        "detail": detail,
        "resolution": resolution,
        "处理结论": resolution,
        "created_at": row["created_at"],
        "created_text": _iso(row["created_at"]),
        "resolved_at": row["resolved_at"],
        "resolved_text": _iso(row["resolved_at"]) if row["resolved_at"] else "",
        "new_snapshot_no": resolution.get("new_snapshot_no"),
        "replayed": replayed,
    }


def _corrections_for_application(conn: sqlite3.Connection, app_row: sqlite3.Row) -> list[dict[str, Any]]:
    rows = conn.execute(
        """SELECT * FROM gap_corrections
           WHERE application_no=?
              OR evidence_id IN (
                  SELECT evidence_id FROM gap_evidence
                  WHERE application_no=? OR window_no=?
              )
           ORDER BY created_at ASC, rowid ASC""",
        (app_row["application_no"], app_row["application_no"], app_row["window_no"]),
    ).fetchall()
    seen: set[str] = set()
    result = []
    for row in rows:
        if row["correction_no"] in seen:
            continue
        seen.add(row["correction_no"])
        result.append(correction_public(row))
    return result


def _evidence_for_application(conn: sqlite3.Connection, app_row: sqlite3.Row) -> list[dict[str, Any]]:
    rows = conn.execute(
        """SELECT * FROM gap_evidence
           WHERE application_no=? OR window_no=?
           ORDER BY created_at ASC, rowid ASC""",
        (app_row["application_no"], app_row["window_no"]),
    ).fetchall()
    return [evidence_public(row) for row in rows]


def application_public(
    row: sqlite3.Row, conn: sqlite3.Connection | None = None, *, replayed: bool = False
) -> dict[str, Any]:
    receipt = {}
    try:
        receipt = json.loads(row["receipt"] or "{}")
    except json.JSONDecodeError:
        receipt = {}
    try:
        assessment = json.loads(row["assessment"] or "{}")
    except json.JSONDecodeError:
        assessment = {}
    rejected_basis = assessment.get("rejected_basis") or receipt.get("rejected_basis") or []
    evidence_list: list[dict[str, Any]] = []
    corrections: list[dict[str, Any]] = []
    if conn is not None:
        evidence_list = _evidence_for_application(conn, row)
        corrections = _corrections_for_application(conn, row)
    late = [item for item in evidence_list if item["kind"] == "late_certificate"]
    code = row["reason"]
    counts = {
        "expected": row["expected_count"],
        "received": row["received_count"],
        "accepted": row["accepted_count"],
        "rejected": row["rejected_count"],
    }
    result = {
        "application_no": row["application_no"],
        "申请编号": row["application_no"],
        "idempotency_key": row["idempotency_key"],
        "receipt_no": row["receipt_no"],
        "回执编号": row["receipt_no"],
        "state": row["state"],
        "办结状态": row["state"],
        "reason_code": code,
        "reason": REASON_LABELS.get(code, code),
        "空窗原因": REASON_LABELS.get(code, code),
        "reason_short": REASON_SHORT.get(code, code),
        "原因简称": REASON_SHORT.get(code, code),
        "reason_raw": row["reason_raw"],
        "bridge": row["bridge"],
        "覆盖桥段": row["bridge"],
        "window_no": row["window_no"],
        "窗口编号": row["window_no"],
        "period_start": row["period_start"],
        "开始时刻": row["period_start"],
        "period_end": row["period_end"],
        "结束时刻": row["period_end"],
        "period_label": row["period_label"],
        "时间窗口": row["period_label"],
        "applicant": row["applicant"],
        "值守人员": row["applicant"],
        "owner": row["owner"],
        "负责人": row["owner"],
        "counts": counts,
        "读数计数": counts,
        "expected_count": row["expected_count"],
        "应采读数": row["expected_count"],
        "received_count": row["received_count"],
        "收到读数": row["received_count"],
        "accepted_count": row["accepted_count"],
        "有效读数": row["accepted_count"],
        "rejected_count": row["rejected_count"],
        "被拒读数": row["rejected_count"],
        "rejected_basis": rejected_basis,
        "所拒读数依据": rejected_basis,
        "quality_basis": rejected_basis,
        "caliber_version": row["caliber_version"],
        "核准口径版本": row["caliber_version"],
        "closed_at": row["closed_at"],
        "closed_at_text": row["closed_at_text"],
        "办结时刻": row["closed_at_text"],
        "created_at": row["created_at"],
        "receipt": receipt,
        "原回执": receipt,
        "receipt_immutable": True,
        "evidence": evidence_list,
        "证据清单": evidence_list,
        "late_evidence": late,
        "迟到证明": late,
        "corrections": corrections,
        "更正事项": corrections,
        "replayed": replayed,
        "重复查询": replayed,
        "message": (
            "已凭原申请编号返回首次办结回执（重复提交未生成新申请）"
            if replayed
            else "空窗已按所选原因办结并生成不可变回执"
        ),
    }
    return result


# ---------------------------------------------------------------------------
# 结案申请（核心接口）
# ---------------------------------------------------------------------------

def _fingerprint(data: dict[str, Any], reason_code: str, window_row: sqlite3.Row | None = None) -> str:
    """内容指纹以解析后的窗口身份（编号/真实时段）为准，避免中文键与区间
    字符串等不同写法造成同一申请被误判为内容冲突。"""
    if window_row is not None:
        window_identity = {
            "window_no": window_row["window_no"],
            "bridge": norm_key(window_row["bridge"]),
            "start_ts": window_row["period_start_ts"],
            "end_ts": window_row["period_end_ts"],
            "label": norm_key(window_row["period_label"]),
        }
    else:
        start_ts, end_ts, label, _, _ = _coordinates(data)
        window_identity = {
            "window_no": norm_key(data.get("window_no")),
            "bridge": norm_key(data.get("bridge")),
            "start_ts": start_ts,
            "end_ts": end_ts,
            "label": norm_key(label),
        }
    payload = {
        "window": window_identity,
        "reason": reason_code,
        "applicant": str(data.get("applicant") or "").strip(),
        "owner": str(data.get("owner") or "").strip(),
        "counts": [
            _as_int(data.get("expected_count")),
            _as_int(data.get("received_count")),
            _as_int(data.get("accepted_count")),
            _as_int(data.get("rejected_count")) or len(basis_items(data)),
        ],
        "basis": [
            json.dumps(item, ensure_ascii=False, sort_keys=True)
            for item in basis_items(data)
        ],
    }
    return hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    ).hexdigest()


def submit_application(payload: dict[str, Any]) -> dict[str, Any]:
    """提交空窗结案申请；同申请编号幂等返回原回执。"""
    data = normalize_payload(payload)
    bridge = str(data.get("bridge") or "").strip()
    window_hint = str(data.get("window_no") or "").strip()
    if not bridge and not window_hint:
        raise GapError("结案申请必须指定覆盖桥段（或窗口编号），以便区分同一桥段的不同窗口", 422)

    reason_code = resolve_reason(data.get("reason"))
    app_no = (
        str(data.get("application_no") or "").strip()
        or str(data.get("idempotency_key") or "").strip()
        or _new_no("GAP-APP")
    )
    idem_key = str(data.get("idempotency_key") or "").strip() or app_no

    with database() as conn:
        # 先解析窗口身份：同一桥段同一真实时段无论用何种字段写法都收敛到同一窗口。
        window = resolve_window(conn, data)
        if not bridge:
            bridge = window["bridge"]
        fingerprint = _fingerprint(data, reason_code, window)

        existing = conn.execute(
            "SELECT * FROM gap_applications WHERE application_no=? OR idempotency_key=?",
            (app_no, idem_key),
        ).fetchone()
        if existing is not None:
            if existing["content_fingerprint"] and existing["content_fingerprint"] != fingerprint:
                raise GapError(
                    f"申请编号 {existing['application_no']} 已提交过不同内容的结案申请；"
                    "已办结空窗只能凭原申请编号重复查询原回执，不能用同一编号重复结案或覆盖",
                    409,
                )
            return application_public(existing, conn, replayed=True)

        now = time.time()
        receipt_no = _new_no("GAP-RCP")
        closed_text = _iso(now)

        expected = _as_int(data.get("expected_count"))
        received = _as_int(data.get("received_count"))
        accepted = _as_int(data.get("accepted_count"))
        basis = enrich_basis(basis_items(data))
        rejected = _as_int(data.get("rejected_count")) or len(basis)
        if reason_code == REASON_QUALITY and rejected == 0 and (received == 0):
            # 质量全拒至少要有被拒依据；依据清单本身即计数来源。
            rejected = len(basis)
        submitted_evidence = evidence_items(data)
        certificate = data.get("certificate")
        if isinstance(certificate, (dict, list)):
            submitted_evidence.append({"类型": "随申请提交的处理证明", "内容": certificate})

        counts = {
            "expected": expected,
            "received": received,
            "accepted": accepted,
            "rejected": rejected,
        }
        assessment = {
            "counts": counts,
            "rejected_basis": basis,
            "submitted_evidence": submitted_evidence,
            "reason_raw": data.get("reason"),
            "normalized": {
                key: data.get(key)
                for key in (
                    "bridge", "window_no", "period_start", "period_end",
                    "period_label", "applicant", "owner", "note",
                )
            },
        }

        denominator_rule = (
            "计划停采属于计划内不采集，排除在覆盖率应采分母之外，不计为计划缺失"
            if reason_code == REASON_PLANNED
            else "该窗口保留在覆盖率应采分母中：未收到数据按漏报计；全部被质量拦截按质量损失计并保留所拒读数依据"
        )
        receipt = {
            "receipt_no": receipt_no,
            "回执编号": receipt_no,
            "application_no": app_no,
            "申请编号": app_no,
            "window_no": window["window_no"],
            "窗口编号": window["window_no"],
            "bridge": bridge,
            "覆盖桥段": bridge,
            "period_start": window["period_start"],
            "开始时刻": window["period_start"],
            "period_end": window["period_end"],
            "结束时刻": window["period_end"],
            "period_label": window["period_label"],
            "时间窗口": window["period_label"],
            "reason_code": reason_code,
            "reason": REASON_LABELS[reason_code],
            "空窗原因": REASON_LABELS[reason_code],
            "reason_short": REASON_SHORT[reason_code],
            "state": "已办结",
            "办结状态": "已办结",
            "caliber_version": "v1",
            "口径版本": "v1",
            "applicant": str(data.get("applicant") or "").strip(),
            "值守人员": str(data.get("applicant") or "").strip(),
            "owner": str(data.get("owner") or "").strip(),
            "负责人": str(data.get("owner") or "").strip(),
            "counts": counts,
            "应采读数": expected,
            "收到读数": received,
            "有效读数": accepted,
            "被拒读数": rejected,
            "rejected_basis": basis,
            "所拒读数依据": basis,
            "evidence": submitted_evidence,
            "证据清单": submitted_evidence,
            "denominator_rule": denominator_rule,
            "覆盖率分母口径": denominator_rule,
            "closed_at": now,
            "closed_at_text": closed_text,
            "办结时刻": closed_text,
            "immutable": True,
        }

        start_ts, end_ts = window["period_start_ts"], window["period_end_ts"]
        conn.execute(
            """INSERT INTO gap_applications (
                application_no, idempotency_key, window_no, bridge,
                period_start, period_end, period_start_ts, period_end_ts, period_label,
                reason, reason_raw, applicant, owner,
                expected_count, received_count, accepted_count, rejected_count,
                assessment, receipt_no, receipt, state, caliber_version,
                content_fingerprint, closed_at, closed_at_text, created_at, updated_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                app_no, idem_key, window["window_no"], bridge,
                window["period_start"], window["period_end"], start_ts, end_ts,
                window["period_label"], reason_code, str(data.get("reason") or ""),
                str(data.get("applicant") or "").strip(), str(data.get("owner") or "").strip(),
                expected, received, accepted, rejected,
                json.dumps(assessment, ensure_ascii=False), receipt_no,
                json.dumps(receipt, ensure_ascii=False), "已办结", "v1",
                fingerprint, now, closed_text, now, now,
            ),
        )

        # 结案时的证据快照（零读数状态/处置说明等），与回执一同固化。
        closing_evidence_id = f"{app_no}#closing"
        conn.execute(
            """INSERT OR IGNORE INTO gap_evidence (
                evidence_id, kind, application_no, window_no, bridge,
                period_start, period_end, period_start_ts, period_end_ts, period_label,
                source, title, arrived_at, arrived_text, payload,
                attribution, crossed_closing, created_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                closing_evidence_id, "closing_evidence", app_no, window["window_no"], bridge,
                window["period_start"], window["period_end"], start_ts, end_ts,
                window["period_label"], "值守结案", "空窗结案证据快照",
                now, closed_text, json.dumps(assessment, ensure_ascii=False),
                "attributed", 0, now,
            ),
        )

        # 质量全拒：逐条保留所拒读数依据，可按编号回溯。
        for index, item in enumerate(basis):
            basis_id = str(
                item.get("读数编号") or item.get("reading_id")
                or item.get("原始读数编号") or item.get("ref")
                or f"{app_no}-REJ-{index + 1}"
            )
            conn.execute(
                """INSERT OR IGNORE INTO gap_evidence (
                    evidence_id, kind, application_no, window_no, bridge,
                    period_start, period_end, period_start_ts, period_end_ts, period_label,
                    source, title, arrived_at, arrived_text, payload,
                    attribution, crossed_closing, created_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    f"{app_no}#rej#{index + 1}", "rejected_reading", app_no,
                    window["window_no"], bridge, window["period_start"],
                    window["period_end"], start_ts, end_ts, window["period_label"],
                    "质量拦截", f"所拒读数依据：{basis_id}", now, closed_text,
                    json.dumps(item, ensure_ascii=False), "attributed", 0, now,
                ),
            )

        # 并发场景下，证明事务可能先于结案提交：把已按同一时段登记的迟到证明关联过来，
        # 但绝不修改已写入的回执。
        linked = conn.execute(
            """UPDATE gap_evidence SET application_no=?
               WHERE window_no=? AND kind='late_certificate' AND application_no IS NULL""",
            (app_no, window["window_no"]),
        ).rowcount

        row = conn.execute(
            "SELECT * FROM gap_applications WHERE application_no=?", (app_no,)
        ).fetchone()
        result = application_public(row, conn, replayed=False)
        result["linked_prior_evidence"] = linked
        return result


def get_application(application_no: str) -> dict[str, Any] | None:
    key = str(application_no or "").strip()
    if not key:
        return None
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM gap_applications WHERE application_no=? OR receipt_no=?",
            (key, key),
        ).fetchone()
        if row is None:
            return None
        return application_public(row, conn, replayed=True)


def list_applications(
    filters: dict[str, Any] | None = None, page: int = 1, size: int = 20
) -> dict[str, Any]:
    filters = filters or {}
    page = max(1, int(page or 1))
    size = min(200, max(1, int(size or 20)))
    clauses: list[str] = []
    params: list[Any] = []

    def add_like(column: str, value: Any) -> None:
        if value not in (None, ""):
            clauses.append(f"{column} LIKE ?")
            params.append(f"%{value}%")

    add_like("application_no", filters.get("application_no") or filters.get("申请编号"))
    add_like("receipt_no", filters.get("receipt_no") or filters.get("回执编号"))
    add_like("bridge", filters.get("bridge") or filters.get("覆盖桥段") or filters.get("桥段"))
    add_like("window_no", filters.get("window_no") or filters.get("窗口编号"))
    add_like("period_label", filters.get("period_label") or filters.get("时间窗口"))
    if filters.get("state") or filters.get("status"):
        clauses.append("state = ?")
        params.append(str(filters.get("state") or filters.get("status")))
    reason_value = filters.get("reason") or filters.get("空窗原因")
    if reason_value:
        try:
            clauses.append("reason = ?")
            params.append(resolve_reason(reason_value))
        except GapError:
            add_like("reason_raw", reason_value)
    keyword = filters.get("keyword")
    if keyword:
        clauses.append(
            "(application_no LIKE ? OR receipt_no LIKE ? OR bridge LIKE ? "
            "OR period_label LIKE ? OR applicant LIKE ? OR owner LIKE ?)"
        )
        like = f"%{keyword}%"
        params.extend([like, like, like, like, like, like])

    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with database() as conn:
        total = conn.execute(
            f"SELECT COUNT(*) AS c FROM gap_applications{where}", params
        ).fetchone()["c"]
        rows = conn.execute(
            f"SELECT * FROM gap_applications{where} ORDER BY closed_at DESC, rowid DESC LIMIT ? OFFSET ?",
            [*params, size, (page - 1) * size],
        ).fetchall()
        items = [application_public(row, conn) for row in rows]
    return {"items": items, "total": total, "page": page, "size": size}


# ---------------------------------------------------------------------------
# 迟到证明 / 证据
# ---------------------------------------------------------------------------

def _evidence_payload(data: dict[str, Any]) -> dict[str, Any]:
    normalized = {
        key: data.get(key)
        for key in (
            "bridge", "window_no", "period_start", "period_end", "period_label",
            "expected_count", "received_count", "accepted_count",
            "rejected_count", "rejected_readings", "source", "title", "note",
        )
        if data.get(key) not in (None, "", [], {})
    }
    return {"normalized": normalized, "raw": data.get("_raw", {}), "extra": data.get("_extra", {})}


def register_evidence(payload: dict[str, Any]) -> dict[str, Any]:
    """登记网关处理证明等证据；按真实采集时段归属，绝不改写原回执。"""
    data = normalize_payload(payload)
    kind = resolve_evidence_kind(data.get("kind"))
    ev_id = str(data.get("evidence_id") or "").strip() or _new_no("GAP-EV")

    with database() as conn:
        existing = conn.execute(
            "SELECT * FROM gap_evidence WHERE evidence_id=?", (ev_id,)
        ).fetchone()
        if existing is not None:
            result = evidence_public(existing, replayed=True)
            result["receipt_unchanged"] = True
            result["message"] = "同一证明编号重复登记，返回原证据记录，未重复归属"
            return result

        window = None
        if str(data.get("window_no") or "").strip():
            window = conn.execute(
                "SELECT * FROM gap_windows WHERE window_no=?", (str(data["window_no"]).strip(),)
            ).fetchone()
        if window is None:
            window = match_window(conn, data)

        app = None
        app_ref = str(data.get("application_no") or "").strip()
        if app_ref:
            app = conn.execute(
                "SELECT * FROM gap_applications WHERE application_no=? OR receipt_no=?",
                (app_ref, app_ref),
            ).fetchone()

        routing_note = ""
        if window is not None:
            window_app = conn.execute(
                "SELECT * FROM gap_applications WHERE window_no=? ORDER BY closed_at DESC LIMIT 1",
                (window["window_no"],),
            ).fetchone()
            if app is not None and window_app is not None and app["application_no"] != window_app["application_no"]:
                routing_note = (
                    f"证明的真实采集时段归属窗口 {window['window_no']}"
                    f"（办结申请 {window_app['application_no']}），"
                    f"与指定申请 {app['application_no']} 所属窗口 {app['window_no']} 不同；"
                    "已按真实采集时段独立归属，未计入另一窗口"
                )
                app = window_app
            elif app is None:
                app = window_app
        elif app is not None:
            window = conn.execute(
                "SELECT * FROM gap_windows WHERE window_no=?", (app["window_no"],)
            ).fetchone()

        now = time.time()
        arrived_ts = parse_time(data.get("arrived_at"))
        if arrived_ts is None:
            arrived_ts = now
        arrived_text = str(data.get("arrived_at") or "") or _iso(now)
        closed_ts = app["closed_at"] if app is not None else None

        crossed = _truthy(data.get("crossed"))
        if kind == "late_certificate":
            # 证明在结案事务之后登记，系统顺序上即“迟到”；客户端显式到达时刻更晚亦可判定。
            if app is not None and now >= float(closed_ts or 0):
                crossed = True
            if closed_ts is not None and arrived_ts is not None and arrived_ts > float(closed_ts):
                crossed = True

        attribution = "attributed" if window is not None else "unmatched"
        payload_json = json.dumps(_evidence_payload(data), ensure_ascii=False)
        start_ts, end_ts = (window["period_start_ts"], window["period_end_ts"]) if window is not None else _coordinates(data)[:2]
        conn.execute(
            """INSERT INTO gap_evidence (
                evidence_id, kind, application_no, window_no, bridge,
                period_start, period_end, period_start_ts, period_end_ts, period_label,
                source, title, arrived_at, arrived_text, payload,
                attribution, crossed_closing, created_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                ev_id, kind, app["application_no"] if app else None,
                window["window_no"] if window else (str(data.get("window_no") or "") or None),
                window["bridge"] if window else str(data.get("bridge") or ""),
                window["period_start"] if window else str(data.get("period_start") or ""),
                window["period_end"] if window else str(data.get("period_end") or ""),
                start_ts, end_ts,
                window["period_label"] if window else str(data.get("period_label") or data.get("time_window") or ""),
                str(data.get("source") or "网关"),
                str(data.get("title") or ("迟到处理证明" if kind == "late_certificate" else "证据")),
                arrived_ts, arrived_text, payload_json, attribution,
                1 if crossed else 0, now,
            ),
        )

        correction = None
        if kind == "late_certificate" and app is not None and crossed:
            correction_no = _new_no("GAP-CR")
            assignee = str(data.get("owner") or app["owner"] or "").strip()
            reason_text = (
                f"网关处理证明 {ev_id} 的真实采集时段为「"
                f"{(window['period_label'] if window else data.get('period_label')) or ''}」，"
                f"晚于结案点 {app['closed_at_text']}；原回执 {app['receipt_no']} 保持不变，"
                "请负责人选择：采用已核准口径（维持原快照）或应用更正生成新快照版本"
            )
            detail = json.dumps(
                {"evidence_id": ev_id, "receipt_no": app["receipt_no"],
                 "application_no": app["application_no"]},
                ensure_ascii=False,
            )
            conn.execute(
                """INSERT INTO gap_corrections
                   (correction_no, application_no, window_no, evidence_id, kind,
                    status, assignee, reason, detail, created_at, resolved_at, resolution)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    correction_no, app["application_no"], app["window_no"], ev_id,
                    "late_proof_crossed_close", "待处理", assignee, reason_text,
                    detail, now, None, "{}",
                ),
            )
            cr_row = conn.execute(
                "SELECT * FROM gap_corrections WHERE correction_no=?", (correction_no,)
            ).fetchone()
            correction = correction_public(cr_row)

        row = conn.execute("SELECT * FROM gap_evidence WHERE evidence_id=?", (ev_id,)).fetchone()
        result = evidence_public(row)
        result["replayed"] = False
        result["receipt_unchanged"] = True
        result["original_receipt_no"] = app["receipt_no"] if app is not None else None
        result["original_application_no"] = app["application_no"] if app is not None else None
        result["routing_note"] = routing_note
        result["correction"] = correction
        if attribution == "unmatched":
            result["message"] = "证明已登记，但未能按真实采集时段匹配到窗口，已挂起待负责人归属"
        elif correction is not None:
            result["message"] = "迟到证明已按真实时段归属并生成可办更正；原回执未被覆盖"
        else:
            result["message"] = "证据已追加到对应空窗，原回执保持不变"
        return result


def attach_late_evidence_to_application(
    application_no: str, payload: dict[str, Any]
) -> dict[str, Any]:
    """嵌套接口：把迟到证明直接挂到指定申请；时段不属于该窗口时拒绝错误归属。"""
    data = normalize_payload(payload)
    with database() as conn:
        app = conn.execute(
            "SELECT * FROM gap_applications WHERE application_no=? OR receipt_no=?",
            (application_no, application_no),
        ).fetchone()
        if app is None:
            raise GapError(f"结案申请 {application_no} 不存在", 404)

        # 以申请所属窗口的桥段作为约束兜底；证明自带真实时段必须与申请窗口一致。
        if not str(data.get("bridge") or "").strip():
            data["bridge"] = app["bridge"]
        # 先用证明自身时段（忽略调用方可能带的窗口编号）匹配真实窗口。
        proof_view = {**data, "bridge": data.get("bridge") or app["bridge"], "window_no": None}
        proof_window = match_window(conn, proof_view)
        if proof_window is not None and proof_window["window_no"] != app["window_no"]:
            raise GapError(
                f"迟到证明的真实采集时段属于同一桥段的另一窗口 {proof_window['window_no']}"
                f"（{proof_window['period_label']}），不能归到申请 {app['application_no']} 的窗口 "
                f"{app['window_no']}（{app['period_label']}）；请通过 /evidence 按真实时段登记",
                409,
            )
        if proof_window is None:
            period_ts, _, label, _, _ = _coordinates(data)
            if period_ts is not None:
                # 时段可解析但库中窗口坐标不完全重合：按半开区间与申请窗口校验。
                app_start, app_end = app["period_start_ts"], app["period_end_ts"]
                if app_start is not None and app_end is not None:
                    end_ts = parse_time(data.get("period_end")) or (period_ts + 8 * 3600)
                    overlaps = period_ts < app_end and end_ts > app_start
                    label_matches = bool(
                        label and norm_key(label) == norm_key(app["period_label"])
                    )
                    if not overlaps and not label_matches:
                        raise GapError(
                            "迟到证明的采集时段与该结案窗口不一致；迟到证明只能归其真实采集时段",
                            409,
                        )

    # 校验通过后，显式锚定到申请窗口，避免载荷中的窗口编号造成二次错配。
    data["window_no"] = app["window_no"]
    data["application_no"] = app["application_no"]
    data["crossed"] = True  # 对已办结申请的补登记一律按跨结案点处置
    return register_evidence(data)


def list_evidence(filters: dict[str, Any] | None = None, page: int = 1, size: int = 20) -> dict[str, Any]:
    filters = filters or {}
    page = max(1, int(page or 1))
    size = min(200, max(1, int(size or 20)))
    clauses: list[str] = []
    params: list[Any] = []
    for column, key in (
        ("application_no", "application_no"),
        ("window_no", "window_no"),
        ("bridge", "bridge"),
        ("kind", "kind"),
        ("attribution", "attribution"),
        ("evidence_id", "evidence_id"),
    ):
        value = filters.get(key)
        if value not in (None, ""):
            clauses.append(f"{column} = ?")
            params.append(str(value))
    if filters.get("crossed_closing") in (True, "true", "1", "是"):
        clauses.append("crossed_closing = 1")
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with database() as conn:
        total = conn.execute(f"SELECT COUNT(*) AS c FROM gap_evidence{where}", params).fetchone()["c"]
        rows = conn.execute(
            f"SELECT * FROM gap_evidence{where} ORDER BY created_at DESC, rowid DESC LIMIT ? OFFSET ?",
            [*params, size, (page - 1) * size],
        ).fetchall()
        items = [evidence_public(row) for row in rows]
    return {"items": items, "total": total, "page": page, "size": size}


# ---------------------------------------------------------------------------
# 更正事项
# ---------------------------------------------------------------------------

def list_corrections(filters: dict[str, Any] | None = None, page: int = 1, size: int = 20) -> dict[str, Any]:
    filters = filters or {}
    page = max(1, int(page or 1))
    size = min(200, max(1, int(size or 20)))
    clauses: list[str] = []
    params: list[Any] = []
    for column, key in (
        ("status", "status"),
        ("assignee", "assignee"),
        ("application_no", "application_no"),
        ("evidence_id", "evidence_id"),
        ("correction_no", "correction_no"),
    ):
        value = filters.get(key)
        if value not in (None, ""):
            clauses.append(f"{column} = ?")
            params.append(str(value))
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with database() as conn:
        total = conn.execute(
            f"SELECT COUNT(*) AS c FROM gap_corrections{where}", params
        ).fetchone()["c"]
        rows = conn.execute(
            f"SELECT * FROM gap_corrections{where} ORDER BY created_at DESC, rowid DESC LIMIT ? OFFSET ?",
            [*params, size, (page - 1) * size],
        ).fetchall()
        items = [correction_public(row) for row in rows]
    return {"items": items, "total": total, "page": page, "size": size}


def _adjustment_from_evidence(conn: sqlite3.Connection, cr_row: sqlite3.Row) -> dict[str, Any]:
    ev = conn.execute(
        "SELECT * FROM gap_evidence WHERE evidence_id=?", (cr_row["evidence_id"],)
    ).fetchone()
    if ev is None:
        return {}
    try:
        body = json.loads(ev["payload"] or "{}")
    except json.JSONDecodeError:
        return {}
    normalized = body.get("normalized") if isinstance(body, dict) else {}
    raw = body.get("raw") if isinstance(body, dict) else {}
    adjustment: dict[str, Any] = {}
    mappings = {
        "expected_count": ("expected_count", "expectedCount", "应采读数", "应采数", "应有读数"),
        "received_count": ("received_count", "receivedCount", "收到读数", "接收读数", "上报读数"),
        "accepted_count": (
            "accepted_count", "acceptedCount", "valid_readings", "validReadings",
            "有效读数", "处理读数", "合格读数", "通过读数", "有效条数",
        ),
        "rejected_count": (
            "rejected_count", "rejectedCount", "被拒读数", "拦截读数", "质量拦截数",
        ),
    }

    def find_value(keys: tuple[str, ...]) -> Any:
        for source in (normalized or {}, raw or {}):
            if not isinstance(source, dict):
                continue
            lookup = {norm_key(k): v for k, v in source.items()}
            for key in keys:
                value = lookup.get(norm_key(key))
                if value not in (None, ""):
                    return value
        return None

    for canonical, keys in mappings.items():
        value = find_value(keys)
        if value is not None:
            adjustment[canonical] = _as_int(value)
    readings = None
    for source in (normalized or {}, raw or {}):
        if isinstance(source, dict):
            for key in ("readings", "读数清单", "处理结果", "处理读数清单"):
                candidate = source.get(key)
                if isinstance(candidate, list):
                    readings = candidate
                    break
                if isinstance(candidate, dict) and isinstance(candidate.get("readings"), list):
                    readings = candidate["readings"]
                    break
        if readings is not None:
            break
    if isinstance(readings, list) and "accepted_count" not in adjustment:
        adjustment["accepted_count"] = len(readings)
    adjustment["source_evidence"] = ev["evidence_id"]
    return adjustment


def resolve_correction(correction_no: str, payload: dict[str, Any]) -> dict[str, Any]:
    data = normalize_payload(payload or {})
    decision = resolve_decision(data.get("decision"))
    operator = str(
        data.get("operator") or data.get("applicant") or data.get("owner") or "负责人"
    ).strip()
    note = str(data.get("note") or "").strip()

    with database() as conn:
        cr = conn.execute(
            "SELECT * FROM gap_corrections WHERE correction_no=?", (correction_no,)
        ).fetchone()
        if cr is None:
            raise GapError(f"更正事项 {correction_no} 不存在", 404)
        if cr["status"] != "待处理":
            previous = json.loads(cr["resolution"] or "{}")
            if previous.get("decision") == decision:
                return correction_public(cr, replayed=True)
            raise GapError(
                f"更正事项已处理为「{cr['status']}」，不能用不同决定重复变更", 409
            )

        now = time.time()
        adjustment = _adjustment_from_evidence(conn, cr) if decision == DECISION_APPLY else {}
        status_map = {
            DECISION_UPHOLD: "已核准口径",
            DECISION_APPLY: "已更正",
            DECISION_REJECT: "已驳回",
        }
        resolution = {
            "decision": decision,
            "decision_label": {
                DECISION_UPHOLD: "采用已核准口径，原办结回执与既有快照保持有效",
                DECISION_APPLY: "应用迟到证明更正，生成新版本覆盖率快照",
                DECISION_REJECT: "驳回该迟到证明的更正请求",
            }[decision],
            "operator": operator,
            "note": note,
            "resolved_at": now,
            "resolved_text": _iso(now),
        }
        if adjustment:
            resolution["adjustment"] = adjustment

        conn.execute(
            "UPDATE gap_corrections SET status=?, resolved_at=?, resolution=? WHERE correction_no=?",
            (status_map[decision], now, json.dumps(resolution, ensure_ascii=False), correction_no),
        )
        cr = conn.execute(
            "SELECT * FROM gap_corrections WHERE correction_no=?", (correction_no,)
        ).fetchone()
        result = correction_public(cr)
        app_no = cr["application_no"]
        window_label = cr["window_no"]

    new_snapshot = None
    if decision == DECISION_APPLY:
        new_snapshot = generate_snapshot({
            "application_numbers": [app_no],
            "caliber": CALIBER_CORRECTED,
            "operator": operator,
            "scope_label": f"更正 {correction_no} / {window_label}",
            "note": note or f"应用更正事项 {correction_no}",
        })
        with database() as conn:
            cr = conn.execute(
                "SELECT * FROM gap_corrections WHERE correction_no=?", (correction_no,)
            ).fetchone()
            resolution = json.loads(cr["resolution"] or "{}")
            resolution["new_snapshot_no"] = new_snapshot["snapshot_no"]
            conn.execute(
                "UPDATE gap_corrections SET resolution=? WHERE correction_no=?",
                (json.dumps(resolution, ensure_ascii=False), correction_no),
            )
            cr = conn.execute(
                "SELECT * FROM gap_corrections WHERE correction_no=?", (correction_no,)
            ).fetchone()
        result = correction_public(cr)
        result["new_snapshot"] = new_snapshot

    result["message"] = {
        DECISION_UPHOLD: "已按已核准口径结案更正事项：原回执与统计口径未被迟到证明改写",
        DECISION_APPLY: "已应用更正并生成新版本统计快照；原办结回执仍保留首次口径",
        DECISION_REJECT: "已驳回该更正事项，迟到证明继续作为补充证据留存",
    }[decision]
    return result


# ---------------------------------------------------------------------------
# 覆盖率统计快照
# ---------------------------------------------------------------------------

def _scope_period_match(row: sqlite3.Row, start_ts: float | None, end_ts: float | None, label: str | None) -> bool:
    if start_ts is not None and end_ts is not None:
        ws, we = row["period_start_ts"], row["period_end_ts"]
        if ws is not None and we is not None:
            # 半开区间 [start, end)：相邻班次在交接点相接不算重叠，
            # 保证按某一窗口精确时段过滤时不会带上相邻的另一段窗口。
            return start_ts < we and end_ts > ws
        if parse_time(row["period_start"]) is not None:
            rs, re_ = parse_time(row["period_start"]), parse_time(row["period_end"])
            if rs is not None:
                re_ = re_ or (rs + 8 * 3600)
                return start_ts < re_ and end_ts > rs
    if label:
        needle = norm_key(label)
        haystack = norm_key(
            f"{row['bridge']} {row['period_label']} {row['period_start']} {row['period_end']}"
        )
        if needle and (needle in haystack or haystack in needle):
            return True
        date_ts = date_prefix_ts(label)
        if date_ts is not None and row["period_start_ts"] is not None:
            return abs(date_ts - row["period_start_ts"]) < 86400
    return start_ts is None and not label


def _coverage_item(conn: sqlite3.Connection, row: sqlite3.Row, caliber: str) -> dict[str, Any]:
    try:
        assessment = json.loads(row["assessment"] or "{}")
    except json.JSONDecodeError:
        assessment = {}
    counts = assessment.get("counts") or {}
    expected = _as_int(counts.get("expected", row["expected_count"]))
    received = _as_int(counts.get("received", row["received_count"]))
    accepted = _as_int(counts.get("accepted", row["accepted_count"]))
    rejected = _as_int(counts.get("rejected", row["rejected_count"]))

    adjustments: list[dict[str, Any]] = []
    if caliber == CALIBER_CORRECTED:
        for cr in conn.execute(
            "SELECT * FROM gap_corrections WHERE application_no=? AND status='已更正' ORDER BY resolved_at ASC",
            (row["application_no"],),
        ).fetchall():
            resolution = json.loads(cr["resolution"] or "{}")
            adjustment = resolution.get("adjustment") or {}
            if adjustment:
                if "expected_count" in adjustment:
                    expected = adjustment["expected_count"]
                if "received_count" in adjustment:
                    received = adjustment["received_count"]
                if "accepted_count" in adjustment:
                    accepted = adjustment["accepted_count"]
                if "rejected_count" in adjustment:
                    rejected = adjustment["rejected_count"]
            adjustments.append({
                "correction_no": cr["correction_no"],
                "更正编号": cr["correction_no"],
                "adjustment": adjustment,
                "applied": bool(adjustment),
            })

    reason_code = row["reason"]
    excluded = reason_code == REASON_PLANNED
    if excluded:
        denominator_units = 0
        numerator_units = 0
    else:
        denominator_units = expected if expected > 0 else max(received, rejected, 1)
        numerator_units = accepted

    basis = assessment.get("rejected_basis") or []
    return {
        "application_no": row["application_no"],
        "申请编号": row["application_no"],
        "receipt_no": row["receipt_no"],
        "回执编号": row["receipt_no"],
        "window_no": row["window_no"],
        "窗口编号": row["window_no"],
        "bridge": row["bridge"],
        "覆盖桥段": row["bridge"],
        "period_label": row["period_label"],
        "时间窗口": row["period_label"],
        "reason_code": reason_code,
        "reason": REASON_LABELS.get(reason_code, reason_code),
        "空窗原因": REASON_LABELS.get(reason_code, reason_code),
        "reason_short": REASON_SHORT.get(reason_code, reason_code),
        "expected_count": expected,
        "应采读数": expected,
        "received_count": received,
        "收到读数": received,
        "accepted_count": accepted,
        "有效读数": accepted,
        "rejected_count": rejected,
        "被拒读数": rejected,
        "rejected_basis": basis,
        "所拒读数依据": basis,
        "excluded_from_denominator": excluded,
        "应采分母排除": excluded,
        "denominator_units": denominator_units,
        "numerator_units": numerator_units,
        "adjustments": adjustments,
        "corrected": bool(adjustments),
    }


def _build_coverage(conn: sqlite3.Connection, data: dict[str, Any]) -> dict[str, Any]:
    caliber = resolve_caliber(data.get("caliber"))
    refs = split_refs(data.get("application_numbers"))
    bridge = str(data.get("bridge") or "").strip()
    scope_label = str(
        data.get("scope_label") or data.get("stat_period") or data.get("time_window") or ""
    ).strip()
    start_ts = parse_time(data.get("period_start"))
    end_ts = parse_time(data.get("period_end"))
    if end_ts is None and start_ts is not None:
        end_ts = start_ts + 8 * 3600

    rows = conn.execute(
        "SELECT * FROM gap_applications ORDER BY closed_at ASC, rowid ASC"
    ).fetchall()
    selected: list[sqlite3.Row] = []
    missing_refs: list[str] = []
    if refs:
        ref_set = set(refs)
        found_keys: set[str] = set()
        for row in rows:
            if row["application_no"] in ref_set or row["receipt_no"] in ref_set:
                selected.append(row)
                found_keys.add(row["application_no"])
                found_keys.add(row["receipt_no"])
        missing_refs = [ref for ref in refs if ref not in found_keys]
        if not selected:
            raise GapError(f"未找到关联的空窗办结凭据：{'、'.join(refs)}", 404)
    else:
        nb = norm_key(bridge)
        for row in rows:
            if nb:
                rb = norm_key(row["bridge"])
                if not (nb == rb or nb in rb or rb in nb):
                    continue
            if not _scope_period_match(row, start_ts, end_ts, scope_label or None):
                continue
            selected.append(row)

    items = [_coverage_item(conn, row, caliber) for row in selected]
    planned_items = [item for item in items if item["excluded_from_denominator"]]
    in_scope = [item for item in items if not item["excluded_from_denominator"]]

    denominator = sum(item["denominator_units"] for item in in_scope)
    numerator = sum(item["numerator_units"] for item in in_scope)
    expected_readings = sum(item["expected_count"] for item in in_scope)
    received_readings = sum(item["received_count"] for item in in_scope)
    accepted_readings = sum(item["accepted_count"] for item in in_scope)
    rejected_readings = sum(item["rejected_count"] for item in in_scope)
    reading_level = any(
        item["expected_count"] > 0 or item["received_count"] > 0 or item["rejected_count"] > 0
        for item in in_scope
    )
    window_denominator = len(in_scope)
    window_covered = sum(1 for item in in_scope if item["accepted_count"] > 0)
    rate = round(numerator / denominator, 6) if denominator > 0 else None
    window_rate = round(window_covered / window_denominator, 6) if window_denominator else None

    app_nos = [row["application_no"] for row in selected]
    pending = conn.execute(
        "SELECT COUNT(*) AS c FROM gap_corrections WHERE status='待处理' AND application_no IN ("
        + ",".join("?" * len(app_nos))
        + ")",
        app_nos or ["__none__"],
    ).fetchone()["c"] if app_nos else 0

    credentials = [
        {
            "application_no": item["application_no"],
            "申请编号": item["application_no"],
            "receipt_no": item["receipt_no"],
            "回执编号": item["receipt_no"],
            "reason": item["reason"],
            "空窗原因": item["空窗原因"],
            "bridge": item["bridge"],
            "覆盖桥段": item["覆盖桥段"],
            "period_label": item["period_label"],
            "时间窗口": item["时间窗口"],
            "caliber_version": "v1",
        }
        for item in items
    ]

    scope_text = scope_label or bridge or "全部监测窗口"
    body = {
        "caliber": caliber,
        "口径": {"approved": "已核准口径（首次办结回执）", "corrected": "更正后口径（含已应用更正）"}[caliber],
        "scope_label": scope_text,
        "统计时段": scope_text,
        "bridge": bridge,
        "覆盖桥段": bridge,
        "period_start": str(data.get("period_start") or ""),
        "period_end": str(data.get("period_end") or ""),
        "unit": "reading" if reading_level else "window",
        "计量单位": "读数条数" if reading_level else "窗口数",
        "denominator": denominator,
        "应采分母": denominator,
        "numerator": numerator,
        "实际覆盖": numerator,
        "coverage_rate": rate,
        "实际覆盖率": rate,
        "coverage_percent": round(rate * 100, 2) if rate is not None else None,
        "覆盖率百分比": f"{rate * 100:.2f}%" if rate is not None else "无应采窗口",
        "window_denominator": window_denominator,
        "窗口应采数": window_denominator,
        "window_covered": window_covered,
        "窗口覆盖数": window_covered,
        "window_coverage_rate": window_rate,
        "窗口覆盖率": window_rate,
        "reading_totals": {
            "expected": expected_readings,
            "received": received_readings,
            "accepted": accepted_readings,
            "rejected": rejected_readings,
        },
        "读数合计": {
            "应采读数": expected_readings,
            "收到读数": received_readings,
            "有效读数": accepted_readings,
            "被拒读数": rejected_readings,
        },
        "reason_counts": {
            REASON_PLANNED: len(planned_items),
            REASON_NO_DATA: sum(1 for i in items if i["reason_code"] == REASON_NO_DATA),
            REASON_QUALITY: sum(1 for i in items if i["reason_code"] == REASON_QUALITY),
        },
        "原因窗口数": {
            "计划停采（排除分母）": len(planned_items),
            "未收到数据（漏报保留）": sum(1 for i in items if i["reason_code"] == REASON_NO_DATA),
            "全部被质量拦截（保留依据）": sum(1 for i in items if i["reason_code"] == REASON_QUALITY),
        },
        "planned_stopped_excluded": len(planned_items),
        "计划停采排除数": len(planned_items),
        "missing_report_kept": sum(1 for i in items if i["reason_code"] == REASON_NO_DATA),
        "quality_rejected_kept": sum(1 for i in items if i["reason_code"] == REASON_QUALITY),
        "pending_corrections": pending,
        "待办更正": pending,
        "denominator_rule": (
            "应采分母 = 未收到数据 + 全部被质量拦截等需采集窗口；"
            "明确计划停采的窗口一律排除，不漏报时段保留在分母"
        ),
        "分母口径说明": (
            "覆盖率统计消费空窗办结凭据：计划停采窗口不计入应采分母、不算计划缺失；"
            "未收到数据按漏报保留；全部被质量拦截保留所拒读数依据并保留分母。"
            "跨结案点的迟到证明不改写已核准回执，统一进入更正事项。"
        ),
        "items": items,
        "窗口明细": items,
        "credential_refs": [item["application_no"] for item in items],
        "关联空窗凭据": credentials,
        "credentials": credentials,
        "missing_refs": missing_refs,
        "generated_by": str(data.get("operator") or data.get("applicant") or "值守人员"),
        "生成人": str(data.get("operator") or data.get("applicant") or "值守人员"),
        "note": str(data.get("note") or ""),
    }
    return body


def generate_snapshot(payload: dict[str, Any]) -> dict[str, Any]:
    data = normalize_payload(payload)
    operator = str(data.get("operator") or data.get("applicant") or "值守人员").strip()
    with database() as conn:
        body = _build_coverage(conn, data)
        snapshot_no = _new_no("GAP-COV")
        now = time.time()
        scope_key = "|".join([
            body["caliber"], body["bridge"], body["scope_label"],
            body["period_start"], body["period_end"],
            ",".join(body["credential_refs"]),
        ])
        previous = conn.execute(
            "SELECT snapshot_no, version FROM gap_snapshots WHERE scope_key=? ORDER BY version DESC LIMIT 1",
            (scope_key,),
        ).fetchone()
        version = (previous["version"] + 1) if previous else 1
        based_on = previous["snapshot_no"] if previous else None

        body.update({
            "snapshot_no": snapshot_no,
            "快照编号": snapshot_no,
            "version": version,
            "版本": version,
            "based_on": based_on,
            "基于快照": based_on,
            "created_at": now,
            "created_text": _iso(now),
            "生成时刻": _iso(now),
            "persisted": True,
        })
        conn.execute(
            """INSERT INTO gap_snapshots (
                snapshot_no, scope_key, scope_label, bridge, caliber, version, based_on,
                denominator, numerator, coverage_rate, coverage_percent, summary,
                credential_refs, created_by, created_at, created_at_text
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                snapshot_no, scope_key, body["scope_label"], body["bridge"], body["caliber"],
                version, based_on, body["denominator"], body["numerator"],
                body["coverage_rate"], body["coverage_percent"],
                json.dumps(body, ensure_ascii=False),
                json.dumps(body["credential_refs"], ensure_ascii=False),
                operator, now, body["created_text"],
            ),
        )

    _mirror_to_stats_module(body)
    return body


def compute_coverage(payload: dict[str, Any] | None = None) -> dict[str, Any]:
    """不落库的覆盖率试算（GET /coverage）。"""
    data = normalize_payload(payload or {})
    with database() as conn:
        body = _build_coverage(conn, data)
    body["persisted"] = False
    return body


def _mirror_to_stats_module(body: dict[str, Any]) -> None:
    """最佳努力把快照登记到通用 stats 模块，使既有 /api/stats 看板也能看到。"""
    try:
        from app.store import store
    except Exception:
        return
    try:
        with store.edit("stats"):
            rows = store.rows("stats")
            next_id = max((int(row.get("id", 0)) for row in rows), default=0) + 1
            rows.append({
                "id": next_id,
                "status": "已确认",
                "pending": False,
                "abnormal": body.get("reason_counts", {}).get(REASON_NO_DATA, 0)
                + body.get("reason_counts", {}).get(REASON_QUALITY, 0),
                "统计时段": body["scope_label"],
                "接收读数": str(body.get("reading_totals", {}).get("accepted", 0)),
                "异常批数": str(
                    body.get("reason_counts", {}).get(REASON_NO_DATA, 0)
                    + body.get("reason_counts", {}).get(REASON_QUALITY, 0)
                ),
                "投递成功率": body.get("覆盖率百分比") or "",
                "登记编号": body["snapshot_no"],
                "负责人": body.get("generated_by", ""),
                "生效版本": f"coverage-{body['caliber']}-v{body['version']}",
                "备注说明": (
                    f"空窗覆盖率快照：应采分母 {body['应采分母']}，实际覆盖 {body['实际覆盖']}，"
                    f"覆盖率 {body.get('覆盖率百分比')}；排除计划停采 "
                    f"{body['计划停采排除数']} 个，漏报保留 {body['missing_report_kept']} 个，"
                    f"质量全拒 {body['quality_rejected_kept']} 个；凭据 "
                    f"{','.join(body['credential_refs'])}"
                ),
            })
    except Exception:
        # 统计镜像失败不影响空窗快照主流程。
        pass


def get_snapshot(snapshot_no: str) -> dict[str, Any] | None:
    key = str(snapshot_no or "").strip()
    if not key:
        return None
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM gap_snapshots WHERE snapshot_no=?", (key,)
        ).fetchone()
        if row is None:
            return None
        try:
            return json.loads(row["summary"] or "{}")
        except json.JSONDecodeError:
            return {
                "snapshot_no": row["snapshot_no"],
                "scope_label": row["scope_label"],
                "caliber": row["caliber"],
            }


def list_snapshots(filters: dict[str, Any] | None = None, page: int = 1, size: int = 20) -> dict[str, Any]:
    filters = filters or {}
    page = max(1, int(page or 1))
    size = min(200, max(1, int(size or 20)))
    clauses: list[str] = []
    params: list[Any] = []
    if filters.get("caliber"):
        clauses.append("caliber = ?")
        params.append(resolve_caliber(filters["caliber"]))
    if filters.get("bridge"):
        clauses.append("bridge LIKE ?")
        params.append(f"%{filters['bridge']}%")
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with database() as conn:
        total = conn.execute(
            f"SELECT COUNT(*) AS c FROM gap_snapshots{where}", params
        ).fetchone()["c"]
        rows = conn.execute(
            f"SELECT * FROM gap_snapshots{where} ORDER BY created_at DESC, rowid DESC LIMIT ? OFFSET ?",
            [*params, size, (page - 1) * size],
        ).fetchall()
        items = []
        for row in rows:
            try:
                items.append(json.loads(row["summary"] or "{}"))
            except json.JSONDecodeError:
                items.append({"snapshot_no": row["snapshot_no"]})
    return {"items": items, "total": total, "page": page, "size": size}


def overview() -> dict[str, Any]:
    with database() as conn:
        app_total = conn.execute("SELECT COUNT(*) AS c FROM gap_applications").fetchone()["c"]
        reason_rows = conn.execute(
            "SELECT reason, COUNT(*) AS c FROM gap_applications GROUP BY reason"
        ).fetchall()
        evidence_total = conn.execute("SELECT COUNT(*) AS c FROM gap_evidence").fetchone()["c"]
        late_total = conn.execute(
            "SELECT COUNT(*) AS c FROM gap_evidence WHERE kind='late_certificate'"
        ).fetchone()["c"]
        pending = conn.execute(
            "SELECT COUNT(*) AS c FROM gap_corrections WHERE status='待处理'"
        ).fetchone()["c"]
        snapshot_total = conn.execute("SELECT COUNT(*) AS c FROM gap_snapshots").fetchone()["c"]
        window_total = conn.execute("SELECT COUNT(*) AS c FROM gap_windows").fetchone()["c"]
        latest = conn.execute(
            "SELECT summary FROM gap_snapshots ORDER BY created_at DESC LIMIT 1"
        ).fetchone()
    by_reason = {code: 0 for code in REASON_LABELS}
    for row in reason_rows:
        by_reason[row["reason"]] = row["c"]
    latest_snapshot = None
    if latest:
        try:
            latest_snapshot = json.loads(latest["summary"])
        except json.JSONDecodeError:
            latest_snapshot = None
    return {
        "windows": window_total,
        "窗口数": window_total,
        "applications": app_total,
        "已办结空窗": app_total,
        "by_reason": by_reason,
        "原因分布": {REASON_LABELS[k]: v for k, v in by_reason.items()},
        "evidence": evidence_total,
        "证据总数": evidence_total,
        "late_certificates": late_total,
        "迟到证明": late_total,
        "pending_corrections": pending,
        "待办更正": pending,
        "snapshots": snapshot_total,
        "统计快照": snapshot_total,
        "latest_snapshot": latest_snapshot,
        "latest_coverage_rate": latest_snapshot.get("coverage_rate") if latest_snapshot else None,
    }


# ---------------------------------------------------------------------------
# HTTP 路由：同一组处理函数按多组前缀暴露，兼容不同命名习惯
# ---------------------------------------------------------------------------

def _gap_error(exc: GapError) -> HTTPException:
    return HTTPException(status_code=exc.status_code, detail=exc.message)


def api_submit(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    try:
        return submit_application(payload)
    except GapError as exc:
        raise _gap_error(exc) from exc


def api_list_applications(
    request: Request,
    page: int = Query(default=1, ge=1),
    size: int = Query(default=20, ge=1, le=200),
) -> dict[str, Any]:
    return list_applications(dict(request.query_params), page=page, size=size)


def api_get_application(application_no: str) -> dict[str, Any]:
    result = get_application(application_no)
    if result is None:
        raise HTTPException(status_code=404, detail=f"结案申请 {application_no} 不存在")
    return result


def api_query_application(request: Request) -> dict[str, Any]:
    key = request.query_params.get("application_no") or request.query_params.get("申请编号") or ""
    result = get_application(key)
    if result is None:
        raise HTTPException(status_code=404, detail=f"结案申请 {key} 不存在")
    return result


def api_attach_late(application_no: str, payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    try:
        return attach_late_evidence_to_application(application_no, payload)
    except GapError as exc:
        raise _gap_error(exc) from exc


def api_register_evidence(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    try:
        return register_evidence(payload)
    except GapError as exc:
        raise _gap_error(exc) from exc


def api_list_evidence(
    request: Request,
    page: int = Query(default=1, ge=1),
    size: int = Query(default=20, ge=1, le=200),
) -> dict[str, Any]:
    return list_evidence(dict(request.query_params), page=page, size=size)


def api_register_window(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    try:
        return register_window(payload)
    except GapError as exc:
        raise _gap_error(exc) from exc


def api_list_windows(request: Request) -> list[dict[str, Any]]:
    return list_windows(dict(request.query_params))


def api_list_corrections(
    request: Request,
    page: int = Query(default=1, ge=1),
    size: int = Query(default=20, ge=1, le=200),
) -> dict[str, Any]:
    return list_corrections(dict(request.query_params), page=page, size=size)


def api_resolve_correction(
    correction_no: str, payload: dict[str, Any] = Body(default_factory=dict)
) -> dict[str, Any]:
    try:
        return resolve_correction(correction_no, payload)
    except GapError as exc:
        raise _gap_error(exc) from exc


def api_create_snapshot(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    try:
        return generate_snapshot(payload)
    except GapError as exc:
        raise _gap_error(exc) from exc


def api_list_snapshots(
    request: Request,
    page: int = Query(default=1, ge=1),
    size: int = Query(default=20, ge=1, le=200),
) -> dict[str, Any]:
    return list_snapshots(dict(request.query_params), page=page, size=size)


def api_get_snapshot(snapshot_no: str) -> dict[str, Any]:
    result = get_snapshot(snapshot_no)
    if result is None:
        raise HTTPException(status_code=404, detail=f"统计快照 {snapshot_no} 不存在")
    return result


def api_coverage_preview(request: Request) -> dict[str, Any]:
    return compute_coverage(dict(request.query_params))


def api_overview() -> dict[str, Any]:
    return overview()


def build_gap_router(prefix: str) -> APIRouter:
    """构造一组完整的空窗结案路由（每个前缀一份独立路由，避免前缀叠加）。"""
    router = APIRouter(prefix=prefix, tags=["监测空窗结案"])
    # 结案申请：提交 / 列表 / 凭原申请编号重复查询 / 嵌套迟到证明
    router.add_api_route("/applications", api_submit, methods=["POST"], summary="提交空窗结案申请（区分原因，幂等）")
    router.add_api_route("/applications", api_list_applications, methods=["GET"], summary="查询空窗结案申请列表")
    router.add_api_route("/applications/{application_no}", api_get_application, methods=["GET"], summary="凭原申请编号重复查询原回执")
    router.add_api_route("/applications/{application_no}/late-evidence", api_attach_late, methods=["POST"], summary="向指定申请补登迟到证明（校验真实时段）")
    router.add_api_route("/close", api_submit, methods=["POST"], summary="空窗结案（/close 别名）")
    router.add_api_route("/closures", api_submit, methods=["POST"], summary="空窗结案（/closures 别名）")
    router.add_api_route("/closures/{application_no}", api_get_application, methods=["GET"], summary="按申请编号查询结案回执")
    router.add_api_route("/receipts/{application_no}", api_get_application, methods=["GET"], summary="按原申请编号查询不可变回执")
    router.add_api_route("/query", api_query_application, methods=["GET"], summary="按申请编号查询（query 参数）")
    # 窗口
    router.add_api_route("/windows", api_register_window, methods=["POST"], summary="登记监测窗口")
    router.add_api_route("/windows", api_list_windows, methods=["GET"], summary="列出监测窗口")
    # 证据 / 迟到证明
    router.add_api_route("/evidence", api_register_evidence, methods=["POST"], summary="登记证据（网关迟到处理证明按真实时段归属）")
    router.add_api_route("/evidence", api_list_evidence, methods=["GET"], summary="列出证据")
    router.add_api_route("/late-proofs", api_register_evidence, methods=["POST"], summary="登记迟到证明（别名）")
    # 更正
    router.add_api_route("/corrections", api_list_corrections, methods=["GET"], summary="列出可办更正事项")
    router.add_api_route("/corrections/{correction_no}/resolve", api_resolve_correction, methods=["POST"], summary="负责人处理更正（维持口径/应用更正/驳回）")
    # 快照与覆盖率
    router.add_api_route("/snapshots", api_create_snapshot, methods=["POST"], summary="消费空窗办结凭据生成覆盖率统计快照")
    router.add_api_route("/snapshots", api_list_snapshots, methods=["GET"], summary="列出统计快照")
    router.add_api_route("/snapshots/{snapshot_no}", api_get_snapshot, methods=["GET"], summary="查看统计快照")
    router.add_api_route("/coverage", api_coverage_preview, methods=["GET"], summary="按办结凭据试算覆盖率（不落库）")
    router.add_api_route("/coverage-snapshots", api_create_snapshot, methods=["POST"], summary="生成覆盖率快照（别名）")
    router.add_api_route("/coverage-snapshots", api_list_snapshots, methods=["GET"], summary="列出覆盖率快照（别名）")
    router.add_api_route("/overview", api_overview, methods=["GET"], summary="空窗结案看板概览")
    return router


# 多组前缀兼容不同调用方的路径习惯；全部在通用资源路由之前注册。
GAP_PREFIXES = (
    "/api/gap-closure",
    "/api/gap_closure",
    "/api/gap-close",
    "/api/gap_close",
    "/api/gap-closes",
    "/api/gap-closures",
    "/api/gaps",
    "/api/gap",
)
gap_routers = [build_gap_router(prefix) for prefix in GAP_PREFIXES]
router = gap_routers[0]


# 常见命名的函数别名，方便按不同习惯直接导入领域服务。
close_gap = submit_application
create_gap_closure = submit_application
submit_gap_closure = submit_application
close_window_gap = submit_application
query_gap_closure = get_application
get_gap_closure = get_application
list_gap_closures = list_applications
add_late_evidence = register_evidence
register_late_certificate = register_evidence
create_coverage_snapshot = generate_snapshot
generate_coverage_snapshot = generate_snapshot
build_coverage_snapshot = generate_snapshot
get_coverage_snapshot = get_snapshot
list_coverage_snapshots = list_snapshots
resolve_gap_correction = resolve_correction
gap_overview = overview

# 覆盖率专项前缀：/api/coverage/...
coverage_router = APIRouter(prefix="/api/coverage", tags=["覆盖率快照"])
coverage_router.add_api_route("/snapshots", api_create_snapshot, methods=["POST"], summary="生成覆盖率快照")
coverage_router.add_api_route("/snapshots", api_list_snapshots, methods=["GET"], summary="列出覆盖率快照")
coverage_router.add_api_route("/snapshots/{snapshot_no}", api_get_snapshot, methods=["GET"], summary="查看覆盖率快照")
coverage_router.add_api_route("/", api_coverage_preview, methods=["GET"], summary="试算覆盖率")

# 与既有 stats 模块衔接的桥接路径：/api/stats/gap-coverage-snapshots
stats_bridge_router = APIRouter(prefix="/api/stats", tags=["统计快照"])
stats_bridge_router.add_api_route(
    "/gap-coverage-snapshots", api_create_snapshot, methods=["POST"],
    summary="消费空窗办结凭据生成覆盖率快照",
)
stats_bridge_router.add_api_route(
    "/gap-coverage-snapshots", api_list_snapshots, methods=["GET"],
    summary="列出空窗覆盖率快照",
)
