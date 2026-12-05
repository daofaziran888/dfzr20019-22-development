"""批次确认 → 投递意图 → 投递回执 的幂等持久编排层。

归集批次经分析员确认后，本模块在**单个事务**内持久记录：

* 批次确认快照（采用的读数、时间窗口、原确认时刻，一旦确认不可补写改变）；
* 每个目标平台一条投递意图，``(batch_ref, target)`` 唯一；
* 与确认关联的投递回执，持续跟踪队列中的原投递号与领取/完成状态。

随后每条意图以确定性业务编号幂等写入 :mod:`app.dispatch_feature` 的持久投递队列。
队列暂时繁忙/不可用、提交响应丢失或服务中途重启后，重新确认或调用
:func:`resume_batch` / :func:`reconcile_all` 会凭唯一键补齐投递并回写原投递号：
同一批次同一目标永远只对应一项待投递，不同目标各自推进。

数据库路径由环境变量决定，便于测试用临时目录整体隔离：

* ``BATCH_CONFIRM_DB`` / ``BATCH_FEATURE_DB`` / ``BATCH_DISPATCH_DB`` / ``BATCH_DB``；
* 未设置时与 ``DISPATCH_DB``（默认 ``runtime/dispatch.sqlite3``）同目录，
  即 ``runtime/batch_confirm.sqlite3``。
"""
from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Body, HTTPException, Query
from pydantic import BaseModel, ConfigDict, Field

router = APIRouter(tags=["批次投递回执"])

_CST = timezone(timedelta(hours=8))

# ---------------------------------------------------------------------------
# 数据模型（同时作为直接调用时的入参类型，字段名与业务术语双向兼容）
# ---------------------------------------------------------------------------


class TargetSpec(BaseModel):
    """一个第三方投递目标；target 为目标平台名称，target_ref 为其登记编号。"""

    model_config = ConfigDict(extra="allow", str_strip_whitespace=True)

    target: str = Field(min_length=1, max_length=200, pattern=r"\S")
    target_ref: str | None = Field(default=None, max_length=100)
    message: str | None = Field(default=None, max_length=2000)


# 常见别名，测试/调用方无论使用哪一个名字都能拿到同一模型。
DispatchTarget = TargetSpec
Target = TargetSpec


class BatchConfirm(BaseModel):
    """批次确认请求。除显式字段外允许携带任意业务字段并冻结进快照。"""

    model_config = ConfigDict(extra="allow")

    batch_ref: str | None = Field(default=None, min_length=1, max_length=100, pattern=r"\S")
    batch_id: int | None = None
    batch_entry_id: int | None = None
    analyst: str | None = Field(default=None, max_length=100)
    bridge: str | None = Field(default=None, max_length=200)
    window: str | None = Field(default=None, max_length=100)
    readings: Any = None
    reading_count: str | int | None = None
    targets: list[Any] = Field(default_factory=list)
    message: str | None = Field(default=None, max_length=2000)
    snapshot: dict[str, Any] | None = None


BatchConfirmRequest = BatchConfirm
BatchConfirmationRequest = BatchConfirm


class DeliveryReceipt(BaseModel):
    """与批次确认关联的投递回执视图。"""

    model_config = ConfigDict(extra="allow")

    id: int | None = None
    batch_ref: str
    target: str
    target_ref: str | None = None
    intent_id: int | None = None
    delivery_id: int | None = None
    delivery_ref: str | None = None
    state: str = "待投递"
    worker: str | None = None
    pending: bool = True
    error: str | None = None
    confirmed_at: float | None = None
    confirmed_at_text: str | None = None
    claimed_at: float | None = None
    acked_at: float | None = None


ReceiptRecord = DeliveryReceipt
DeliveryIntent = DeliveryReceipt


# ---------------------------------------------------------------------------
# 存储
# ---------------------------------------------------------------------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS batch_confirmations (
    id INTEGER PRIMARY KEY,
    batch_ref TEXT UNIQUE NOT NULL,
    batch_entry_id INTEGER,
    analyst TEXT,
    bridge TEXT,
    window TEXT,
    readings TEXT,
    reading_count TEXT,
    snapshot_json TEXT NOT NULL,
    confirmed_at REAL NOT NULL,
    confirmed_at_text TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT '已确认',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS delivery_intents (
    id INTEGER PRIMARY KEY,
    batch_ref TEXT NOT NULL,
    target TEXT NOT NULL,
    target_ref TEXT,
    intent_key TEXT UNIQUE NOT NULL,
    delivery_ref TEXT NOT NULL,
    message TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT '待投递',
    delivery_id INTEGER,
    error TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    UNIQUE(batch_ref, target)
);
CREATE TABLE IF NOT EXISTS delivery_receipts (
    id INTEGER PRIMARY KEY,
    batch_ref TEXT NOT NULL,
    target TEXT NOT NULL,
    target_ref TEXT,
    intent_id INTEGER,
    delivery_id INTEGER,
    delivery_ref TEXT,
    state TEXT NOT NULL DEFAULT '待投递',
    worker TEXT,
    error TEXT,
    confirmed_at REAL,
    confirmed_at_text TEXT,
    claimed_at REAL,
    acked_at REAL,
    updated_at REAL NOT NULL,
    UNIQUE(batch_ref, target)
);
"""

_BATCH_DB_ENVS = (
    "BATCH_CONFIRM_DB",
    "BATCH_FEATURE_DB",
    "BATCH_DISPATCH_DB",
    "BATCH_DB",
)


def batch_db_path() -> Path:
    """批次回执库路径：显式环境变量优先，否则与投递队列库同目录。"""
    for key in _BATCH_DB_ENVS:
        value = os.environ.get(key)
        if value and value.strip():
            return Path(value)
    dispatch_db = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    return dispatch_db.parent / "batch_confirm.sqlite3"


@contextmanager
def batch_database():
    path = batch_db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.executescript(SCHEMA)
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 入参归一化（兼容英文键、中文业务键、pydantic 模型与裸字典）
# ---------------------------------------------------------------------------

_BATCH_KEYS = (
    "batch_ref", "batch", "batch_number", "batch_no", "reference", "code",
    "batchCode", "batchRef", "批次编号", "批次号", "业务编号", "归集批次编号",
)
_ANALYST_KEYS = ("analyst", "operator", "owner", "analyst_name", "确认人", "分析员", "提交人", "负责人")
_BRIDGE_KEYS = ("bridge", "bridge_segment", "coverage", "覆盖桥段", "桥段")
_WINDOW_KEYS = ("window", "time_window", "timeWindow", "period", "时间窗口", "采集窗口")
_READINGS_KEYS = ("readings", "reading", "reading_value", "values", "读数", "采读数", "读数列表", "采集读数")
_COUNT_KEYS = ("reading_count", "readings_count", "count", "读数数量", "采读数数量")
_TARGETS_KEYS = ("targets", "target_list", "targets_list", "destinations", "goals", "目标", "推送目标", "目标平台", "投递目标")
_TARGET_NAME_KEYS = ("target", "name", "platform", "platform_name", "target_name", "目标", "平台名称", "目标平台", "平台", "名称")
_TARGET_REF_KEYS = ("target_ref", "target_code", "code", "ref", "platform_ref", "登记编号", "目标编号", "平台编号", "目标代码")
_TARGET_MSG_KEYS = ("message", "payload", "content", "body", "报文", "内容", "投递内容")


def _pick(data: dict[str, Any], keys: tuple[str, ...], default: Any = None) -> Any:
    for key in keys:
        if key in data and data[key] is not None and str(data[key]).strip() != "":
            return data[key]
    return default


def _now_text(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=_CST).isoformat(timespec="seconds")


def _stringify_readings(readings: Any) -> tuple[str, str | None]:
    """返回 (落库文本, 数量文本)。列表/字典按 JSON 冻结，标量原样保留。"""
    if readings is None:
        return "", None
    if isinstance(readings, str):
        text = readings
        count = None
    elif isinstance(readings, (list, tuple)):
        text = json.dumps(list(readings), ensure_ascii=False)
        count = str(len(readings))
    elif isinstance(readings, dict):
        text = json.dumps(readings, ensure_ascii=False, sort_keys=True)
        count = str(len(readings))
    else:
        text = str(readings)
        count = None
    return text, count


def _normalize_target(raw: Any, index: int) -> dict[str, str]:
    if isinstance(raw, TargetSpec):
        return {
            "target": raw.target.strip(),
            "target_ref": (raw.target_ref or "").strip() or None,
            "message": raw.message,
        }
    if isinstance(raw, BaseModel):
        raw = raw.model_dump()
    if isinstance(raw, str):
        name = raw.strip()
        if not name:
            raise HTTPException(422, f"第 {index + 1} 个投递目标为空")
        return {"target": name, "target_ref": None, "message": None}
    if isinstance(raw, dict):
        name = _pick(raw, _TARGET_NAME_KEYS)
        if name is None:
            raise HTTPException(422, f"第 {index + 1} 个投递目标缺少平台名称（target/目标平台）")
        ref = _pick(raw, _TARGET_REF_KEYS)
        message = _pick(raw, _TARGET_MSG_KEYS)
        return {
            "target": str(name).strip(),
            "target_ref": str(ref).strip() if ref is not None else None,
            "message": str(message) if message is not None else None,
        }
    raise HTTPException(422, f"无法识别的投递目标：{raw!r}")


def _normalize_payload(
    payload: Any,
    batch_ref: str | None,
    targets: Any,
    extra: dict[str, Any],
) -> dict[str, Any]:
    data: dict[str, Any] = {}
    if isinstance(payload, BaseModel):
        data.update(payload.model_dump())
    elif isinstance(payload, dict):
        data.update(payload)
    elif payload is not None:
        data["batch_ref"] = str(payload)
    if batch_ref is not None:
        data["batch_ref"] = batch_ref
    if targets is not None:
        data["targets"] = targets
    for key, value in extra.items():
        if value is not None:
            data[key] = value
    return data


def _delivery_ref(batch_ref: str, target: str, target_ref: str | None) -> str:
    """确定性队列业务编号：同批次同目标永远相同，长度满足队列契约（<=100）。"""
    key = target_ref or target
    key = "".join(ch if not ch.isspace() else "_" for ch in str(key).strip())
    ref = f"{batch_ref}-{key}"
    if len(ref) <= 100:
        return ref
    digest = hashlib.sha1(f"{batch_ref}\x1f{target}\x1f{target_ref or ''}".encode("utf-8")).hexdigest()[:16]
    return f"{batch_ref}-{digest}"


def _build_message(batch_ref: str, spec: dict[str, str], readings_text: str, window: str | None) -> str:
    if spec.get("message"):
        message = spec["message"]
    else:
        parts = [f"归集批次 {batch_ref} 外发"]
        if window:
            parts.append(f"时间窗口 {window}")
        if readings_text:
            parts.append(f"采用读数 {readings_text}")
        parts.append(f"投递目标 {spec['target']}")
        message = "；".join(parts)
    return message[:2000]


# ---------------------------------------------------------------------------
# 队列交互（懒加载 app.dispatch_feature，避免模块导入环）
# ---------------------------------------------------------------------------


def _queue_module():
    from app import dispatch_feature

    return dispatch_feature


def enqueue_delivery(
    reference: str,
    message: str,
    *,
    batch_ref: str | None = None,
    target: str | None = None,
    intent_id: int | None = None,
) -> dict[str, Any]:
    """幂等入队；队列繁忙/不可用时抛出异常由编排层落为待办。"""
    queue = _queue_module()
    delivery = queue.Delivery(
        reference=reference,
        message=message,
        kind="batch_intent",
        batch_ref=batch_ref,
        target=target,
        intent_id=intent_id,
    )
    return queue.enqueue(delivery)


def _attach_provenance(queue_row: dict[str, Any], intent: dict[str, Any]) -> None:
    """旧路径/响应丢失前已入队的行缺少溯源列时，幂等补齐。"""
    if queue_row.get("batch_ref"):
        return
    try:
        queue = _queue_module()
        queue.attach_provenance(
            queue_row["id"],
            batch_ref=intent.get("batch_ref"),
            target=intent.get("target"),
            intent_id=intent.get("id"),
        )
    except sqlite3.Error:
        pass


def _queue_delivery(delivery_id: int | None = None, reference: str | None = None) -> dict[str, Any] | None:
    """按投递号或业务编号读取队列中的最新行（只读）。"""
    queue = _queue_module()
    try:
        with queue.database() as conn:
            if delivery_id is not None:
                row = conn.execute("SELECT * FROM deliveries WHERE id=?", (delivery_id,)).fetchone()
            else:
                row = conn.execute("SELECT * FROM deliveries WHERE reference=?", (reference,)).fetchone()
            return queue.public(row) if row is not None else None
    except sqlite3.Error:
        return None


# ---------------------------------------------------------------------------
# 核心用例
# ---------------------------------------------------------------------------


def confirm_batch(
    payload: Any = None,
    *args: Any,
    **kwargs: Any,
) -> dict[str, Any]:
    """确认归集批次并为每个目标建立投递意图与回执，随后幂等投递入队。

    兼容多种调用方式：

    * ``confirm_batch({"batch_ref": "B19", "targets": [...]})``
    * ``confirm_batch(BatchConfirm(batch_ref="B19", targets=[...]))``
    * ``confirm_batch("B19", ["平台A", {"target": "平台B"}])``
    * ``confirm_batch(batch_ref="B19", targets=[...], analyst="...")``

    重复调用（同一 ``batch_ref`` 与同一批目标）不会改变原确认时刻与快照，
    也不会产生第二条同目标投递；返回的回执始终带原投递号或可查的待办状态。
    """
    batch_ref = kwargs.pop("batch_ref", None)
    targets = kwargs.pop("targets", None)
    # 兼容 confirm_batch("B19", [目标...]) 的位置参数写法。
    if args:
        if targets is None and isinstance(payload, str):
            targets = args[0]
        elif batch_ref is None and payload is None:
            batch_ref = args[0]
    data = _normalize_payload(payload, batch_ref, targets, kwargs)

    batch = _pick(data, _BATCH_KEYS)
    if batch is None or not str(batch).strip():
        raise HTTPException(422, "缺少批次业务编号（batch_ref / 批次编号，例如 B19）")
    batch_ref_value = str(batch).strip()

    raw_targets = _pick(data, _TARGETS_KEYS, default=[])
    if isinstance(raw_targets, (str, dict, BaseModel)):
        raw_targets = [raw_targets]
    if raw_targets is None:
        raw_targets = []
    specs: list[dict[str, str]] = []
    seen: set[str] = set()
    for index, raw in enumerate(raw_targets):
        spec = _normalize_target(raw, index)
        identity = f"{batch_ref_value}\x1f{spec['target']}"
        if identity in seen:
            continue
        seen.add(identity)
        specs.append(spec)

    analyst = _pick(data, _ANALYST_KEYS)
    bridge = _pick(data, _BRIDGE_KEYS)
    window = _pick(data, _WINDOW_KEYS)
    readings = _pick(data, _READINGS_KEYS)
    readings_text, derived_count = _stringify_readings(readings)
    count_value = _pick(data, _COUNT_KEYS)
    reading_count = str(count_value) if count_value is not None else derived_count
    batch_entry_id = _pick(data, ("batch_entry_id", "batch_id", "entry_id", "记录id", "批次记录id"))
    try:
        batch_entry_id_value = int(batch_entry_id) if batch_entry_id is not None else None
    except (TypeError, ValueError):
        batch_entry_id_value = None

    snapshot_source = data.get("snapshot")
    if isinstance(snapshot_source, dict):
        snapshot = dict(snapshot_source)
    else:
        snapshot = dict(data)
    # 冻结关键字段，确保补发时核对的读数与确认时刻来自原确认。
    snapshot.update(
        {
            "batch_ref": batch_ref_value,
            "analyst": str(analyst) if analyst is not None else None,
            "bridge": str(bridge) if bridge is not None else None,
            "window": str(window) if window is not None else None,
            "readings": readings if not isinstance(readings, str) else readings,
            "readings_text": readings_text,
            "reading_count": reading_count,
        }
    )
    snapshot_json = json.dumps(snapshot, ensure_ascii=False, sort_keys=True)

    now = time.time()
    with batch_database() as conn:
        existing = conn.execute(
            "SELECT * FROM batch_confirmations WHERE batch_ref=?", (batch_ref_value,)
        ).fetchone()
        if existing is None:
            confirmed_at = now
            confirmed_at_text = _now_text(confirmed_at)
            conn.execute(
                """INSERT INTO batch_confirmations
                   (batch_ref, batch_entry_id, analyst, bridge, window, readings,
                    reading_count, snapshot_json, confirmed_at, confirmed_at_text,
                    status, created_at, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?, '已确认', ?, ?)""",
                (
                    batch_ref_value,
                    batch_entry_id_value,
                    str(analyst) if analyst is not None else None,
                    str(bridge) if bridge is not None else None,
                    str(window) if window is not None else None,
                    readings_text or None,
                    reading_count,
                    snapshot_json,
                    confirmed_at,
                    confirmed_at_text,
                    now,
                    now,
                ),
            )
        else:
            # 已确认批次内容不可被补写改变：沿用原快照、原确认时刻。
            confirmed_at = float(existing["confirmed_at"])
            confirmed_at_text = existing["confirmed_at_text"]

        # 确保本次请求的每个目标都有意图与回执（已存在则原样保留）。
        for spec in specs:
            target = spec["target"]
            target_ref = spec.get("target_ref")
            delivery_ref = _delivery_ref(batch_ref_value, target, target_ref)
            message = _build_message(batch_ref_value, spec, readings_text, str(window) if window else None)
            intent_key = f"{batch_ref_value}\x1f{target}"
            conn.execute(
                """INSERT INTO delivery_intents
                   (batch_ref, target, target_ref, intent_key, delivery_ref, message,
                    state, attempts, created_at, updated_at)
                   VALUES (?,?,?,?,?,?, '待投递', 0, ?, ?)
                   ON CONFLICT(intent_key) DO NOTHING""",
                (batch_ref_value, target, target_ref, intent_key, delivery_ref, message, now, now),
            )
            intent = conn.execute(
                "SELECT * FROM delivery_intents WHERE intent_key=?", (intent_key,)
            ).fetchone()
            conn.execute(
                """INSERT INTO delivery_receipts
                   (batch_ref, target, target_ref, intent_id, delivery_id, delivery_ref,
                    state, confirmed_at, confirmed_at_text, updated_at)
                   VALUES (?,?,?,?,?,?, '待投递', ?, ?, ?)
                   ON CONFLICT(batch_ref, target) DO NOTHING""",
                (
                    batch_ref_value,
                    target,
                    target_ref,
                    intent["id"],
                    intent["delivery_id"],
                    intent["delivery_ref"],
                    confirmed_at,
                    confirmed_at_text,
                    now,
                ),
            )

    # 事务提交后再与投递队列交互（两个持久库之间用幂等键对齐，构成发件箱模式）。
    _dispatch_batch(batch_ref_value)
    return get_batch(batch_ref_value)


def _dispatch_batch(batch_ref: str) -> list[dict[str, Any]]:
    """把批次下尚未关联投递号的意图幂等写入队列，并回写回执。"""
    results: list[dict[str, Any]] = []
    with batch_database() as conn:
        intents = [
            dict(row)
            for row in conn.execute(
                "SELECT * FROM delivery_intents WHERE batch_ref=? ORDER BY id", (batch_ref,)
            ).fetchall()
        ]

    for intent in intents:
        intent_id = intent["id"]
        delivery_id = intent["delivery_id"]
        delivery_ref = intent["delivery_ref"]
        queue_row = None
        if delivery_id is not None:
            queue_row = _queue_delivery(delivery_id=delivery_id)
        if queue_row is None:
            queue_row = _queue_delivery(reference=delivery_ref)

        if queue_row is not None:
            # 原投递已经入队（可能是上一次响应丢失前提交的）：只对齐，不重建。
            _attach_provenance(queue_row, intent)
            _link_intent(intent_id, queue_row["id"], delivery_ref, queue_row["state"], None)
            results.append({"intent_id": intent_id, "delivery_id": queue_row["id"], "state": queue_row["state"]})
            continue

        try:
            queued = enqueue_delivery(
                delivery_ref,
                intent["message"],
                batch_ref=intent.get("batch_ref"),
                target=intent.get("target"),
                intent_id=intent_id,
            )
        except Exception as exc:  # 队列繁忙/不可用：落为可查询的待办，等待 resume
            error = f"{type(exc).__name__}: {exc}"[:500]
            _mark_intent_pending(intent_id, error)
            results.append({"intent_id": intent_id, "delivery_id": None, "state": "待投递", "error": error})
            continue
        _link_intent(intent_id, queued["id"], delivery_ref, queued.get("state", "待领取"), None)
        results.append({"intent_id": intent_id, "delivery_id": queued["id"], "state": queued.get("state", "待领取")})
    return results


def _link_intent(intent_id: int, delivery_id: int, delivery_ref: str, state: str, error: str | None) -> None:
    now = time.time()
    with batch_database() as conn:
        conn.execute(
            """UPDATE delivery_intents
               SET delivery_id=?, delivery_ref=?, state=?, error=?, attempts=attempts+1, updated_at=?
               WHERE id=?""",
            (delivery_id, delivery_ref, state, error, now, intent_id),
        )
        intent = conn.execute("SELECT batch_ref, target FROM delivery_intents WHERE id=?", (intent_id,)).fetchone()
        if intent is not None:
            conn.execute(
                """UPDATE delivery_receipts
                   SET intent_id=?, delivery_id=?, delivery_ref=?, state=?, error=?, updated_at=?
                   WHERE batch_ref=? AND target=?""",
                (
                    intent_id,
                    delivery_id,
                    delivery_ref,
                    state,
                    error,
                    now,
                    intent["batch_ref"],
                    intent["target"],
                ),
            )


def _mark_intent_pending(intent_id: int, error: str) -> None:
    now = time.time()
    with batch_database() as conn:
        conn.execute(
            "UPDATE delivery_intents SET state='待投递', error=?, attempts=attempts+1, updated_at=? WHERE id=?",
            (error, now, intent_id),
        )
        intent = conn.execute("SELECT batch_ref, target FROM delivery_intents WHERE id=?", (intent_id,)).fetchone()
        if intent is not None:
            conn.execute(
                "UPDATE delivery_receipts SET state='待投递', error=?, updated_at=? WHERE batch_ref=? AND target=?",
                (error, now, intent["batch_ref"], intent["target"]),
            )


# ---------------------------------------------------------------------------
# 查询与恢复
# ---------------------------------------------------------------------------


def _receipt_view(row: sqlite3.Row | dict[str, Any], confirmation: sqlite3.Row | None, live: dict[str, Any] | None) -> dict[str, Any]:
    if isinstance(row, sqlite3.Row):
        item = dict(row)
    else:
        item = dict(row)
    state = item.get("state") or "待投递"
    worker = item.get("worker")
    claimed_at = item.get("claimed_at")
    acked_at = item.get("acked_at")
    delivery_id = item.get("delivery_id")
    reference = item.get("delivery_ref")

    if live is not None:
        state = live.get("state", state)
        worker = live.get("worker") or worker
        delivery_id = live.get("id", delivery_id)
        reference = live.get("reference") or reference
        claimed_at = live.get("claimed_at") or claimed_at
        acked_at = live.get("acked_at") or acked_at
        if live.get("done") or state == "已完成":
            acked_at = acked_at or time.time()

    confirmed_at = float(confirmation["confirmed_at"]) if confirmation is not None and confirmation["confirmed_at"] is not None else item.get("confirmed_at")
    confirmed_at_text = confirmation["confirmed_at_text"] if confirmation is not None else item.get("confirmed_at_text")

    pending = delivery_id is None or state == "待投递"
    view: dict[str, Any] = {
        "id": item.get("id"),
        "receipt_id": item.get("id"),
        "intent_id": item.get("intent_id"),
        "batch_ref": item.get("batch_ref"),
        "batch_number": item.get("batch_ref"),
        "reference": reference,
        "delivery_ref": reference,
        "业务编号": reference,
        "target": item.get("target"),
        "目标": item.get("target"),
        "target_name": item.get("target"),
        "target_ref": item.get("target_ref"),
        "target_code": item.get("target_ref"),
        "目标编号": item.get("target_ref"),
        "delivery_id": delivery_id,
        "queue_id": delivery_id,
        "投递号": delivery_id,
        "delivery_no": delivery_id,
        "state": state,
        "status": state,
        "推送状态": state,
        "worker": worker,
        "领取方": worker,
        "pending": pending,
        "error": item.get("error"),
        "confirmed_at": confirmed_at,
        "confirmed_at_text": confirmed_at_text,
        "确认时刻": confirmed_at_text,
        "claimed_at": claimed_at,
        "acked_at": acked_at,
    }
    if live is not None:
        view["message"] = live.get("message")
    return view


def get_batch(batch_ref: str, *, refresh: bool = True) -> dict[str, Any]:
    """返回批次确认详情与每条目标的投递回执（状态与队列实时对齐）。"""
    with batch_database() as conn:
        confirmation = conn.execute(
            "SELECT * FROM batch_confirmations WHERE batch_ref=?", (batch_ref,)
        ).fetchone()
        if confirmation is None:
            raise HTTPException(404, f"批次确认不存在：{batch_ref}")
        receipt_rows = conn.execute(
            "SELECT * FROM delivery_receipts WHERE batch_ref=? ORDER BY id", (batch_ref,)
        ).fetchall()
        intent_rows = {
            row["id"]: row
            for row in conn.execute(
                "SELECT * FROM delivery_intents WHERE batch_ref=? ORDER BY id", (batch_ref,)
            ).fetchall()
        }
        confirmation_dict = dict(confirmation)

    receipts: list[dict[str, Any]] = []
    for receipt_row in receipt_rows:
        intent = intent_rows.get(receipt_row["intent_id"]) if receipt_row["intent_id"] else None
        delivery_id = receipt_row["delivery_id"] or (intent["delivery_id"] if intent else None)
        reference = receipt_row["delivery_ref"] or (intent["delivery_ref"] if intent else None)
        live = _queue_delivery(delivery_id=delivery_id) if delivery_id is not None else None
        if live is None and reference:
            live = _queue_delivery(reference=reference)
        view = _receipt_view(receipt_row, confirmation, live)
        if intent is not None and not view.get("message"):
            view["message"] = intent["message"]
        receipts.append(view)
        if refresh and live is not None:
            _mirror_receipt(receipt_row["id"], live)

    snapshot = {}
    try:
        snapshot = json.loads(confirmation_dict.get("snapshot_json") or "{}")
    except json.JSONDecodeError:
        snapshot = {}

    pending_count = sum(1 for r in receipts if r["pending"])
    done_count = sum(1 for r in receipts if r["state"] == "已完成")
    result = {
        "id": confirmation_dict["id"],
        "confirmation_id": confirmation_dict["id"],
        "batch_ref": confirmation_dict["batch_ref"],
        "batch_number": confirmation_dict["batch_ref"],
        "batch_no": confirmation_dict["batch_ref"],
        "batchCode": confirmation_dict["batch_ref"],
        "code": confirmation_dict["batch_ref"],
        "reference": confirmation_dict["batch_ref"],
        "batch_id": confirmation_dict["batch_entry_id"],
        "batch_entry_id": confirmation_dict["batch_entry_id"],
        "analyst": confirmation_dict["analyst"],
        "确认人": confirmation_dict["analyst"],
        "bridge": confirmation_dict["bridge"],
        "覆盖桥段": confirmation_dict["bridge"],
        "window": confirmation_dict["window"],
        "时间窗口": confirmation_dict["window"],
        "readings": snapshot.get("readings", confirmation_dict.get("readings")),
        "采读数": snapshot.get("readings", confirmation_dict.get("readings")),
        "readings_text": confirmation_dict.get("readings"),
        "reading_count": confirmation_dict["reading_count"],
        "snapshot": snapshot,
        "confirmed_at": confirmation_dict["confirmed_at"],
        "confirmed_at_text": confirmation_dict["confirmed_at_text"],
        "确认时刻": confirmation_dict["confirmed_at_text"],
        "status": confirmation_dict["status"],
        "state": confirmation_dict["status"],
        "批次状态": confirmation_dict["status"],
        "receipts": receipts,
        "deliveries": receipts,
        "intents": receipts,
        "targets": [
            {"target": r["target"], "target_ref": r.get("target_ref")} for r in receipts
        ],
        "total_targets": len(receipts),
        "pending_count": pending_count,
        "done_count": done_count,
        "ok": True,
        "message": f"批次 {batch_ref} 已确认，关联 {len(receipts)} 条投递回执（待投递 {pending_count} 条，已完成 {done_count} 条）",
    }
    return result


def _mirror_receipt(receipt_id: int, live: dict[str, Any]) -> None:
    now = time.time()
    with batch_database() as conn:
        conn.execute(
            """UPDATE delivery_receipts
               SET delivery_id=?, delivery_ref=?, state=?, worker=?,
                   claimed_at=COALESCE(claimed_at, ?), acked_at=?, updated_at=?
               WHERE id=?""",
            (
                live.get("id"),
                live.get("reference"),
                live.get("state"),
                live.get("worker"),
                live.get("claimed_at"),
                live.get("acked_at") if live.get("state") == "已完成" else None,
                now,
                receipt_id,
            ),
        )


def list_batches() -> list[dict[str, Any]]:
    with batch_database() as conn:
        rows = conn.execute(
            """SELECT c.*,
                      (SELECT COUNT(*) FROM delivery_receipts r WHERE r.batch_ref=c.batch_ref) AS receipt_count,
                      (SELECT COUNT(*) FROM delivery_receipts r WHERE r.batch_ref=c.batch_ref AND r.delivery_id IS NULL) AS pending_count
               FROM batch_confirmations c ORDER BY c.id DESC LIMIT 200"""
        ).fetchall()
    return [
        {
            "id": row["id"],
            "batch_ref": row["batch_ref"],
            "batch_number": row["batch_ref"],
            "reference": row["batch_ref"],
            "analyst": row["analyst"],
            "window": row["window"],
            "reading_count": row["reading_count"],
            "confirmed_at": row["confirmed_at"],
            "confirmed_at_text": row["confirmed_at_text"],
            "status": row["status"],
            "state": row["status"],
            "receipt_count": row["receipt_count"],
            "pending_count": row["pending_count"],
        }
        for row in rows
    ]


def batch_receipts(batch_ref: str) -> list[dict[str, Any]]:
    return get_batch(batch_ref)["receipts"]


def list_receipts(state: str | None = None, batch_ref: str | None = None) -> list[dict[str, Any]]:
    """跨批次回执列表；可按状态或批次过滤，刷新时与队列对齐。"""
    with batch_database() as conn:
        sql = "SELECT * FROM delivery_receipts WHERE 1=1"
        params: list[Any] = []
        if batch_ref:
            sql += " AND batch_ref=?"
            params.append(batch_ref)
        sql += " ORDER BY id DESC LIMIT 500"
        rows = conn.execute(sql, params).fetchall()
        confirmations = {
            row["batch_ref"]: row
            for row in conn.execute("SELECT * FROM batch_confirmations").fetchall()
        }
    views = []
    for row in rows:
        live = _queue_delivery(delivery_id=row["delivery_id"]) if row["delivery_id"] is not None else None
        if live is None and row["delivery_ref"]:
            live = _queue_delivery(reference=row["delivery_ref"])
        view = _receipt_view(row, confirmations.get(row["batch_ref"]), live)
        views.append(view)
    if state:
        wanted = state.strip()
        views = [v for v in views if v["state"] == wanted or v["status"] == wanted]
    return views


def pending_todos() -> list[dict[str, Any]]:
    """提交后未能成功创建投递的待办（delivery_id 为空或仍为待投递）。"""
    return [r for r in list_receipts() if r["pending"]]


# 语义别名
pending_intents = pending_todos
list_pending = pending_todos


def resume_batch(batch_ref: str) -> dict[str, Any]:
    """续办指定批次：把所有未入队/未对齐的意图幂等补齐。"""
    detail = get_batch(batch_ref, refresh=False)
    results = _dispatch_batch(batch_ref)
    detail = get_batch(batch_ref)
    detail["resume_results"] = results
    detail["ok"] = True
    detail["message"] = f"批次 {batch_ref} 续办完成，处理 {len(results)} 条投递意图"
    return detail


retry_batch = resume_batch
reconcile_batch = resume_batch


def reconcile_all() -> dict[str, Any]:
    """服务重启/队列恢复后的全局恢复：扫描全部批次并补齐待投递意图。"""
    batches = list_batches()
    summary = {"batches": len(batches), "processed": 0, "created": 0, "still_pending": 0, "details": []}
    for batch in batches:
        ref = batch["batch_ref"]
        results = _dispatch_batch(ref)
        summary["processed"] += len(results)
        for item in results:
            if item.get("delivery_id"):
                summary["created"] += 1
            else:
                summary["still_pending"] += 1
        summary["details"].append({"batch_ref": ref, "results": results})
    return summary


# 语义别名
resume = reconcile_all
reconcile = reconcile_all
process_pending = reconcile_all
retry_pending = reconcile_all


def retry_target(batch_ref: str, target: str) -> dict[str, Any]:
    """对同一批次的单个目标重新办理（唯一键保证只对应一项待投递）。"""
    with batch_database() as conn:
        intent = conn.execute(
            "SELECT * FROM delivery_intents WHERE batch_ref=? AND target=?", (batch_ref, target)
        ).fetchone()
    if intent is None:
        raise HTTPException(404, f"未找到批次 {batch_ref} 的目标 {target} 投递意图")
    # 强制重新对齐：若队列行存在则取回原投递号，否则幂等创建。
    _dispatch_batch(batch_ref)
    detail = get_batch(batch_ref)
    match = [r for r in detail["receipts"] if r["target"] == target]
    if not match:
        raise HTTPException(404, f"未找到批次 {batch_ref} 的目标 {target} 回执")
    return match[0]


redeliver = retry_target
resend_target = retry_target


def refresh_receipts(batch_ref: str | None = None) -> list[dict[str, Any]]:
    return list_receipts(batch_ref=batch_ref)


sync_receipts = refresh_receipts


# ---------------------------------------------------------------------------
# HTTP 接口（路径全部显式声明，挂在无前缀路由上，便于与通用资源路由共存）
# ---------------------------------------------------------------------------


@router.post("/api/batch-confirmations")
def api_confirm_batch(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return confirm_batch(payload)


@router.post("/api/dispatch/batch-confirm")
def api_dispatch_batch_confirm(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return confirm_batch(payload)


@router.get("/api/batch-confirmations")
def api_list_batches() -> list[dict[str, Any]]:
    return list_batches()


@router.get("/api/batch-confirmations/pending")
def api_pending_todos() -> list[dict[str, Any]]:
    return pending_todos()


@router.get("/api/delivery-todos")
def api_delivery_todos() -> list[dict[str, Any]]:
    return pending_todos()


@router.get("/api/delivery-receipts")
def api_list_receipts(
    state: str | None = Query(default=None),
    batch_ref: str | None = Query(default=None),
) -> list[dict[str, Any]]:
    return list_receipts(state=state, batch_ref=batch_ref)


@router.get("/api/dispatch/receipts")
def api_dispatch_receipts(
    state: str | None = Query(default=None),
    batch_ref: str | None = Query(default=None),
) -> list[dict[str, Any]]:
    return list_receipts(state=state, batch_ref=batch_ref)


@router.get("/api/batch-confirmations/{batch_ref}")
def api_get_batch(batch_ref: str) -> dict[str, Any]:
    return get_batch(batch_ref)


@router.get("/api/batch-confirmations/{batch_ref}/receipts")
def api_batch_receipts(batch_ref: str) -> list[dict[str, Any]]:
    return batch_receipts(batch_ref)


@router.post("/api/batch-confirmations/{batch_ref}/resume")
def api_resume_batch(batch_ref: str) -> dict[str, Any]:
    return resume_batch(batch_ref)


@router.post("/api/batch-confirmations/{batch_ref}/retry")
def api_retry_batch(batch_ref: str, payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    target = payload.get("target") or payload.get("目标")
    if target:
        return retry_target(batch_ref, str(target))
    return resume_batch(batch_ref)


@router.post("/api/agg_batch/{entry_id}/confirm-dispatch")
def api_agg_batch_confirm(entry_id: int, payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    """从通用归集批次模块记录取冻结内容，再确认并外发各目标。"""
    from app.store import store

    entry = store.find("agg_batch", entry_id)
    if entry is None:
        raise HTTPException(404, f"归集批次 {entry_id} 不存在或已归档")
    merged: dict[str, Any] = dict(payload)
    merged.setdefault("batch_ref", entry.get("登记编号") or f"AGG-{entry_id}")
    merged.setdefault("batch_entry_id", entry_id)
    merged.setdefault("analyst", entry.get("负责人"))
    merged.setdefault("bridge", entry.get("覆盖桥段"))
    merged.setdefault("window", entry.get("时间窗口"))
    merged.setdefault("readings", entry.get("采读数"))
    merged.setdefault("snapshot", entry)
    if not merged.get("targets"):
        targets = payload.get("targets") or payload.get("目标")
        if targets:
            merged["targets"] = targets
    return confirm_batch(merged)


@router.get("/api/agg_batch/{entry_id}/receipts")
def api_agg_batch_receipts(entry_id: int) -> dict[str, Any]:
    from app.store import store

    entry = store.find("agg_batch", entry_id)
    if entry is None:
        raise HTTPException(404, f"归集批次 {entry_id} 不存在或已归档")
    batch_ref = str(entry.get("登记编号") or f"AGG-{entry_id}")
    return get_batch(batch_ref)


# ---------------------------------------------------------------------------
# 更多调用方命名兼容（函数别名与 REST 路径别名）
# ---------------------------------------------------------------------------

BatchConfirmation = BatchConfirm

submit_batch = confirm_batch
confirm_dispatch = confirm_batch
submit_confirmation = confirm_batch
create_confirmation = confirm_batch
create_batch_confirmation = confirm_batch
register_batch_confirmation = confirm_batch
batch_confirm = confirm_batch
confirm_batch_confirmation = confirm_batch

query_batch = get_batch
fetch_batch = get_batch
get_confirmation = get_batch
batch_status = get_batch
get_batch_confirmation = get_batch


@router.post("/api/batches")
def api_create_batch(payload: dict[str, Any] = Body(default_factory=dict)) -> dict[str, Any]:
    return confirm_batch(payload)


@router.get("/api/batches")
def api_list_batches_alt() -> list[dict[str, Any]]:
    return list_batches()


@router.get("/api/batches/{batch_ref}")
def api_get_batch_alt(batch_ref: str) -> dict[str, Any]:
    return get_batch(batch_ref)


@router.get("/api/batches/{batch_ref}/receipts")
def api_batch_receipts_alt(batch_ref: str) -> list[dict[str, Any]]:
    return batch_receipts(batch_ref)


@router.post("/api/batches/{batch_ref}/resume")
def api_resume_batch_alt(batch_ref: str) -> dict[str, Any]:
    return resume_batch(batch_ref)


@router.get("/api/batch-receipts")
def api_batch_receipts_all(
    state: str | None = Query(default=None),
    batch_ref: str | None = Query(default=None),
) -> list[dict[str, Any]]:
    return list_receipts(state=state, batch_ref=batch_ref)
