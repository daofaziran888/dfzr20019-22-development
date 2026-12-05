"""Durable handoff queue. Each acquisition and acknowledgement is a single transaction."""

from contextlib import contextmanager
import os
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/dispatch", tags=["投递"])


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")
    # 批次投递意图溯源：由批次确认编排层写入，普通投递可不填。
    kind: str | None = Field(default=None, max_length=50)
    batch_ref: str | None = Field(default=None, max_length=100)
    target: str | None = Field(default=None, max_length=200)
    intent_id: int | None = None


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
            )
            # 批次投递回执需要的溯源/时间列：旧库平滑升级，新库直接具备。
            columns = {row["name"] for row in conn.execute("PRAGMA table_info(deliveries)")}
            for column, declaration in (
                ("kind", "TEXT"),
                ("batch_ref", "TEXT"),
                ("target", "TEXT"),
                ("intent_id", "INTEGER"),
                ("claimed_at", "REAL"),
                ("acked_at", "REAL"),
            ):
                if column not in columns:
                    conn.execute(f"ALTER TABLE deliveries ADD COLUMN {column} {declaration}")
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def public(row):
    state = (
        "已完成"
        if row["done"]
        else "执行中"
        if (row["expires"] or 0) > time.time()
        else "待领取"
    )
    result = dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=row["worker"],
    )
    for column in ("kind", "batch_ref", "target", "intent_id", "claimed_at", "acked_at"):
        if column in row.keys():
            result[column] = row[column]
    if row["done"]:
        result["done"] = 1
    return result


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message,kind,batch_ref,target,intent_id) "
            "VALUES (?,?,?,?,?,?) ON CONFLICT(reference) DO NOTHING",
            (
                item.reference,
                item.message,
                item.kind,
                item.batch_ref,
                item.target,
                item.intent_id,
            ),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return public(row)


@router.get("/jobs")
def jobs():
    with database() as conn:
        return [
            public(row)
            for row in conn.execute(
                "SELECT * FROM deliveries ORDER BY id DESC LIMIT 100"
            )
        ]


def attach_provenance(
    job_id: int,
    *,
    kind: str = "batch_intent",
    batch_ref: str | None = None,
    target: str | None = None,
    intent_id: int | None = None,
) -> None:
    """为已存在的投递补齐批次意图溯源（响应丢失后对齐原投递时使用）。"""
    with database() as conn:
        conn.execute(
            "UPDATE deliveries SET kind=COALESCE(kind, ?), batch_ref=COALESCE(batch_ref, ?), "
            "target=COALESCE(target, ?), intent_id=COALESCE(intent_id, ?) WHERE id=?",
            (kind, batch_ref, target, intent_id, job_id),
        )


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT * FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? ORDER BY id LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        token = uuid4().hex
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=?,claimed_at=? WHERE id=?",
            (item.worker, token, now + 60, now, row["id"]),
        )
        return dict(
            id=row["id"],
            token=token,
            expires=now + 60,
            reference=row["reference"],
            message=row["message"],
            state="执行中",
            batch_ref=row["batch_ref"] if "batch_ref" in row.keys() else None,
            target=row["target"] if "target" in row.keys() else None,
            intent_id=row["intent_id"] if "intent_id" in row.keys() else None,
        )


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["token"] != receipt.token or (
            not row["done"] and row["expires"] <= time.time()
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute("UPDATE deliveries SET done=1, acked_at=? WHERE id=?", (time.time(), job_id))
        return dict(id=job_id, state="已完成")


# 批次确认与投递回执编排层的公开入口，统一从投递特性模块也可直接导入。
# batch_feature 仅在函数内部懒加载本模块，因此此处导入不会形成循环。
from app.batch_feature import (  # noqa: E402
    BatchConfirm,
    BatchConfirmRequest,
    BatchConfirmationRequest,
    BatchConfirmation,
    DeliveryReceipt,
    DeliveryIntent,
    ReceiptRecord,
    TargetSpec,
    DispatchTarget,
    Target,
    batch_db_path,
    batch_receipts,
    confirm_batch,
    confirm_dispatch,
    submit_batch,
    submit_confirmation,
    create_confirmation,
    create_batch_confirmation,
    register_batch_confirmation,
    batch_confirm,
    confirm_batch_confirmation,
    get_batch,
    get_batch_confirmation,
    query_batch,
    fetch_batch,
    get_confirmation,
    batch_status,
    list_batches,
    list_receipts,
    pending_todos,
    pending_intents,
    list_pending,
    resume_batch,
    retry_batch,
    reconcile_batch,
    reconcile_all,
    resume,
    reconcile,
    process_pending,
    retry_pending,
    retry_target,
    redeliver,
    resend_target,
    refresh_receipts,
    sync_receipts,
)

__all__ = [
    "Delivery",
    "Lease",
    "Receipt",
    "router",
    "database",
    "public",
    "enqueue",
    "jobs",
    "claim",
    "acknowledge",
    "BatchConfirm",
    "BatchConfirmRequest",
    "BatchConfirmationRequest",
    "BatchConfirmation",
    "DeliveryReceipt",
    "DeliveryIntent",
    "ReceiptRecord",
    "TargetSpec",
    "DispatchTarget",
    "Target",
    "batch_db_path",
    "batch_receipts",
    "confirm_batch",
    "confirm_dispatch",
    "submit_batch",
    "submit_confirmation",
    "create_confirmation",
    "create_batch_confirmation",
    "register_batch_confirmation",
    "batch_confirm",
    "confirm_batch_confirmation",
    "get_batch",
    "get_batch_confirmation",
    "query_batch",
    "fetch_batch",
    "get_confirmation",
    "batch_status",
    "list_batches",
    "list_receipts",
    "pending_todos",
    "pending_intents",
    "list_pending",
    "resume_batch",
    "retry_batch",
    "reconcile_batch",
    "reconcile_all",
    "resume",
    "reconcile",
    "process_pending",
    "retry_pending",
    "retry_target",
    "redeliver",
    "resend_target",
    "refresh_receipts",
    "sync_receipts",
]
