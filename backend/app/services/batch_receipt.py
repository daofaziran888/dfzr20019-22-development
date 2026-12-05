"""领域服务兼容入口：批次投递回执编排。

核心持久化与幂等逻辑在 :mod:`app.batch_feature`；这里提供一个与
``app.services`` 注册表同风格的薄服务类，方便按模块方式调用。
"""
from __future__ import annotations

from typing import Any

from app.batch_feature import (
    BatchConfirm,
    DeliveryReceipt,
    confirm_batch,
    get_batch,
    list_batches,
    list_receipts,
    pending_todos,
    resume_batch,
    reconcile_all,
    retry_target,
    refresh_receipts,
)


class BatchReceiptService:
    """归集批次确认与第三方投递回执的领域服务。"""

    MODULE = "batch_receipt"
    ENTITY = "批次投递回执"

    def confirm(self, payload: Any = None, **kwargs: Any) -> dict[str, Any]:
        return confirm_batch(payload, **kwargs)

    def get(self, batch_ref: str) -> dict[str, Any]:
        return get_batch(batch_ref)

    def list_batches(self) -> list[dict[str, Any]]:
        return list_batches()

    def receipts(self, batch_ref: str | None = None, state: str | None = None) -> list[dict[str, Any]]:
        return list_receipts(state=state, batch_ref=batch_ref)

    def pending(self) -> list[dict[str, Any]]:
        return pending_todos()

    def resume(self, batch_ref: str | None = None) -> dict[str, Any]:
        return resume_batch(batch_ref) if batch_ref else reconcile_all()

    def retry_target(self, batch_ref: str, target: str) -> dict[str, Any]:
        return retry_target(batch_ref, target)

    def refresh(self, batch_ref: str | None = None) -> list[dict[str, Any]]:
        return refresh_receipts(batch_ref)


service = BatchReceiptService()

__all__ = [
    "BatchReceiptService",
    "service",
    "BatchConfirm",
    "DeliveryReceipt",
    "confirm_batch",
    "get_batch",
    "list_batches",
    "list_receipts",
    "pending_todos",
    "resume_batch",
    "reconcile_all",
    "retry_target",
    "refresh_receipts",
]
