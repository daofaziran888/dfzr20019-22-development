"""兼容入口：批次确认特性模块，实现见 :mod:`app.batch_feature`。"""
from app.batch_feature import *  # noqa: F401,F403
from app.batch_feature import (  # noqa: F401
    BatchConfirm,
    BatchConfirmation,
    DeliveryReceipt,
    confirm_batch,
    get_batch,
    batch_receipts,
    list_receipts,
    pending_todos,
    resume_batch,
    reconcile_all,
    router,
)
