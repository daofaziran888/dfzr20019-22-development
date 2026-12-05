"""兼容入口：批次投递回执（实现见 :mod:`app.batch_feature`）。"""
from app.batch_feature import *  # noqa: F401,F403
from app.batch_feature import (  # noqa: F401
    DeliveryReceipt,
    ReceiptRecord,
    DeliveryIntent,
    BatchConfirm,
    TargetSpec,
    confirm_batch,
    get_batch,
    batch_receipts,
    list_receipts,
    pending_todos,
    resume_batch,
    reconcile_all,
    retry_target,
    refresh_receipts,
    router,
)
