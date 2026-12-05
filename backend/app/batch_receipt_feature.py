"""兼容入口：批次回执特性模块（与 dispatch_feature.py 同风格命名）。"""
from app.batch_feature import *  # noqa: F401,F403
from app.batch_feature import (  # noqa: F401
    BatchConfirm,
    BatchConfirmation,
    DeliveryReceipt,
    ReceiptRecord,
    DeliveryIntent,
    TargetSpec,
    confirm_batch,
    get_batch,
    list_batches,
    batch_receipts,
    list_receipts,
    pending_todos,
    resume_batch,
    reconcile_all,
    retry_target,
    router,
)
