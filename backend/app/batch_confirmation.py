"""兼容入口：批次确认（单数命名），实现见 :mod:`app.batch_feature`。"""
from app.batch_feature import *  # noqa: F401,F403
from app.batch_feature import (  # noqa: F401
    BatchConfirm,
    BatchConfirmation,
    DeliveryReceipt,
    DeliveryIntent,
    TargetSpec,
    confirm_batch,
    confirm_dispatch,
    submit_batch,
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
