"""兼容入口：批次确认与投递回执能力的标准命名模块。

实现位于 :mod:`app.batch_feature`，这里原样再导出全部公开接口，
便于调用方以 ``from app.batch_confirm import confirm_batch`` 等方式使用。
"""
from app.batch_feature import *  # noqa: F401,F403
from app.batch_feature import (  # noqa: F401
    BatchConfirm,
    BatchConfirmRequest,
    BatchConfirmationRequest,
    DeliveryReceipt,
    DeliveryIntent,
    ReceiptRecord,
    TargetSpec,
    DispatchTarget,
    Target,
    batch_db_path,
    batch_database,
    batch_receipts,
    confirm_batch,
    enqueue_delivery,
    get_batch,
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
    router,
)
