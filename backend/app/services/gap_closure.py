"""服务层兼容入口：空窗结案领域实现位于 ``app.gap_closure``。

保留 ``app.services.gap_closure`` 路径，便于按领域服务方式直接导入。
"""
from app.gap_closure import *  # noqa: F401,F403
from app.gap_closure import (  # noqa: F401
    GapError,
    REASON_LABELS,
    REASON_NO_DATA,
    REASON_PLANNED,
    REASON_QUALITY,
    build_gap_router,
    compute_coverage,
    generate_snapshot,
    get_application,
    list_applications,
    list_corrections,
    list_evidence,
    list_snapshots,
    list_windows,
    overview,
    register_evidence,
    register_window,
    resolve_correction,
    resolve_reason,
    reset_gap_store,
    submit_application,
)
