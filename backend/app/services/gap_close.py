"""服务层 ``app.services.gap_close`` 兼容入口，实现见 :mod:`app.gap_closure`。"""
from app.gap_closure import *  # noqa: F401,F403
from app.gap_closure import (  # noqa: F401
    GapError,
    add_late_evidence,
    close_gap,
    compute_coverage,
    create_coverage_snapshot,
    generate_snapshot,
    get_application,
    get_coverage_snapshot,
    list_applications,
    list_corrections,
    list_coverage_snapshots,
    list_evidence,
    list_windows,
    register_evidence,
    register_window,
    resolve_correction,
    reset_gap_store,
    submit_application,
)
