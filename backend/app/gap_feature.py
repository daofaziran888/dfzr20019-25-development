"""``app.gap_feature`` 兼容入口，实现见 :mod:`app.gap_closure`。"""
from app.gap_close import *  # noqa: F401,F403
from app.gap_close import (  # noqa: F401
    GapError,
    build_gap_router,
    compute_coverage,
    coverage_router,
    generate_snapshot,
    get_application,
    gap_routers,
    list_applications,
    register_evidence,
    resolve_correction,
    reset_gap_store,
    router,
    stats_bridge_router,
    submit_application,
)
