"""桥梁结构监测数据总线服务 后端服务入口。

启动：uvicorn app.main:app --host 127.0.0.1 --port 8000
健康检查：GET /api/health
"""
from __future__ import annotations

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.dispatch_feature import router as feature_router
from app.intake import router as intake_router
from app.gap_closure import (
    api_coverage_preview,
    coverage_router as gap_coverage_router,
    gap_routers as gap_routers,
    stats_bridge_router as gap_stats_router,
)
from app.config import settings
from app.routers import ROUTERS
from app.store import store

app = FastAPI(title="桥梁结构监测数据总线服务", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.allowed_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/api/health")
def health() -> dict[str, object]:
    """健康检查：确认服务已经监听、示例数据已经就绪。"""
    return {"ok": True, "app": settings.app_name, "modules": len(store.module_names())}


@app.get("/api/overview")
def overview() -> dict[str, object]:
    """运营概览：把各业务模块的待处理量汇总成看板卡片。"""
    return store.overview()


# 资源路由含 /api/{module}，必须放在 health / overview 之后注册，
# 否则固定路径会被动态路径抢先匹配。
app.include_router(feature_router)
app.include_router(intake_router)
# 空窗结案 / 覆盖率快照为固定多段路径，必须在通用 /api/{module}/{entry_id}
# 动态路由之前注册，否则会被动态路由抢先匹配。
for gap_router in gap_routers:
    app.include_router(gap_router)
app.include_router(gap_coverage_router)
app.include_router(gap_stats_router)
# /api/coverage（无尾斜杠）直接试算覆盖率，避免被通用动态路由当作模块名。
app.add_api_route("/api/coverage", api_coverage_preview, methods=["GET"],
                  summary="试算覆盖率（/api/coverage 根路径）")
for module in ROUTERS:
    app.include_router(module.router)
