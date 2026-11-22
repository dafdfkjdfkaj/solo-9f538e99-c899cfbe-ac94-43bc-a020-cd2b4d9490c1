"""FastAPI 应用: CDN 回源字节归约结算."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from datetime import date
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, RedirectResponse

from . import __version__
from .db import (
    BatchConflict,
    BatchInput,
    JobNotFound,
    ManifestConflict,
    ShardNotFound,
    ShardNotReady,
    Store,
    Superseded,
)
from .models import (
    AttemptAccepted,
    AttemptSubmission,
    ErrorBody,
    JobCreated,
    JobInfo,
    JobList,
    JournalManifest,
    ReduceRequest,
    ReduceResponse,
    SettlementQuery,
    ShardStatus,
    SubmitResult,
)

DB_PATH_ENV = "CDN_SETTLEMENT_DB"


def default_db_path() -> str:
    return os.environ.get(DB_PATH_ENV, os.path.join(os.getcwd(), "data", "settlement.db"))


def get_store(request: Request) -> Store:
    """从应用状态取存储实例 (模块级定义, 便于 FastAPI 解析注解)."""
    return request.app.state.store


StoreDep = Annotated[Store, Depends(get_store)]


def _safe_errors(exc: RequestValidationError) -> list[dict[str, Any]]:
    """把校验错误转成可 JSON 序列化的结构.

    pydantic 的 ctx 里可能带 ValueError 实例, 直接返回会让 JSONResponse 报错.
    """
    safe: list[dict[str, Any]] = []
    for err in exc.errors():
        item: dict[str, Any] = {
            "loc": [str(part) for part in err.get("loc", ())],
            "msg": str(err.get("msg", "")),
            "type": str(err.get("type", "")),
        }
        ctx = err.get("ctx")
        if ctx:
            item["ctx"] = {
                str(k): v if isinstance(v, (str, int, float, bool)) else str(v)
                for k, v in ctx.items()
            }
        safe.append(item)
    return safe


def create_app(db_path: str | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        store = Store(db_path or default_db_path())
        store.init()
        app.state.store = store
        yield

    app = FastAPI(
        title="CDN 回源字节归约结算 API",
        version=__version__,
        description=(
            "按天在 /docs 用日志分片清单开作业; 计算节点按 (分片, 尝试号) 上传各站点"
            "字节小计并在交卷时声明批数; 服务按分片选出首个批次齐全且交卷成功的尝试, "
            "在其它分片仍在计算时即可按批归约, 每批只计一次."
        ),
        lifespan=lifespan,
    )

    # -- 错误映射 ---------------------------------------------------------

    def error(status: int, body: ErrorBody) -> JSONResponse:
        return JSONResponse(status_code=status, content=body.model_dump(exclude_none=True))

    @app.exception_handler(JobNotFound)
    async def _job_not_found(_: Request, exc: JobNotFound) -> JSONResponse:
        return error(
            404,
            ErrorBody(
                error="job_not_found", detail=f"{exc.day.isoformat()} 尚未开作业"
            ),
        )

    @app.exception_handler(ShardNotFound)
    async def _shard_not_found(_: Request, exc: ShardNotFound) -> JSONResponse:
        return error(
            400,
            ErrorBody(
                error="unknown_shard",
                detail=f"分片 {exc.shard!r} 不在 {exc.day.isoformat()} 的分片清单中",
            ),
        )

    @app.exception_handler(ManifestConflict)
    async def _manifest_conflict(_: Request, exc: ManifestConflict) -> JSONResponse:
        return error(
            409,
            ErrorBody(
                error="manifest_conflict",
                detail=f"{exc.day.isoformat()} 已用不同的分片清单开过作业",
            ),
        )

    @app.exception_handler(BatchConflict)
    async def _batch_conflict(_: Request, exc: BatchConflict) -> JSONResponse:
        return error(
            409,
            ErrorBody(
                error=exc.code,
                detail=exc.detail,
                conflicting_batches=exc.conflicting_batches,
                expected_batch_count=exc.expected_batch_count,
                received_batch_count=exc.received_batch_count,
            ),
        )

    @app.exception_handler(Superseded)
    async def _superseded(_: Request, exc: Superseded) -> JSONResponse:
        return error(
            409,
            ErrorBody(
                error="attempt_superseded",
                detail=exc.detail,
                winner_attempt_no=exc.winner_attempt_no,
            ),
        )

    @app.exception_handler(ShardNotReady)
    async def _shard_not_ready(_: Request, exc: ShardNotReady) -> JSONResponse:
        return error(
            409,
            ErrorBody(
                error="shard_not_ready",
                detail=f"分片 {exc.shard!r} 还没有批次齐全且交卷成功的尝试",
            ),
        )

    @app.exception_handler(RequestValidationError)
    async def _validation(_: Request, exc: RequestValidationError) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content={"error": "invalid_request", "detail": _safe_errors(exc)},
        )

    # -- 健康 -------------------------------------------------------------

    @app.get("/", include_in_schema=False)
    def root() -> RedirectResponse:
        return RedirectResponse(url="/docs")

    @app.get("/healthz", tags=["运维"], summary="健康检查")
    def healthz(store: StoreDep) -> dict[str, Any]:
        return {"status": "ok", "schema_version": store.schema_version()}

    # -- 作业 -------------------------------------------------------------

    @app.post(
        "/jobs",
        response_model=JobCreated,
        status_code=201,
        tags=["作业"],
        summary="按当天的日志分片清单开作业",
        description=(
            "幂等: 同一天用同一份清单重复调用返回已有作业 (created=false); "
            "同一天换清单则 409. 分片清单即 /docs 中列出的当天日志分片."
        ),
    )
    def create_job(manifest: JournalManifest, store: StoreDep) -> Any:
        job, created = store.create_job(manifest.day, manifest.shards)
        if not created:
            return JSONResponse(status_code=200, content=JobCreated(**job).model_dump(mode="json"))
        return job

    @app.get("/jobs", response_model=JobList, tags=["作业"], summary="列出已开的作业")
    def list_jobs(store: StoreDep) -> dict[str, Any]:
        return {"jobs": store.list_jobs()}

    @app.get("/jobs/{day}", response_model=JobInfo, tags=["作业"], summary="查看作业清单")
    def get_job(day: date, store: StoreDep) -> Any:
        job = store.get_job(day)
        complete = store.settlement(day).complete
        return {**job, "complete": complete}

    # -- 交卷 -------------------------------------------------------------

    @app.post(
        "/attempts",
        response_model=SubmitResult,
        tags=["交卷"],
        summary="上传一次尝试的各站点字节小计, 并声明批数",
        description=(
            "同一 (日期, 分片) 只采用首个批次齐全 (1..batch_count 全部到齐) 且交卷成功的尝试; "
            "之后到达的其他尝试返回 409 attempt_superseded. "
            "同次尝试的同号批次原样重传 (小计完全一致) 沿用回执, 返回 status=replayed; "
            "小计有变则 409 batch_conflict."
        ),
        responses={
            409: {
                "model": ErrorBody,
                "description": "batch_conflict / attempt_superseded / batch_count_conflict",
            }
        },
    )
    def submit_attempt(sub: AttemptSubmission, store: StoreDep) -> Any:
        outcome = store.submit_attempt(
            day=sub.day,
            shard=sub.shard,
            attempt_no=sub.attempt_no,
            node=sub.node,
            batch_count=sub.batch_count,
            batches=[BatchInput(b.batch_no, dict(b.sites)) for b in sub.batches],
        )
        accepted = AttemptAccepted(
            day=date.fromisoformat(outcome.day),
            shard=outcome.shard,
            attempt_no=outcome.attempt_no,
            batch_count=outcome.batch_count,
            stored_batches=outcome.stored_batches,
            receipt_ids={str(k): v for k, v in outcome.receipt_ids.items()},
            accepted=outcome.status == "accepted",
            attempt_complete=outcome.attempt_complete,
            is_winner=outcome.is_winner,
            winner_attempt_no=outcome.winner_attempt_no,
        )
        return {"status": outcome.status, "attempt": accepted}

    # -- 归约 -------------------------------------------------------------

    @app.post(
        "/reduce",
        response_model=ReduceResponse,
        tags=["归约"],
        summary="归约胜出尝试的批次 (每次最多处理调用方指定的批数)",
        description=(
            "只归约已被采用 (胜出) 的尝试的批次; 其他分片仍在计算不影响归约. "
            "每个批次在同一事务里累加站点小计并清除该批正文, 因此崩溃/超时重试后"
            "不会重复计入. 返回本次实际处理了多少批."
        ),
    )
    def reduce(req: ReduceRequest, store: StoreDep) -> dict[str, Any]:
        outcome = store.reduce(
            day=req.day,
            shard=req.shard,
            max_batches=req.max_batches,
        )
        return {
            "day": outcome.day,
            "max_batches": outcome.max_batches,
            "processed_batches": outcome.processed_batches,
            "day_complete": outcome.day_complete,
            "shards": [
                {
                    "shard": s.shard,
                    "attempt_no": s.attempt_no,
                    "reduced_batches": s.reduced_batches,
                    "remaining_batches": s.remaining_batches,
                    "shard_complete": s.complete,
                }
                for s in outcome.shards
            ],
        }

    # -- 查询 -------------------------------------------------------------

    @app.get(
        "/settlement",
        response_model=SettlementQuery,
        tags=["查询"],
        summary="查询当天进度; 未归约完只列未完成分片, 全部完成后返回站点结算总量",
    )
    def settlement(
        day: Annotated[date, Query(description="作业日期")],
        store: StoreDep,
        include_complete: Annotated[
            bool, Query(description="为 false 时响应中的 shards 只保留未完成分片")
        ] = False,
    ) -> Any:
        status = store.settlement(day)
        rows: list[ShardStatus] = [ShardStatus(**vars(row)) for row in status.shards]
        visible = rows if include_complete else [r for r in rows if r.state != "complete"]
        return {
            "day": status.day,
            "complete": status.complete,
            "shards": visible,
            "pending_shards": status.pending_shards,
            "settlement": status.settlement,
        }

    return app


app = create_app()
