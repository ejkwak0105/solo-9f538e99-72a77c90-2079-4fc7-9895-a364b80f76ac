"""FastAPI 应用：提交一批瓦片、查看尝试状态、下载成品。

运行后访问 /docs 可通过 Swagger UI 提交任务。

成品留存：环境变量 STORAGE_QUOTA_BYTES 设定本次运行的成品字节上限
（0/留空不限）。配额按已入库 PNG 的实际字节数计算；空间不足时先回收
入库最早的可回收成品（每瓦片最新一份永久保留、正在下载的成品不可回收），
入库与回收在同一事务内生效；仍腾不够则拒绝入库（作业 space_insufficient）。
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

import anyio
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import Response
from pydantic import BaseModel, Field, field_validator

from .manager import (
    DownloadDenied,
    JobManager,
    parse_quota,
)
from .tiles import all_tile_ids

STATIC_DIR = Path(os.environ.get("STATIC_DIR", "/data/static"))
OUT_DIR = Path(os.environ.get("OUT_DIR", "/data/output"))
MAX_SLOTS = int(os.environ.get("MAX_SLOTS", "2"))
HEDGE_THRESHOLD = float(os.environ.get("HEDGE_THRESHOLD", "2.0"))
TICK_INTERVAL = float(os.environ.get("TICK_INTERVAL", "0.1"))
# 成品留存上限（字节）：空/0 不限；支持 K/M/G 后缀，如 "1M"
STORAGE_QUOTA_BYTES = parse_quota(os.environ.get("STORAGE_QUOTA_BYTES"))

manager = JobManager(
    max_slots=MAX_SLOTS,
    static_dir=STATIC_DIR,
    out_dir=OUT_DIR,
    tick_interval=TICK_INTERVAL,
    default_hedge_threshold=HEDGE_THRESHOLD,
    storage_quota_bytes=STORAGE_QUOTA_BYTES,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await manager.start()
    try:
        yield
    finally:
        await manager.stop()


app = FastAPI(
    title="地图瓦片缩略图出图服务",
    description=(
        "固定子进程槽位（默认 2）的对冲调度 + 成品配额留存：原任务超时未出图"
        "且有空槽、无排队原任务时加跑一次副本；首份成功成品即交付，其余进程"
        "终止。成品按实际 PNG 字节计入配额，空间不足时先回收入库最早的可回收"
        "成品（每瓦片最新一份保留、下载中的成品不可回收），腾不够则拒绝入库。"
    ),
    version="2.0.0",
    lifespan=lifespan,
)


class TileSpec(BaseModel):
    tile_id: str = Field(..., description="内置图块 ID，见 GET /tiles")
    # 原任务（original）配置
    original_duration: float = Field(
        1.0, ge=0, description="原任务模拟处理耗时（秒）")
    original_fail: bool = Field(False, description="原任务模拟失败")
    # 副本（duplicate）配置
    duplicate_duration: float = Field(
        0.5, ge=0, description="副本模拟处理耗时（秒）")
    duplicate_fail: bool = Field(False, description="副本模拟失败")
    hedge_threshold: float | None = Field(
        None, ge=0,
        description="原任务运行超过该秒数仍未出图才加跑副本；"
                    "留空用服务默认值")

    @field_validator("tile_id")
    @classmethod
    def _check_tile(cls, v: str) -> str:
        if v not in all_tile_ids():
            raise ValueError(
                f"unknown tile_id {v!r}，可用值见 GET /tiles")
        return v


class BatchSubmitRequest(BaseModel):
    tiles: list[TileSpec] = Field(..., min_length=1, max_length=50)


class BatchSubmitResponse(BaseModel):
    job_ids: list[str]
    jobs: list[dict]


class TrackedFileResponse(Response):
    """分块流式下载成品，并在整个传输期间占用该成品（不可被配额回收）。

    下载登记（begin_download）在路由中先完成；本响应只负责传字节，并在
    finally 中保证 end_download 一定执行——无论正常传完还是客户端断开。
    分块读取在调度锁之外进行，因此慢下载不会阻塞其他下载或新图入库。

    chunk_delay 为每个数据块之间额外等待的秒数（测试/运维用，封顶 30s），
    用于在自测中制造“慢下载”窗口。
    """

    media_type = "image/png"

    def __init__(self, path: Path, filename: str, job_id: str,
                 chunk_size: int = 64 * 1024,
                 chunk_delay: float = 0.0) -> None:
        super().__init__(
            content=None,
            status_code=200,
            media_type=self.media_type,
            headers={
                "content-disposition": (
                    f'attachment; filename="{filename}"'),
                "content-length": str(path.stat().st_size),
            },
        )
        self.path = path
        self.job_id = job_id
        # 启用慢下载时改用小块，确保小文件也会产生多个分块与等待窗口
        self.chunk_size = max(1, int(
            min(chunk_size, 1024) if chunk_delay else chunk_size))
        self.chunk_delay = max(0.0, min(30.0, float(chunk_delay)))

    async def __call__(self, scope, receive, send) -> None:
        await send({
            "type": "http.response.start",
            "status": self.status_code,
            "headers": self.raw_headers,
        })
        try:
            async with await anyio.open_file(self.path, "rb") as fh:
                first = True
                while True:
                    chunk = await fh.read(self.chunk_size)
                    if not chunk:
                        break
                    if not first and self.chunk_delay:
                        await anyio.sleep(self.chunk_delay)
                    first = False
                    await send({
                        "type": "http.response.body",
                        "body": chunk,
                        "more_body": True,
                    })
            await send({"type": "http.response.body", "body": b"",
                        "more_body": False})
        except Exception:
            # 客户端断开 / 连接重置等：响应体终止，统一交给 finally 释放占用
            pass
        finally:
            # 传完或断开都释放下载占用，之后该成品才可被回收
            await manager.end_download(self.job_id)


@app.get("/tiles", tags=["tiles"], summary="列出内置地图图块")
async def list_tiles() -> dict:
    ids = manager.list_tile_ids()
    return {"tiles": ids, "count": len(ids)}


@app.get("/tiles/{tile_id}", tags=["tiles"], summary="查看内置图块原图")
async def get_tile_image(tile_id: str) -> Response:
    if tile_id not in all_tile_ids():
        raise HTTPException(status_code=404, detail="unknown tile_id")
    path = STATIC_DIR / f"{tile_id}.png"
    return Response(content=path.read_bytes(), media_type="image/png")


@app.post("/jobs", response_model=BatchSubmitResponse, tags=["jobs"],
          summary="提交一批瓦片出图任务")
async def submit_batch(req: BatchSubmitRequest) -> BatchSubmitResponse:
    jobs = []
    for spec in req.tiles:
        job = await manager.submit(
            tile_id=spec.tile_id,
            hedge_threshold=spec.hedge_threshold,
            original_duration=spec.original_duration,
            duplicate_duration=spec.duplicate_duration,
            original_fail=spec.original_fail,
            duplicate_fail=spec.duplicate_fail,
        )
        jobs.append(job)
    views = [await manager.job_view(j) for j in jobs]
    return BatchSubmitResponse(
        job_ids=[j.job_id for j in jobs],
        jobs=views,
    )


@app.get("/jobs", tags=["jobs"],
         summary="查看全部任务、尝试状态与成品可用性")
async def list_jobs() -> dict:
    jobs = await manager.list_jobs()
    occupied, queued = await manager.slot_snapshot()
    storage = await manager.storage_snapshot()
    return {
        "max_slots": manager.max_slots,
        "occupied_slots": occupied,
        "queued_originals": queued,
        "storage": {
            "quota_bytes": storage["quota_bytes"],
            "unlimited": storage["unlimited"],
            "used_bytes": storage["used_bytes"],
            "pinned_bytes": storage["pinned_bytes"],
            "available_bytes": storage["available_bytes"],
        },
        "jobs": [await manager.job_view(j) for j in jobs],
    }


@app.get("/jobs/{job_id}", tags=["jobs"],
         summary="查看单个任务、尝试状态与成品可用性")
async def get_job(job_id: str) -> dict:
    job = await manager.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return await manager.job_view(job)


@app.get("/jobs/{job_id}/thumbnail", tags=["jobs"],
         summary="下载成品缩略图（下载期间该成品不可被回收）")
async def download_thumbnail(
    job_id: str,
    chunk_delay: float = Query(
        0.0, ge=0, le=30,
        description="每个数据块之间额外等待秒数（制造慢下载，测试用）"),
) -> Response:
    try:
        path, filename = await manager.begin_download(job_id)
    except DownloadDenied as exc:
        raise HTTPException(status_code=exc.status_code,
                            detail=exc.detail)
    return TrackedFileResponse(
        path, filename, job_id=job_id, chunk_delay=chunk_delay)


@app.get("/storage", tags=["storage"],
         summary="查看配额、已用/占用字节与全部成品档案")
async def get_storage() -> dict:
    return await manager.storage_snapshot()


@app.get("/health", tags=["ops"], summary="健康检查")
async def health() -> dict:
    return {
        "status": "ok",
        "max_slots": manager.max_slots,
        "storage_quota_bytes": manager.storage_quota_bytes,
    }
