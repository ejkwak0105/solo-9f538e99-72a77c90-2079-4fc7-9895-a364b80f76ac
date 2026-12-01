"""FastAPI 应用：提交一批瓦片、查看尝试状态、下载成品。

运行后访问 /docs 可通过 Swagger UI 提交任务。
"""
from __future__ import annotations

import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field, field_validator

from .manager import (
    JOB_SUCCEEDED,
    JobManager,
)
from .tiles import all_tile_ids

STATIC_DIR = Path(os.environ.get("STATIC_DIR", "/data/static"))
OUT_DIR = Path(os.environ.get("OUT_DIR", "/data/output"))
MAX_SLOTS = int(os.environ.get("MAX_SLOTS", "2"))
HEDGE_THRESHOLD = float(os.environ.get("HEDGE_THRESHOLD", "2.0"))
TICK_INTERVAL = float(os.environ.get("TICK_INTERVAL", "0.1"))

manager = JobManager(
    max_slots=MAX_SLOTS,
    static_dir=STATIC_DIR,
    out_dir=OUT_DIR,
    tick_interval=TICK_INTERVAL,
    default_hedge_threshold=HEDGE_THRESHOLD,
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
        "固定子进程槽位（默认 2）的对冲调度：原任务超时未出图且有空槽、"
        "无排队原任务时加跑一次副本；首份成功成品即交付，其余进程终止；"
        "新瓦片排队时撤掉原进程仍在跑的副本让位。"
    ),
    version="1.0.0",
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


@app.get("/tiles", tags=["tiles"], summary="列出内置地图图块")
async def list_tiles() -> dict:
    return {"tiles": manager.list_tile_ids(), "count": len(manager.list_tile_ids())}


@app.get("/tiles/{tile_id}", tags=["tiles"], summary="查看内置图块原图")
async def get_tile_image(tile_id: str) -> FileResponse:
    if tile_id not in all_tile_ids():
        raise HTTPException(status_code=404, detail="unknown tile_id")
    path = STATIC_DIR / f"{tile_id}.png"
    return FileResponse(path, media_type="image/png")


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
    return BatchSubmitResponse(
        job_ids=[j.job_id for j in jobs],
        jobs=[j.to_dict() for j in jobs],
    )


@app.get("/jobs", tags=["jobs"], summary="查看全部任务及尝试状态")
async def list_jobs() -> dict:
    jobs = await manager.list_jobs()
    occupied, queued = await manager.slot_snapshot()
    return {
        "max_slots": manager.max_slots,
        "occupied_slots": occupied,
        "queued_originals": queued,
        "jobs": [j.to_dict() for j in jobs],
    }


@app.get("/jobs/{job_id}", tags=["jobs"], summary="查看单个任务及尝试状态")
async def get_job(job_id: str) -> dict:
    job = await manager.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return job.to_dict()


@app.get("/jobs/{job_id}/thumbnail", tags=["jobs"],
         summary="下载成品缩略图（首份成功的尝试产出）")
async def download_thumbnail(job_id: str) -> FileResponse:
    job = await manager.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    if job.state != JOB_SUCCEEDED or not job.result_path:
        raise HTTPException(
            status_code=409,
            detail=f"job 尚未出图（当前状态: {job.state}）",
        )
    path = Path(job.result_path)
    if not path.exists():
        raise HTTPException(status_code=410, detail="成品文件已丢失")
    return FileResponse(
        path,
        media_type="image/png",
        filename=f"{job.tile_id}-thumb.png",
    )


@app.get("/health", tags=["ops"], summary="健康检查")
async def health() -> dict:
    return {"status": "ok", "max_slots": manager.max_slots}
