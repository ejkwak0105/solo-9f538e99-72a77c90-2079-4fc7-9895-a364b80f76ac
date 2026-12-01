"""任务与子进程槽位调度管理器（含成品配额留存）。

对冲调度规则（原有）：
  * 固定数量的子进程槽位（默认 2），进程实际退出后槽位才释放；
  * 每个瓦片一个 Job，首份尝试为 original，最多再加跑一次 duplicate；
  * original 运行时间超过该 Job 的对冲阈值仍未出图、且有空槽、且系统中
    没有排队等待的 original 时，启动 duplicate；
  * 同一瓦片首份成功的成品即交付，终止该瓦片其余仍在跑的进程；
  * 所有已启动的尝试都结束仍无成品 -> Job 失败；
  * 有新瓦片排队等槽时，撤掉“原进程仍在运行”的副本（duplicate）以让位；
  * 被终止的进程只有在后续 tick 中确认实际退出，才真正腾出槽位。

成品留存 / 配额规则（本次新增）：
  * 配额按“已入库 PNG 的实际字节数”计算，环境变量 STORAGE_QUOTA_BYTES
    设定本次运行的成品留存上限；0 或留空表示不限；
  * 成品入库与回收在同一把锁内一次性生效（原子事务）：
      - 空间不足时，先回收“入库最早的可回收成品”，逐份回收直到放得下；
      - 可回收 = 当前没有正在进行的下载（active_downloads == 0）且
        不是所属瓦片最近入库的那份（每瓦片最新一份永久保留）；
      - 同一瓦片的新图入库时，上一份自动失去“最新”身份、变为可回收；
  * 正在下载的成品仍计入配额，且在该笔下载结束（传完或客户端断开）前
    不可回收；慢下载期间其他下载与放得下的新图照常办理（下载流在锁外
    分块传输，仅在登记/释放下载时短暂持锁）；
  * 回收后仍腾不够 -> 拒绝本次入库：作业置为 space_insufficient，
    已有成品不受影响、照常下载。
"""
from __future__ import annotations

import asyncio
import os
import sys
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from .tiles import all_tile_ids, generate_builtin_tiles, tile_path

# 尝试 / 任务状态
ST_RUNNING = "running"        # 进程存活
ST_STOPPING = "stopping"      # 已发终止信号，等待实际退出
ST_SUCCEEDED = "succeeded"    # 进程退出码 0 且成品存在
ST_FAILED = "failed"          # 进程非零退出 / 未产出成品
ST_KILLED = "killed"          # 被调度器终止后退出

JOB_PENDING = "pending"       # original 尚未启动
JOB_RUNNING = "running"
JOB_SUCCEEDED = "succeeded"
JOB_FAILED = "failed"
# 成品因配额不足被拒绝入库（worker 已出图，但回收后仍腾不够空间）
JOB_SPACE_INSUFFICIENT = "space_insufficient"

KIND_ORIGINAL = "original"
KIND_DUPLICATE = "duplicate"

# 成品档案状态
ART_AVAILABLE = "available"        # 在库、可下载
ART_RECYCLED = "recycled"          # 已被配额回收
ART_REJECTED = "space_insufficient"  # 从未入库（空间不足被拒）

_ENDED_STATES = {ST_SUCCEEDED, ST_FAILED, ST_KILLED}
_PROCESS_ALIVE_STATES = {ST_RUNNING, ST_STOPPING}
_JOB_TERMINAL = {JOB_SUCCEEDED, JOB_FAILED, JOB_SPACE_INSUFFICIENT}


class DownloadDenied(Exception):
    """成品当前不可下载（已回收 / 空间不足 / 无成品 / 文件丢失）。"""

    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


def parse_quota(value: Optional[str]) -> int:
    """解析 STORAGE_QUOTA_BYTES。

    支持纯字节整数（如 "1048576"）以及 K/M/G/T 后缀（1024 进制，
    如 "1M"、"512k"）。空值/0 表示不限；非法值启动即报错（快速失败）。
    """
    if value is None:
        return 0
    text = str(value).strip()
    if not text:
        return 0
    mult = 1
    suffix = text[-1].lower()
    factors = {"k": 1024, "m": 1024 ** 2, "g": 1024 ** 3, "t": 1024 ** 4}
    if suffix in factors:
        mult = factors[suffix]
        text = text[:-1].strip()
    try:
        num = int(text)
    except ValueError as exc:
        raise ValueError(f"非法 STORAGE_QUOTA_BYTES: {value!r}") from exc
    if num < 0:
        raise ValueError(f"STORAGE_QUOTA_BYTES 不能为负: {value!r}")
    return num * mult


@dataclass
class Artifact:
    """一份成品的留存档案（入库 / 回收 / 拒绝均留痕，供作业查询区分）。"""
    artifact_id: str               # 与作业 job_id 相同，文件名为 <job_id>.png
    job_id: str
    tile_id: str
    state: str = ART_AVAILABLE
    size_bytes: int = 0            # 实际 PNG 字节数（被回收后仍保留记账值）
    ingested_at: Optional[float] = None
    recycled_at: Optional[float] = None
    active_downloads: int = 0      # 正在进行的下载笔数
    path: Optional[str] = None
    reject_reason: Optional[str] = None

    @property
    def pinned(self) -> bool:
        return self.active_downloads > 0

    def to_dict(self) -> dict:
        return {
            "artifact_id": self.artifact_id,
            "job_id": self.job_id,
            "tile_id": self.tile_id,
            "state": self.state,
            "size_bytes": self.size_bytes,
            "ingested_at": self.ingested_at,
            "recycled_at": self.recycled_at,
            "active_downloads": self.active_downloads,
            "pinned": self.pinned,
            "path": self.path,
            "reject_reason": self.reject_reason,
        }


@dataclass
class Attempt:
    attempt_id: str
    kind: str
    configured_duration: float
    simulate_fail: bool
    state: str = ST_RUNNING
    returncode: Optional[int] = None
    started_at: float = field(default_factory=time.monotonic)
    ended_at: Optional[float] = None
    output_file: Optional[str] = None
    error: Optional[str] = None
    terminate_reason: Optional[str] = None
    process: Optional[asyncio.subprocess.Process] = field(
        default=None, repr=False)

    def to_dict(self) -> dict:
        return {
            "attempt_id": self.attempt_id,
            "kind": self.kind,
            "state": self.state,
            "configured_duration": self.configured_duration,
            "simulate_fail": self.simulate_fail,
            "returncode": self.returncode,
            "started_at": self.started_at,
            "ended_at": self.ended_at,
            "elapsed": (self.ended_at - self.started_at)
            if self.ended_at is not None
            else (time.monotonic() - self.started_at),
            "output_file": self.output_file,
            "error": self.error,
            "terminate_reason": self.terminate_reason,
        }


@dataclass
class Job:
    job_id: str
    tile_id: str
    hedge_threshold: float
    original_duration: float
    duplicate_duration: float
    original_fail: bool
    duplicate_fail: bool
    state: str = JOB_PENDING
    attempts: list[Attempt] = field(default_factory=list)
    result_attempt_id: Optional[str] = None
    result_path: Optional[str] = None
    result_size_bytes: Optional[int] = None
    error: Optional[str] = None
    created_at: float = field(default_factory=time.monotonic)
    done_at: Optional[float] = None

    @property
    def original(self) -> Optional[Attempt]:
        return self.attempts[0] if self.attempts else None

    @property
    def duplicate(self) -> Optional[Attempt]:
        for a in self.attempts[1:]:
            return a
        return None

    def to_dict(self) -> dict:
        return {
            "job_id": self.job_id,
            "tile_id": self.tile_id,
            "state": self.state,
            "hedge_threshold": self.hedge_threshold,
            "original_duration": self.original_duration,
            "duplicate_duration": self.duplicate_duration,
            "original_fail": self.original_fail,
            "duplicate_fail": self.duplicate_fail,
            "attempts": [a.to_dict() for a in self.attempts],
            "result_attempt_id": self.result_attempt_id,
            "result_path": self.result_path,
            "result_size_bytes": self.result_size_bytes,
            "error": self.error,
            "created_at": self.created_at,
            "done_at": self.done_at,
        }


class JobManager:
    def __init__(self, max_slots: int, static_dir: Path, out_dir: Path,
                 tick_interval: float = 0.1,
                 default_hedge_threshold: float = 2.0,
                 storage_quota_bytes: int = 0) -> None:
        self.max_slots = max_slots
        self.static_dir = Path(static_dir)
        self.out_dir = Path(out_dir)
        self.tick_interval = tick_interval
        self.default_hedge_threshold = default_hedge_threshold
        # 0 表示不设留存上限
        self.storage_quota_bytes = max(0, int(storage_quota_bytes))

        self.static_dir.mkdir(parents=True, exist_ok=True)
        self.out_dir.mkdir(parents=True, exist_ok=True)
        generate_builtin_tiles(self.static_dir)

        self._jobs: dict[str, Job] = {}
        # job_id -> Artifact（仅成功出图的作业会建立档案，含被回收/被拒）
        self._artifacts: dict[str, Artifact] = {}
        self._lock = asyncio.Lock()
        self._tick_task: Optional[asyncio.Task] = None

    # ------------------------------------------------------------------ 生命周期
    async def start(self) -> None:
        if self._tick_task is None:
            self._tick_task = asyncio.create_task(self._tick_loop())

    async def stop(self) -> None:
        if self._tick_task is not None:
            self._tick_task.cancel()
            try:
                await self._tick_task
            except asyncio.CancelledError:
                pass
            self._tick_task = None
        async with self._lock:
            for job in self._jobs.values():
                for att in job.attempts:
                    if att.state in _PROCESS_ALIVE_STATES and att.process:
                        att.process.terminate()

    def list_tile_ids(self) -> list[str]:
        return all_tile_ids()

    # ------------------------------------------------------------------ 提交 / 查询
    async def submit(self, tile_id: str, hedge_threshold: Optional[float],
                     original_duration: float, duplicate_duration: float,
                     original_fail: bool, duplicate_fail: bool) -> Job:
        if tile_id not in all_tile_ids():
            raise KeyError(tile_id)
        job = Job(
            job_id=uuid.uuid4().hex,
            tile_id=tile_id,
            hedge_threshold=(self.default_hedge_threshold
                             if hedge_threshold is None
                             else hedge_threshold),
            original_duration=max(0.0, original_duration),
            duplicate_duration=max(0.0, duplicate_duration),
            original_fail=original_fail,
            duplicate_fail=duplicate_fail,
        )
        async with self._lock:
            self._jobs[job.job_id] = job
        return job

    async def get_job(self, job_id: str) -> Optional[Job]:
        async with self._lock:
            return self._jobs.get(job_id)

    async def list_jobs(self) -> list[Job]:
        async with self._lock:
            return list(self._jobs.values())

    async def slot_snapshot(self) -> tuple[int, int]:
        """返回 (已占用槽位, 排队原任务数)。"""
        async with self._lock:
            jobs = list(self._jobs.values())
            return (self._occupied_slots(jobs),
                    len(self._queued_originals(jobs)))

    async def job_view(self, job: Job) -> dict:
        """作业详情 + 成品档案（可下载 / 已回收 / 空间不足 一目了然）。"""
        async with self._lock:
            data = job.to_dict()
            art = self._artifacts.get(job.job_id)
            data["artifact"] = art.to_dict() if art else None
            data["downloadable"] = (
                art is not None and art.state == ART_AVAILABLE
                and art.path is not None and Path(art.path).exists()
            )
            if art is not None:
                if art.state == ART_RECYCLED:
                    data["availability"] = "recycled"
                elif art.state == ART_REJECTED:
                    data["availability"] = "space_insufficient"
                else:
                    data["availability"] = "downloadable"
            else:
                data["availability"] = "none"
            return data

    async def storage_snapshot(self) -> dict:
        """配额与全部成品档案（按入库时间排序）。"""
        async with self._lock:
            available = [a for a in self._artifacts.values()
                         if a.state == ART_AVAILABLE]
            used = sum(a.size_bytes for a in available)
            pinned = sum(a.size_bytes for a in available if a.pinned)
            artifacts = sorted(
                self._artifacts.values(),
                key=lambda a: (a.ingested_at is None,
                               a.ingested_at if a.ingested_at is not None
                               else 0.0,
                               a.artifact_id),
            )
            return {
                "quota_bytes": self.storage_quota_bytes,
                "unlimited": self.storage_quota_bytes == 0,
                "used_bytes": used,
                "pinned_bytes": pinned,      # 正在下载、暂不可回收的部分
                "recyclable_bytes": used - pinned,
                "available_bytes": (self.storage_quota_bytes - used
                                    if self.storage_quota_bytes else None),
                "available_artifacts": len(available),
                "total_artifacts": len(self._artifacts),
                "artifacts": [a.to_dict() for a in artifacts],
            }

    # ------------------------------------------------------------------ 槽位核算
    def _occupied_slots(self, jobs: list[Job]) -> int:
        return sum(
            1 for job in jobs for a in job.attempts
            if a.state in _PROCESS_ALIVE_STATES
        )

    def _queued_originals(self, jobs: list[Job]) -> list[Job]:
        return [j for j in jobs if j.state == JOB_PENDING and not j.attempts]

    # ------------------------------------------------------------------ 主循环
    async def _tick_loop(self) -> None:
        while True:
            try:
                await self._tick()
            except asyncio.CancelledError:
                raise
            except Exception:  # 调度循环不能因单次异常退出
                import logging
                logging.getLogger("tile-scheduler").exception("tick failed")
            await asyncio.sleep(self.tick_interval)

    async def _tick(self) -> None:
        async with self._lock:
            jobs = list(self._jobs.values())

            self._reap(jobs)
            self._mark_terminal_jobs(jobs)
            preemptions = self._plan_preemption(jobs)
            original_launches = self._plan_original_launches(jobs)
            duplicate_launches = self._plan_duplicate_launches(jobs)

        # 子进程创建 / 信号发送放到锁外执行（涉及 await / 系统调用）
        for att, reason in preemptions:
            self._terminate(att, reason)

        for job, kind in original_launches + duplicate_launches:
            await self._spawn(job, kind)

    # ---------------- 回收已退出进程（实际退出才释放槽位）
    def _reap(self, jobs: list[Job]) -> None:
        now = time.monotonic()
        for job in jobs:
            for att in job.attempts:
                if att.state not in _PROCESS_ALIVE_STATES:
                    continue
                proc = att.process
                if proc is None or proc.returncode is None:
                    continue  # 尚未实际退出，槽位继续占用

                att.returncode = proc.returncode
                att.ended_at = now
                output = self.out_dir / f"{att.attempt_id}.png"
                if proc.returncode == 0 and output.exists():
                    self._handle_attempt_success(job, att, output)
                elif att.state == ST_STOPPING:
                    att.state = ST_KILLED
                    att.error = (att.error or
                                 f"terminated (exit {proc.returncode})")
                    self._cleanup_orphan_output(output)
                else:
                    att.state = ST_FAILED
                    att.error = f"worker exited with code {proc.returncode}"
                    self._cleanup_orphan_output(output)

    # ---------------- 首份成功：过配额闸，入库或拒绝（与回收一起生效）
    def _handle_attempt_success(self, job: Job, att: Attempt,
                                output: Path) -> None:
        if job.state in _JOB_TERMINAL:
            # 已有定论：这份属于多余产出，丢弃并保持原交付结果
            self._cleanup_orphan_output(output)
            return

        try:
            size = output.stat().st_size
        except OSError:
            att.state = ST_FAILED
            att.ended_at = att.ended_at or time.monotonic()
            att.error = "output unreadable after worker success"
            self._cleanup_orphan_output(output)
            return

        accept, evict, reason = self._plan_ingestion(job, size)
        if accept:
            self._apply_ingestion(job, att, output, size, evict)
        else:
            self._reject_ingestion(job, att, output, size, reason)

        # 无论入库还是拒绝，该作业已定论，停掉同块其余在跑进程
        for other in job.attempts:
            if other is att:
                continue
            if other.state in _PROCESS_ALIVE_STATES:
                self._terminate(other, "first_success_delivered")

    def _available_artifacts(self) -> list[Artifact]:
        return [a for a in self._artifacts.values()
                if a.state == ART_AVAILABLE]

    def _latest_artifact_ids(self) -> set[str]:
        """每个瓦片最近入库（ingested_at 最大）的在库成品 ID。"""
        latest: dict[str, Artifact] = {}
        for art in self._available_artifacts():
            cur = latest.get(art.tile_id)
            if (cur is None
                    or (art.ingested_at or 0.0) > (cur.ingested_at or 0.0)
                    or (art.ingested_at == cur.ingested_at
                        and art.artifact_id > cur.artifact_id)):
                latest[art.tile_id] = art
        return {a.artifact_id for a in latest.values()}

    def _plan_ingestion(
            self, job: Job, size: int
    ) -> tuple[bool, list[Artifact], Optional[str]]:
        """在当前状态上推演本次入库：(是否接受, 待回收档案, 拒绝原因)。

        不修改任何状态；回收候选按入库最早优先，且必须同时满足：
        非本瓦片最新成品、当前无下载占用。
        """
        quota = self.storage_quota_bytes
        if quota == 0:
            return True, [], None  # 不限配额

        used = sum(a.size_bytes for a in self._available_artifacts())
        if used + size <= quota:
            return True, [], None

        protected = self._latest_artifact_ids()
        # 同一瓦片的新图入库时，上一份将被新成品取代，按规则可“一并回收”：
        # 它不再受“每瓦片最新一份”保护（仍受下载占用保护，见 pinned 过滤）。
        current_same_tile = [
            a for a in self._available_artifacts()
            if a.tile_id == job.tile_id
        ]
        for old in current_same_tile:
            protected.discard(old.artifact_id)
        # 入库最早的可回收成品优先；同刻以 artifact_id 定序，保证确定性
        candidates = sorted(
            (a for a in self._available_artifacts()
             if a.artifact_id not in protected and not a.pinned),
            key=lambda a: ((a.ingested_at or 0.0), a.artifact_id),
        )
        evict: list[Artifact] = []
        projected = used
        for art in candidates:
            if projected + size <= quota:
                break
            evict.append(art)
            projected -= art.size_bytes
        if projected + size <= quota:
            return True, evict, None

        pinned = [a for a in self._available_artifacts() if a.pinned]
        reason = (
            f"quota {quota}B 不足：新成品 {size}B，已用 {used}B；"
            f"回收 {len(evict)} 份后仍需 "
            f"{projected + size - quota}B"
            + (f"，另有 {len(pinned)} 份正在下载不可回收" if pinned else "")
        )
        return False, evict, reason

    def _apply_ingestion(self, job: Job, att: Attempt, output: Path,
                         size: int, evict: list[Artifact]) -> None:
        """入库 + 回收一次性生效（同一把锁内）。

        顺序：先尝试回收全部旧成品，全部成功后才原子改名新成品。这样任一
        系统调用失败都发生在“提交”之前，磁盘与档案均保持原样，整笔不生效。
        """
        canonical = self.out_dir / f"{job.job_id}.png"
        try:
            for art in evict:  # 第一步：回收旧成品（任一则整体放弃）
                if art.path:
                    Path(art.path).unlink()
            # 第二步：原子改名新成品（提交点）；失败则旧成品都还在
            os.replace(output, canonical)
        except OSError as exc:
            # 任何失败都在提交前：不修改任何档案状态，本次新图清理掉即可
            self._cleanup_orphan_output(output)
            self._cleanup_orphan_output(canonical)
            self._reject_ingestion(
                job, att, output, size,
                f"入库事务失败（已放弃，无成品被回收）: {exc}")
            return

        now = time.monotonic()
        for art in evict:
            art.state = ART_RECYCLED
            art.recycled_at = now
            old_job = self._jobs.get(art.job_id)
            if old_job is not None:
                # 作业本身仍属“成功出图”，只是成品事后被配额回收；
                # 可用性以 artifact.state / availability 表达，作业状态不改，
                # 避免把已成功的作业误报为 failed。
                old_job.error = (
                    "成品已被配额回收（recycled）：为给新成品腾空间，"
                    "该作业成品已从留存中删除")
                old_job.result_path = None
                old_job.result_size_bytes = None

        att.state = ST_SUCCEEDED
        att.output_file = str(canonical)
        artifact = Artifact(
            artifact_id=job.job_id,
            job_id=job.job_id,
            tile_id=job.tile_id,
            state=ART_AVAILABLE,
            size_bytes=size,
            ingested_at=now,
            path=str(canonical),
        )
        self._artifacts[job.job_id] = artifact
        job.result_path = str(canonical)
        job.result_attempt_id = att.attempt_id
        job.result_size_bytes = size
        job.state = JOB_SUCCEEDED
        job.done_at = now
        job.error = None

    def _reject_ingestion(self, job: Job, att: Attempt, output: Path,
                          size: int, reason: str) -> None:
        """腾不够 -> 拒绝入库：删本次新图，原有成品与档案一律不动。"""
        now = time.monotonic()
        self._cleanup_orphan_output(output)
        att.state = ST_SUCCEEDED  # worker 确实出图成功，被拒的是“入库”
        att.output_file = None
        att.error = f"ingestion rejected: {reason}"
        artifact = Artifact(
            artifact_id=job.job_id,
            job_id=job.job_id,
            tile_id=job.tile_id,
            state=ART_REJECTED,
            size_bytes=size,
            ingested_at=None,
            path=None,
            reject_reason=reason,
        )
        self._artifacts[job.job_id] = artifact
        job.result_path = None
        job.result_attempt_id = att.attempt_id
        job.result_size_bytes = None
        job.state = JOB_SPACE_INSUFFICIENT
        job.done_at = now
        job.error = reason

    # ---------------- 任务终态判定
    def _mark_terminal_jobs(self, jobs: list[Job]) -> None:
        for job in jobs:
            if job.state in _JOB_TERMINAL:
                continue
            if not job.attempts:
                continue  # 还在排队
            if any(a.state in _PROCESS_ALIVE_STATES for a in job.attempts):
                job.state = JOB_RUNNING
                continue
            # 所有已启动的尝试都结束了
            if any(a.state == ST_SUCCEEDED for a in job.attempts):
                # 兜底：正常情况下 _handle_attempt_success 已处理
                job.state = JOB_SUCCEEDED
                job.done_at = time.monotonic()
            else:
                job.state = JOB_FAILED
                job.done_at = time.monotonic()
                job.error = ("all attempts ended without a thumbnail "
                             f"({len(job.attempts)} attempt(s))")

    # ---------------- 让位：新瓦片等槽时撤掉副本（原进程仍在跑的）
    def _plan_preemption(self, jobs: list[Job]) -> list[tuple[Attempt, str]]:
        actions: list[tuple[Attempt, str]] = []
        if not self._queued_originals(jobs):
            return actions
        while self._occupied_slots(jobs) >= self.max_slots:
            victim: Optional[Attempt] = None
            for job in jobs:
                dup = job.duplicate
                original = job.original
                if (dup is not None and dup.state == ST_RUNNING
                        and original is not None
                        and original.state == ST_RUNNING):
                    victim = dup
                    break
            if victim is None:
                break  # 没有可撤的副本，排队任务继续等
            victim.state = ST_STOPPING
            victim.terminate_reason = "preempted_for_queued_original"
            victim.error = "preempted: slot yielded to a queued tile"
            actions.append((victim, victim.terminate_reason))
        return actions

    # ---------------- 启动排队的原任务
    def _plan_original_launches(
            self, jobs: list[Job]) -> list[tuple[Job, str]]:
        launches: list[tuple[Job, str]] = []
        for job in self._queued_originals(jobs):
            if self._occupied_slots(jobs) >= self.max_slots:
                break
            launches.append((job, KIND_ORIGINAL))
            # 占位：先登记一个 running 尝试，避免同一 tick 重复分配槽位
            att = Attempt(
                attempt_id=uuid.uuid4().hex,
                kind=KIND_ORIGINAL,
                configured_duration=job.original_duration,
                simulate_fail=job.original_fail,
            )
            job.attempts.append(att)
            job.state = JOB_RUNNING
        return launches

    # ---------------- 对冲：超阈值仍未出图则加跑一次副本
    def _plan_duplicate_launches(
            self, jobs: list[Job]) -> list[tuple[Job, str]]:
        launches: list[tuple[Job, str]] = []
        if self._queued_originals(jobs):
            return launches  # 有原任务排队时不加跑副本
        now = time.monotonic()
        for job in jobs:
            if job.state not in (JOB_RUNNING, JOB_PENDING):
                continue
            original = job.original
            if (original is None or original.state != ST_RUNNING
                    or job.duplicate is not None):
                continue  # 只加跑一次；且原进程须仍在运行
            if now - original.started_at < job.hedge_threshold:
                continue
            if self._occupied_slots(jobs) >= self.max_slots:
                continue
            att = Attempt(
                attempt_id=uuid.uuid4().hex,
                kind=KIND_DUPLICATE,
                configured_duration=job.duplicate_duration,
                simulate_fail=job.duplicate_fail,
            )
            job.attempts.append(att)
            launches.append((job, KIND_DUPLICATE))
        return launches

    # ------------------------------------------------------------------ 下载占用
    async def begin_download(self, job_id: str) -> tuple[Path, str]:
        """登记一笔下载并返回 (文件路径, 下载文件名)。

        登记后该成品在下载结束前不可回收；不可下载时抛 DownloadDenied，
        路由层映射为 404 / 409 / 410。
        """
        async with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise DownloadDenied(404, "job not found")
            art = self._artifacts.get(job_id)
            if art is None:
                raise DownloadDenied(
                    409, f"job 尚未出图（当前状态: {job.state}）")
            if art.state == ART_RECYCLED:
                raise DownloadDenied(
                    410, "成品已被配额回收（recycled），无法下载")
            if art.state == ART_REJECTED:
                raise DownloadDenied(
                    409, "成品因存储空间不足未入库（space_insufficient）")
            if not art.path:
                raise DownloadDenied(409, "该作业无在库成品")
            path = Path(art.path)
            if not path.exists():
                raise DownloadDenied(410, "成品文件已丢失")
            art.active_downloads += 1
            return path, f"{job.tile_id}-thumb.png"

    async def end_download(self, job_id: str) -> None:
        """一笔下载结束（传完或断开）：释放占用，之后才可被回收。"""
        async with self._lock:
            art = self._artifacts.get(job_id)
            if art is not None and art.active_downloads > 0:
                art.active_downloads -= 1

    # ------------------------------------------------------------------ 进程操作
    def _terminate(self, att: Attempt, reason: str) -> None:
        if att.state not in _PROCESS_ALIVE_STATES or att.process is None:
            return
        if att.state == ST_RUNNING:
            att.state = ST_STOPPING
        att.terminate_reason = reason
        if not att.error:
            att.error = f"terminated: {reason}"
        att.process.terminate()

    async def _spawn(self, job: Job, kind: str) -> None:
        att = job.attempts[-1] if kind == KIND_DUPLICATE else next(
            a for a in job.attempts if a.kind == KIND_ORIGINAL
            and a.process is None)
        src = tile_path(self.static_dir, job.tile_id)
        if not src.exists():
            att.state = ST_FAILED
            att.ended_at = time.monotonic()
            att.error = f"source tile missing: {src}"
            return
        try:
            proc = await asyncio.create_subprocess_exec(
                sys.executable, "-m", "app.worker",
                "--tile-id", job.tile_id,
                "--attempt-id", att.attempt_id,
                "--static-dir", str(self.static_dir),
                "--out-dir", str(self.out_dir),
                "--duration", str(att.configured_duration),
                *(("--fail",) if att.simulate_fail else ()),
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
                env={**os.environ, "PYTHONUNBUFFERED": "1"},
            )
        except (OSError, RuntimeError) as exc:
            # 系统调用失败：占位尝试不能一直占着槽位，直接判失败
            att.state = ST_FAILED
            att.ended_at = time.monotonic()
            att.error = f"spawn failed: {exc}"
            return
        att.process = proc
        att.started_at = time.monotonic()
        att.state = ST_RUNNING

    @staticmethod
    def _cleanup_orphan_output(path: Path) -> None:
        try:
            if path and path.exists():
                path.unlink()
        except OSError:
            pass
