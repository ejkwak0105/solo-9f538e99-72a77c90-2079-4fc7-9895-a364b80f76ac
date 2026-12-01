"""任务与子进程槽位调度管理器。

规则（对应需求）：
  * 固定数量的子进程槽位（默认 2），进程实际退出后槽位才释放；
  * 每个瓦片一个 Job，首份尝试为 original，最多再加跑一次 duplicate；
  * original 运行时间超过该 Job 的对冲阈值仍未出图、且有空槽、且系统中
    没有排队等待的 original 时，启动 duplicate；
  * 同一瓦片首份成功的成品即交付，终止该瓦片其余仍在跑的进程；
  * 所有已启动的尝试都结束仍无成品 -> Job 失败；
  * 有新瓦片排队等槽时，撤掉“原进程仍在运行”的副本（duplicate）以让位；
  * 被终止的进程只有在后续 tick 中确认实际退出，才真正腾出槽位。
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

KIND_ORIGINAL = "original"
KIND_DUPLICATE = "duplicate"

_ENDED_STATES = {ST_SUCCEEDED, ST_FAILED, ST_KILLED}
_PROCESS_ALIVE_STATES = {ST_RUNNING, ST_STOPPING}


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
            "error": self.error,
            "created_at": self.created_at,
            "done_at": self.done_at,
        }


class JobManager:
    def __init__(self, max_slots: int, static_dir: Path, out_dir: Path,
                 tick_interval: float = 0.1,
                 default_hedge_threshold: float = 2.0) -> None:
        self.max_slots = max_slots
        self.static_dir = Path(static_dir)
        self.out_dir = Path(out_dir)
        self.tick_interval = tick_interval
        self.default_hedge_threshold = default_hedge_threshold

        self.static_dir.mkdir(parents=True, exist_ok=True)
        self.out_dir.mkdir(parents=True, exist_ok=True)
        generate_builtin_tiles(self.static_dir)

        self._jobs: dict[str, Job] = {}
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
                    att.state = ST_SUCCEEDED
                    att.output_file = str(output)
                    self._deliver_first_success(job, att)
                elif att.state == ST_STOPPING:
                    att.state = ST_KILLED
                    att.error = (att.error or
                                 f"terminated (exit {proc.returncode})")
                    self._cleanup_orphan_output(output)
                else:
                    att.state = ST_FAILED
                    att.error = f"worker exited with code {proc.returncode}"
                    self._cleanup_orphan_output(output)

    def _deliver_first_success(self, job: Job, att: Attempt) -> None:
        if job.state == JOB_SUCCEEDED:
            # 已有首份成品：这份属于多余产出，丢弃并保持原交付结果
            self._cleanup_orphan_output(Path(att.output_file or ""))
            att.output_file = None
            return

        canonical = self.out_dir / f"{job.job_id}.png"
        try:
            os.replace(att.output_file, canonical)
        except OSError:
            canonical = Path(att.output_file)
        att.output_file = str(canonical)
        job.result_path = str(canonical)
        job.result_attempt_id = att.attempt_id
        job.state = JOB_SUCCEEDED
        job.done_at = time.monotonic()
        job.error = None

        # 停掉同块其余仍在跑的进程（实际退出由后续 tick 回收）
        for other in job.attempts:
            if other is att:
                continue
            if other.state in _PROCESS_ALIVE_STATES:
                self._terminate(other, "first_success_delivered")

    # ---------------- 任务终态判定
    def _mark_terminal_jobs(self, jobs: list[Job]) -> None:
        for job in jobs:
            if job.state in (JOB_SUCCEEDED, JOB_FAILED):
                continue
            if not job.attempts:
                continue  # 还在排队
            if any(a.state in _PROCESS_ALIVE_STATES for a in job.attempts):
                job.state = JOB_RUNNING
                continue
            # 所有已启动的尝试都结束了
            if any(a.state == ST_SUCCEEDED for a in job.attempts):
                # 兜底：正常情况下 _deliver_first_success 已处理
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
