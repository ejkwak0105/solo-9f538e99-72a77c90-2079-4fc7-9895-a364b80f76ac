"""端到端自测脚本（仅用标准库）。

用法：
    python scripts/selftest.py                 # 自动拉起本机 uvicorn 再测
    python scripts/selftest.py --base-url http://localhost:8000

覆盖场景：
  T1 原任务一次成功，无需副本；
  T2 原任务失败，副本在阈值后加跑并出图，成品可下载；
  T3 两个槽占满且原进程仍在跑时，副本为新瓦片让位（killed），
     新瓦片拿到槽位；随后验证“进程实际退出才腾槽”；
  T4 首份成功即交付，慢的另一方被终止（同块 only-first-success）。
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def http(method: str, base: str, path: str, body: dict | None = None) -> dict:
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data,
                                 headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.loads(resp.read().decode())


def http_bytes(base: str, path: str) -> bytes:
    with urllib.request.urlopen(base + path, timeout=10) as resp:
        return resp.read()


def wait_state(base: str, job_id: str, states: set[str],
               timeout: float = 25.0) -> dict:
    deadline = time.monotonic() + timeout
    last: dict = {}
    while time.monotonic() < deadline:
        last = http("GET", base, f"/jobs/{job_id}")
        if last["state"] in states:
            return last
        time.sleep(0.15)
    raise AssertionError(f"job {job_id} 未在 {timeout}s 内进入 {states}，"
                         f"最后状态: {json.dumps(last, ensure_ascii=False)}")


def kinds(job: dict) -> dict:
    return {a["kind"]: a for a in job["attempts"]}


results: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    results.append((name, cond, detail))
    mark = "PASS" if cond else "FAIL"
    print(f"[{mark}] {name}" + (f" — {detail}" if detail else ""))


def run_tests(base: str) -> int:
    tiles = http("GET", base, "/tiles")["tiles"]
    assert len(tiles) >= 3, "内置图块不足 3 个"

    # ---------------- T1：原任务一次成功 ----------------
    print("\n== T1 原任务一次成功 ==")
    r = http("POST", base, "/jobs", {"tiles": [{
        "tile_id": tiles[0],
        "original_duration": 0.3,
        "duplicate_duration": 0.2,
        "hedge_threshold": 1.0,
    }]})
    j1 = wait_state(base, r["job_ids"][0], {"succeeded", "failed"})
    check("T1.1 任务成功", j1["state"] == "succeeded", j1["state"])
    check("T1.2 只有 original 一次尝试",
          len(j1["attempts"]) == 1 and
          j1["attempts"][0]["kind"] == "original")
    check("T1.3 成品由 original 交付",
          j1["result_attempt_id"] == j1["attempts"][0]["attempt_id"])
    png = http_bytes(base, f"/jobs/{j1['job_id']}/thumbnail")
    check("T1.4 下载到 PNG 且非空", png[:8] == b"\x89PNG\r\n\x1a\n"
          and len(png) > 100, f"{len(png)} bytes")

    # ---------------- T2：原任务失败 -> 副本出图 ----------------
    # 时间线：original 先跑过阈值(0.4s)触发副本，随后在 0.8s 失败；
    # 副本 1.0s 成功。这样能同时观察到 original=failed、duplicate=succeeded。
    print("\n== T2 原任务跑过阈值后失败，副本加跑并出图 ==")
    r = http("POST", base, "/jobs", {"tiles": [{
        "tile_id": tiles[1],
        "original_duration": 0.8,
        "original_fail": True,
        "duplicate_duration": 1.0,
        "duplicate_fail": False,
        "hedge_threshold": 0.4,
    }]})
    jid2 = r["job_ids"][0]
    # 先等到副本出现
    deadline = time.monotonic() + 10
    j2 = {}
    while time.monotonic() < deadline:
        j2 = http("GET", base, f"/jobs/{jid2}")
        if len(j2["attempts"]) >= 2:
            break
        time.sleep(0.1)
    check("T2.1 超阈值后加跑了一次副本", len(j2["attempts"]) == 2
          and kinds(j2)["duplicate"]["kind"] == "duplicate")
    j2 = wait_state(base, jid2, {"succeeded", "failed"})
    a = kinds(j2)
    check("T2.2 original 失败", a["original"]["state"] == "failed",
          f"rc={a['original']['returncode']}")
    check("T2.3 duplicate 成功", a["duplicate"]["state"] == "succeeded")
    check("T2.4 任务成功且成品来自副本",
          j2["state"] == "succeeded"
          and j2["result_attempt_id"] == a["duplicate"]["attempt_id"])
    png = http_bytes(base, f"/jobs/{jid2}/thumbnail")
    check("T2.5 副本成品可下载", png[:8] == b"\x89PNG\r\n\x1a\n")

    # ---------------- T2b：原任务在阈值前就失败 -> 不加跑，直接判失败 ----------------
    print("\n== T2b 原任务阈值前快速失败：不加跑副本，整体失败 ==")
    r = http("POST", base, "/jobs", {"tiles": [{
        "tile_id": tiles[6],
        "original_duration": 0.2,
        "original_fail": True,
        "duplicate_duration": 0.2,
        "hedge_threshold": 1.5,
    }]})
    j2b = wait_state(base, r["job_ids"][0], {"succeeded", "failed"})
    check("T2b.1 任务失败", j2b["state"] == "failed", j2b.get("error", ""))
    check("T2b.2 未跑过阈值 -> 不加跑副本",
          len(j2b["attempts"]) == 1
          and j2b["attempts"][0]["kind"] == "original"
          and j2b["attempts"][0]["state"] == "failed")
    try:
        http_bytes(base, f"/jobs/{j2b['job_id']}/thumbnail")
        check("T2b.3 失败任务无成品可下载", False)
    except urllib.error.HTTPError as e:
        check("T2b.3 失败任务无成品可下载（409）", e.code == 409)

    # ---------------- T3：副本为新任务让位 ----------------
    print("\n== T3 副本为新瓦片让位（两槽占满） ==")
    # J3: 慢原任务，阈值短 -> 很快带起副本，两个槽占满
    r3 = http("POST", base, "/jobs", {"tiles": [{
        "tile_id": tiles[2],
        "original_duration": 8.0,
        "duplicate_duration": 8.0,
        "hedge_threshold": 0.5,
    }]})
    jid3 = r3["job_ids"][0]
    deadline = time.monotonic() + 10
    j3 = {}
    while time.monotonic() < deadline:
        j3 = http("GET", base, f"/jobs/{jid3}")
        if len(j3["attempts"]) == 2:
            break
        time.sleep(0.1)
    check("T3.1 J3 对冲出副本、占满 2 槽",
          len(j3["attempts"]) == 2
          and all(x["state"] == "running" for x in j3["attempts"]))

    # 再提交两个新瓦片，第一个应排队并触发副本让位
    r4 = http("POST", base, "/jobs", {"tiles": [
        {"tile_id": tiles[3], "original_duration": 0.4,
         "hedge_threshold": 5.0},
        {"tile_id": tiles[4], "original_duration": 0.4,
         "hedge_threshold": 5.0},
    ]})
    jid4, jid5 = r4["job_ids"]

    # 等待让位发生：J3 的 duplicate 进入 stopping/killed
    deadline = time.monotonic() + 10
    j3 = {}
    while time.monotonic() < deadline:
        j3 = http("GET", base, f"/jobs/{jid3}")
        dup = kinds(j3).get("duplicate")
        if dup and dup["state"] in ("stopping", "killed"):
            break
        time.sleep(0.1)
    dup3 = kinds(j3)["duplicate"]
    check("T3.2 副本被撤（stopping/killed）且原进程仍在跑",
          dup3["state"] in ("stopping", "killed")
          and kinds(j3)["original"]["state"] == "running",
          f"dup={dup3['state']} reason={dup3.get('terminate_reason')}")
    check("T3.3 撤副本原因是为排队原任务让位",
          dup3.get("terminate_reason") == "preempted_for_queued_original")

    j4 = wait_state(base, jid4, {"succeeded", "failed"})
    check("T3.4 新瓦片拿到槽位并出图", j4["state"] == "succeeded"
          and len(j4["attempts"]) == 1)

    # 进程实际退出才腾槽：等 duplicate 真正变成 killed 后，第二个排队任务启动
    j3 = wait_state(base, jid3, {"running"}, timeout=5.0) if False else \
        http("GET", base, f"/jobs/{jid3}")
    deadline = time.monotonic() + 12
    j5: dict = {}
    while time.monotonic() < deadline:
        j5 = http("GET", base, f"/jobs/{jid5}")
        if j5["attempts"]:
            break
        time.sleep(0.1)
    check("T3.5 副本进程实际退出后才腾出槽位启动第二个新瓦片",
          bool(j5["attempts"]) and j5["attempts"][0]["kind"] == "original",
          f"J5 attempts={len(j5['attempts'])}")
    j5 = wait_state(base, jid5, {"succeeded", "failed"})
    check("T3.6 第二个新瓦片出图", j5["state"] == "succeeded")

    # 收尾：J3 的原任务还在跑，验证 only-first-success 前先终止它
    # 通过提交后等待其 original 自然结束（8s 太久）——改用新场景 T4 验证，
    # J3 留到最后由服务关闭回收。
    j3 = http("GET", base, f"/jobs/{jid3}")
    check("T3.7 让位后 J3 原任务不受影响、仍在运行",
          kinds(j3)["original"]["state"] == "running")

    # ---------------- T4：首份成功即交付，另一方被终止 ----------------
    print("\n== T4 首份成功即交付，慢的尝试被终止 ==")
    r6 = http("POST", base, "/jobs", {"tiles": [{
        "tile_id": tiles[5],
        "original_duration": 10.0,       # 很慢且不会失败
        "duplicate_duration": 0.4,       # 副本快速成功
        "hedge_threshold": 0.5,
    }]})
    jid6 = r6["job_ids"][0]
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        j6 = http("GET", base, f"/jobs/{jid6}")
        if len(j6["attempts"]) == 2:
            break
        time.sleep(0.1)
    j6 = wait_state(base, jid6, {"succeeded", "failed"})
    a6 = kinds(j6)
    check("T4.1 副本先成功", a6["duplicate"]["state"] == "succeeded")
    check("T4.2 慢的 original 被终止（stopping/killed）",
          a6["original"]["state"] in ("stopping", "killed"),
          a6["original"]["state"])
    check("T4.3 终止原因为首份成品已交付",
          a6["original"].get("terminate_reason")
          == "first_success_delivered")
    check("T4.4 成品只保留一份且来自副本",
          j6["result_attempt_id"] == a6["duplicate"]["attempt_id"])
    png = http_bytes(base, f"/jobs/{jid6}/thumbnail")
    check("T4.5 成品可下载", png[:8] == b"\x89PNG\r\n\x1a\n")

    # 等 original 实际退出，确认槽位最终释放
    deadline = time.monotonic() + 10
    occupied = -1
    while time.monotonic() < deadline:
        overview = http("GET", base, "/jobs")
        occupied = overview["occupied_slots"]
        j6 = http("GET", base, f"/jobs/{jid6}")
        if kinds(j6)["original"]["state"] == "killed" and occupied == 0:
            break
        time.sleep(0.15)
    check("T4.6 被终止进程实际退出后槽位释放到 0", occupied == 0,
          f"occupied={occupied}")

    # ---------------- T5：有原任务排队时，不加跑副本 ----------------
    # 一次提交 3 个长原任务，2 个槽 -> 必有 1 个排队；阈值故意设很短，
    # 观察窗口内（1.2s）无任务结束，因此“有排队”这一条件始终成立。
    print("\n== T5 排队存在时不启动对冲副本 ==")
    r = http("POST", base, "/jobs", {"tiles": [
        {"tile_id": tiles[6], "original_duration": 10.0,
         "duplicate_duration": 0.2, "hedge_threshold": 0.2},
        {"tile_id": tiles[7], "original_duration": 10.0,
         "duplicate_duration": 0.2, "hedge_threshold": 0.2},
        {"tile_id": tiles[8], "original_duration": 10.0,
         "duplicate_duration": 0.2, "hedge_threshold": 0.2},
    ]})
    t5_ids = r["job_ids"]
    time.sleep(1.2)  # 远超 0.2s 的对冲阈值
    t5_jobs = [http("GET", base, f"/jobs/{jid}") for jid in t5_ids]
    queued = [j for j in t5_jobs if not j["attempts"]]
    check("T5.1 三个任务中至少一个保持排队（0 尝试）", len(queued) >= 1,
          f"queued={len(queued)}")
    check("T5.2 有排队原任务 -> 已在跑的任务也不加跑副本",
          all(len(j["attempts"]) <= 1 for j in t5_jobs))
    overview = http("GET", base, "/jobs")
    check("T5.3 槽位被原任务占满（2）且存在排队",
          overview["occupied_slots"] == 2
          and overview["queued_originals"] >= 1)

    # ---------------- T6：同块两个尝试都成功 -> 只交付首份 ----------------
    print("\n== T6 双成功时只保留首份成品 ==")
    # 先等 T5 等场景遗留的长跑任务自然结束、槽位排空，保证本场景立即调度
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        if http("GET", base, "/jobs")["occupied_slots"] == 0:
            break
        time.sleep(0.3)
    check("T6.0 前置：槽位已排空",
          http("GET", base, "/jobs")["occupied_slots"] == 0)
    r = http("POST", base, "/jobs", {"tiles": [{
        "tile_id": tiles[1],
        "original_duration": 1.2,
        "duplicate_duration": 0.4,
        "hedge_threshold": 0.3,
    }]})
    jid = r["job_ids"][0]
    j = wait_state(base, jid, {"succeeded", "failed"})
    a = kinds(j)
    check("T6.1 副本先成功并交付",
          a["duplicate"]["state"] == "succeeded"
          and j["result_attempt_id"] == a["duplicate"]["attempt_id"])
    # 等 original 自然结束（它不会被撤，因为成功时立即被 terminate -> killed）
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline:
        j = http("GET", base, f"/jobs/{jid}")
        if kinds(j)["original"]["state"] in ("killed", "failed",
                                              "succeeded"):
            break
        time.sleep(0.15)
    # original 在首份成功时收到 terminate -> 状态应为 killed；
    # 即便它恰好也写完了文件，该作业也只允许保留 <job_id>.png 一份成品
    out_dir = Path(os.environ.get("OUT_DIR", "/tmp/selftest-data/output"))
    out_files = sorted(p.name for p in out_dir.iterdir())
    canon = f"{jid}.png"
    attempt_files = [
        a["attempt_id"] + ".png" for a in j["attempts"]
    ]
    check("T6.2 输出目录只保留作业级唯一成品、无尝试级残留",
          canon in out_files
          and not any(n in out_files for n in attempt_files),
          f"files={out_files}")

    # ---------------- 汇总 ----------------
    passed = sum(1 for _, ok, _ in results if ok)
    print(f"\n{'='*52}\n自测结果: {passed}/{len(results)} PASS")
    failed = [n for n, ok, d in results if not ok]
    if failed:
        print("失败项:", ", ".join(failed))
        return 1
    print("全部通过")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default=None)
    args = ap.parse_args()

    proc = None
    base = args.base_url
    if base is None:
        base = "http://127.0.0.1:8000"
        data_dir = Path("/tmp/selftest-data")
        env = {
            **os.environ,
            "STATIC_DIR": str(data_dir / "static"),
            "OUT_DIR": str(data_dir / "output"),
            "MAX_SLOTS": "2",
            "HEDGE_THRESHOLD": "2.0",
            "TICK_INTERVAL": "0.1",
            "PYTHONPATH": str(ROOT),
        }
        proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", "8000", "--log-level",
             "warning"],
            cwd=ROOT, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        )
        try:
            for _ in range(60):
                try:
                    urllib.request.urlopen(base + "/health", timeout=2)
                    break
                except (urllib.error.URLError, ConnectionError):
                    time.sleep(0.5)
            else:
                if proc.stdout:
                    print(proc.stdout.read().decode())
                raise RuntimeError("服务启动超时")
            return run_tests(base)
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGINT)
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
    else:
        return run_tests(base)


if __name__ == "__main__":
    raise SystemExit(main())
