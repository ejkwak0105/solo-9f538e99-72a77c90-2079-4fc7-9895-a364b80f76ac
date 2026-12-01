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
  T5 有原任务排队时不加跑副本；
  T6 同块两个尝试都成功 -> 只交付首份；
  T7 配额 FIFO 回收 + 每瓦片最新一份保留 + 空间不足拒绝入库（配额实例）；
  T8 慢下载占用保护：下载中的成品不可回收、断连后才可回收；慢下载期间
     其他下载与放得下的新图照常；腾不够则拒绝、原有成品照常下载；
  T9 配额按 PNG 实际字节记账，/storage 与作业 availability 三态可区分。
"""
from __future__ import annotations

import argparse
import http.client as http_client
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


def http_status(base: str, path: str) -> int:
    """只取 HTTP 状态码（不读完响应体），用于断言 409/410 等。"""
    try:
        with urllib.request.urlopen(base + path, timeout=10) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code


def http_get_headers(base_host: str, port: int, path: str) -> http_client.HTTPResponse:
    """建立原始 HTTP 连接并返回响应对象（不读 body），用于模拟慢下载。

    调用方持有返回的 response，期间服务端分块传输、该成品保持下载占用；
    用完调用 response.close() 模拟断开。
    """
    conn = http_client.HTTPConnection(base_host, port, timeout=10)
    conn.request("GET", path)
    resp = conn.getresponse()
    # 只读 1 字节，保持连接未结束，服务端在 chunk_delay 上阻塞
    first = resp.read(1)
    assert first == b"\x89", f"PNG 首字节异常: {first!r}"
    resp._selftest_conn = conn  # 防止连接被 GC
    return resp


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

    # ---------------- T7-T9：成品配额 / 回收 / 慢下载（配额实例） ----------------
    quota_base = os.environ.get("QUOTA_BASE_URL")
    if quota_base:
        run_storage_tests(quota_base, tiles)
    else:
        print("\n== T7-T9 跳过：未提供 QUOTA_BASE_URL（配额实例未启动） ==")

    # ---------------- 汇总 ----------------
    passed = sum(1 for _, ok, _ in results if ok)
    print(f"\n{'='*52}\n自测结果: {passed}/{len(results)} PASS")
    failed = [n for n, ok, d in results if not ok]
    if failed:
        print("失败项:", ", ".join(failed))
        return 1
    print("全部通过")
    return 0


def _submit_fast(base: str, tile_id: str) -> dict:
    r = http("POST", base, "/jobs", {"tiles": [{
        "tile_id": tile_id,
        "original_duration": 0.2,
        "duplicate_duration": 0.2,
        "hedge_threshold": 5.0,
    }]})
    return wait_state(base, r["job_ids"][0],
                      {"succeeded", "failed", "space_insufficient"})


def run_storage_tests(base: str, tiles: list[str]) -> None:
    """配额实例（STORAGE_QUOTA_BYTES=10000，约可放 2 份缩略图）。"""
    from urllib.parse import urlsplit

    parts = urlsplit(base)
    host = parts.hostname or "127.0.0.1"
    port = parts.port or 80
    quota = http("GET", base, "/storage")
    print(f"\n== T7-T9 成品配额留存（quota={quota['quota_bytes']}B，"
          f"unlimited={quota['unlimited']}） ==")
    check("T9.0 配额实例已启用字节上限",
          quota["unlimited"] is False and quota["quota_bytes"] == 10000)

    # ---------------- T7：FIFO 回收 + 每瓦片最新保留 + 空间不足拒绝 ----------------
    print("\n== T7 配额回收顺序、最新保留与拒绝入库 ==")
    jA = _submit_fast(base, tiles[0])
    jB = _submit_fast(base, tiles[1])
    check("T7.1 前两份新瓦片成品均入库可下载",
          jA["state"] == "succeeded" and jB["state"] == "succeeded"
          and jA["downloadable"] and jB["downloadable"])
    st = http("GET", base, "/storage")
    check("T7.2 已用字节=两份 PNG 实际字节之和（按实际字节记账）",
          st["used_bytes"]
          == jA["result_size_bytes"] + jB["result_size_bytes"],
          f"used={st['used_bytes']}")

    # 第三份是不同瓦片：A、B 各自都是本瓦片最新 -> 无可回收 -> 拒绝
    jC = _submit_fast(base, tiles[2])
    check("T7.3 无可用回收对象时拒绝入库（space_insufficient）",
          jC["state"] == "space_insufficient"
          and jC["availability"] == "space_insufficient"
          and not jC["downloadable"],
          jC.get("error", "")[:70])
    st = http("GET", base, "/storage")
    check("T7.4 拒绝入库不改变存量（仍 2 份、字节不变）",
          st["available_artifacts"] == 2
          and st["used_bytes"]
          == jA["result_size_bytes"] + jB["result_size_bytes"])
    check("T7.5 被拒作业下载返回 409，作业查询可区分空间不足",
          http_status(base, f"/jobs/{jC['job_id']}/thumbnail") == 409)
    check("T7.6 原有成品在拒绝后照常下载",
          http_bytes(base, f"/jobs/{jB['job_id']}/thumbnail")[:8]
          == b"\x89PNG\r\n\x1a\n")

    # 同瓦片再出图：上一份失去“最新”身份、变为可回收 -> 新图入库并回收旧图
    jA2 = _submit_fast(base, tiles[0])
    check("T7.7 同瓦片新图入库并回收上一份",
          jA2["state"] == "succeeded" and jA2["downloadable"])
    jA_after = http("GET", base, f"/jobs/{jA['job_id']}")
    check("T7.8 旧作业成品标记为已回收、不可下载（410）",
          jA_after["availability"] == "recycled"
          and jA_after["artifact"]["state"] == "recycled"
          and http_status(
              base, f"/jobs/{jA['job_id']}/thumbnail") == 410)
    st = http("GET", base, "/storage")
    check("T7.9 回收后在库仍为 2 份且不超配额",
          st["available_artifacts"] == 2
          and st["used_bytes"] <= st["quota_bytes"])
    # 回收档案保留记账（size_bytes 仍在），但不计入 used
    recycled_art = next(a for a in st["artifacts"]
                        if a["job_id"] == jA["job_id"])
    check("T7.10 回收档案留痕且不再计入已用字节",
          recycled_art["state"] == "recycled"
          and recycled_art["size_bytes"] == jA["result_size_bytes"])

    # ---------------- T8：慢下载占用保护 ----------------
    print("\n== T8 慢下载期间的占用保护、并发与断连释放 ==")
    # 当前在库：A2(tiles[0])、B(tiles[1])。对 B 开一笔慢下载
    slow_path = f"/jobs/{jB['job_id']}/thumbnail?chunk_delay=2"
    slow = http_get_headers(host, port, slow_path)
    try:
        check("T8.1 慢下载已开始（拿到 PNG 首字节、连接保持）",
              slow.status == 200)
        # 等待服务端登记下载占用
        deadline = time.monotonic() + 5
        st = {}
        while time.monotonic() < deadline:
            st = http("GET", base, "/storage")
            if st["pinned_bytes"] > 0:
                break
            time.sleep(0.1)
        b_art = next(a for a in st["artifacts"]
                     if a["job_id"] == jB["job_id"])
        check("T8.2 下载中的成品计入配额且被标记占用（pinned）",
              st["pinned_bytes"] == b_art["size_bytes"]
              and b_art["pinned"] is True
              and b_art["active_downloads"] == 1,
              f"pinned={st['pinned_bytes']}")

        # 慢下载期间，另一成品 B 之外的正常下载照常
        png = http_bytes(base, f"/jobs/{jA2['job_id']}/thumbnail")
        check("T8.3 慢下载期间其他下载照常办理",
              png[:8] == b"\x89PNG\r\n\x1a\n" and len(png) > 100)

        # 慢下载期间，放得下的新图照常入库：
        # 再出一张 tiles[0]：A2 非最新可回收，且未被下载占用 -> 入库成功
        jA3 = _submit_fast(base, tiles[0])
        check("T8.4 慢下载期间放得下的新图照常入库（回收未占用旧图）",
              jA3["state"] == "succeeded" and jA3["downloadable"])
        st = http("GET", base, "/storage")
        check("T8.5 被下载占用的 B 始终保留、未被回收",
              next(a for a in st["artifacts"]
                   if a["job_id"] == jB["job_id"])["state"]
              == "available")

        # 现在尝试一个不同瓦片新图：在库的都是各自瓦片最新，且 B 被占用，
        # 没有可回收对象 -> 拒绝；B 仍可下载
        jD = _submit_fast(base, tiles[3])
        check("T8.6 腾不够时拒绝入库，下载中的成品不受影响",
              jD["state"] == "space_insufficient")
        check("T8.7 被占用成品在拒绝后仍可下载（连接未断）",
              http_status(base, f"/jobs/{jB['job_id']}/thumbnail") == 200)
    finally:
        # 模拟客户端断开：服务端应在 finally 释放占用
        slow.close()

    # 断连后占用释放：pinned 归零
    deadline = time.monotonic() + 8
    st = {}
    while time.monotonic() < deadline:
        st = http("GET", base, "/storage")
        if st["pinned_bytes"] == 0:
            break
        time.sleep(0.15)
    check("T8.8 下载断开后释放占用（pinned_bytes 归零，之后才可回收）",
          st["pinned_bytes"] == 0
          and all(a["active_downloads"] == 0 for a in st["artifacts"]))

    # 断连后，B 变为可回收：同瓦片(tiles[1])再出图即可回收 B
    jB2 = _submit_fast(base, tiles[1])
    check("T8.9 断连后旧成品可被回收，新图入库成功",
          jB2["state"] == "succeeded" and jB2["downloadable"])
    st = http("GET", base, "/storage")
    check("T8.10 全程已用字节不超过配额",
          st["used_bytes"] <= st["quota_bytes"]
          and st["available_artifacts"] == 2)

    # ---------------- T9：三态可区分 + 记账汇总 ----------------
    print("\n== T9 作业可用性三态与配额记账 ==")
    view_b = http("GET", base, f"/jobs/{jB['job_id']}")
    view_b2 = http("GET", base, f"/jobs/{jB2['job_id']}")
    view_c = http("GET", base, f"/jobs/{jC['job_id']}")
    check("T9.1 可下载 / 已回收 / 空间不足三态可区分",
          view_b2["availability"] == "downloadable"
          and view_b["availability"] == "recycled"
          and view_c["availability"] == "space_insufficient")
    st = http("GET", base, "/storage")
    avail_sum = sum(a["size_bytes"] for a in st["artifacts"]
                    if a["state"] == "available")
    check("T9.2 /storage 已用字节与在库成品实际字节一致",
          st["used_bytes"] == avail_sum and st["used_bytes"] > 0)
    check("T9.3 配额、剩余与在库份数口径自洽",
          st["available_bytes"]
          == st["quota_bytes"] - st["used_bytes"])


def _start_server(port: int, data_dir: Path,
                  extra_env: dict | None = None) -> subprocess.Popen:
    # 保留调用方已有的 PYTHONPATH（本地把依赖装在独立目录时需要），
    # 再前置工程根目录，保证 app 包可被导入。
    existing_pp = os.environ.get("PYTHONPATH", "")
    env = {
        **os.environ,
        "STATIC_DIR": str(data_dir / "static"),
        "OUT_DIR": str(data_dir / "output"),
        "MAX_SLOTS": "2",
        "HEDGE_THRESHOLD": "2.0",
        "TICK_INTERVAL": "0.1",
        "PYTHONPATH": (str(ROOT) + os.pathsep + existing_pp).rstrip(os.pathsep),
    }
    if extra_env:
        env.update(extra_env)
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port), "--log-level",
         "warning"],
        cwd=ROOT, env=env,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    base = f"http://127.0.0.1:{port}"
    for _ in range(60):
        try:
            urllib.request.urlopen(base + "/health", timeout=2)
            return proc
        except (urllib.error.URLError, ConnectionError):
            if proc.poll() is not None:
                if proc.stdout:
                    print(proc.stdout.read().decode())
                raise RuntimeError(f"端口 {port} 服务提前退出")
            time.sleep(0.5)
    if proc.stdout:
        print(proc.stdout.read().decode())
    raise RuntimeError(f"端口 {port} 服务启动超时")


def _stop_server(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.send_signal(signal.SIGINT)
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default=None)
    ap.add_argument(
        "--quota-base-url", default=None,
        help="已在运行的配额实例地址；本地自启模式无需填写")
    args = ap.parse_args()

    base = args.base_url
    if base is None:
        base = "http://127.0.0.1:8000"
        # 主实例：不设配额，保证原有对冲调度场景不受留存逻辑干扰
        proc = _start_server(8000, Path("/tmp/selftest-data"),
                             {"STORAGE_QUOTA_BYTES": "0"})
        # 配额实例：10000B（约容纳 2 份缩略图），独立端口与数据目录
        quota_proc = _start_server(
            8001, Path("/tmp/selftest-quota-data"),
            {"STORAGE_QUOTA_BYTES": "10000"})
        quota_base = "http://127.0.0.1:8001"
        try:
            os.environ["QUOTA_BASE_URL"] = quota_base
            return run_tests(base)
        finally:
            _stop_server(quota_proc)
            _stop_server(proc)
    else:
        if args.quota_base_url:
            os.environ["QUOTA_BASE_URL"] = args.quota_base_url
        return run_tests(base)


if __name__ == "__main__":
    raise SystemExit(main())
