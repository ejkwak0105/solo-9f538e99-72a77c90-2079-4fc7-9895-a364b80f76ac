# 地图瓦片缩略图出图服务（对冲调度 + 成品配额留存）

地图发版前需要看整批瓦片的预览图。一个慢任务会拖住出图，本服务用
**FastAPI + 固定数量子进程槽位（默认 2 个）+ Pillow** 实现对冲（hedging）调度：
每个瓦片先跑原任务，满足条件时最多加跑一次副本，谁先出图就交付谁。

在此之上，服务还实现**成品留存配额**：本次运行可设置成品字节上限，配额按
已入库 PNG 的实际字节数计算；空间不足时先回收入库最早的可回收成品，
腾不够则拒绝入库。在 `/docs` 即可提交任务、下载成品并区分成品可用性。

## 调度规则

| # | 规则 | 实现位置 |
|---|------|----------|
| 1 | 固定 2 个子进程槽，**进程实际退出（reap 到 returncode）后槽位才释放**；终止中的进程仍占槽 | `manager.py` `_reap` / `_occupied_slots` |
| 2 | 原任务运行**超过该作业设定的对冲阈值仍未出图**、**有空槽**、且**没有排队等待的原任务**时，才加跑一次副本（每块最多一次） | `manager.py` `_plan_duplicate_launches` |
| 3 | 同一块瓦片**只交付首份成功成品**，落盘为作业级唯一文件 `<job_id>.png`，并终止同块其余在跑进程 | `manager.py` `_handle_attempt_success` |
| 4 | **所有已启动的尝试都结束仍无成品**才判定作业失败；原任务在阈值前就失败则不会加跑副本 | `manager.py` `_mark_terminal_jobs` |
| 5 | 有新瓦片排队等槽时，**撤掉“原进程仍在运行”的副本**让位（只撤副本，不撤原任务） | `manager.py` `_plan_preemption` |

## 成品配额 / 留存规则

环境变量 `STORAGE_QUOTA_BYTES` 设定本次运行的成品留存上限（空或 `0` 不限；
支持 `K/M/G/T` 后缀，1024 进制，如 `1M`）。配额**按已入库 PNG 的实际字节数**
计算，所有判断与变更都在调度器同一把 `asyncio.Lock` 内一次性生效：

| # | 规则 | 实现位置 |
|---|------|----------|
| Q1 | 空间不足时，先回收**入库最早的可回收成品**，逐份回收直到新成品放得下（FIFO） | `manager.py` `_plan_ingestion` |
| Q2 | **每个瓦片最近入库的一份成品永久保留**，不作为回收候选 | `manager.py` `_latest_artifact_ids` |
| Q3 | **同一瓦片的新图入库时，上一份自动失去“最新”身份**、可与本次入库一并回收（仍受下载占用保护） | `manager.py` `_plan_ingestion` |
| Q4 | **正在下载的成品仍计入配额，且在该笔下载传完或客户端断开前不可回收**（引用计数，支持并发多笔） | `manager.py` `begin/end_download` |
| Q5 | 慢下载在锁外分块传输，**不阻塞其他下载，也不阻塞放得下的新图入库** | `main.py` `TrackedFileResponse` |
| Q6 | **入库与回收在同一事务内生效**：先尝试回收、全部成功后才原子改名新成品；任一系统调用失败则整笔放弃，旧成品原样保留 | `manager.py` `_apply_ingestion` |
| Q7 | 回收后仍腾不够 → **拒绝入库**：作业置 `space_insufficient`，本次新图删除，**原有成品照常下载** | `manager.py` `_reject_ingestion` |

成品可用性在作业查询中三态可区分：`downloadable`（可下载）、
`recycled`（已回收，下载返回 `410 Gone`）、`space_insufficient`
（空间不足未入库，下载返回 `409 Conflict`）。

调度在单一 asyncio 循环、每 100ms 一个 tick 内完成；所有状态变更在
`asyncio.Lock` 保护下进行，子进程创建/信号发送放在锁外。

## 目录结构

```
app/
  tiles.py    # 内置 3x3 地图图块（Pillow 生成 256x256 PNG）
  worker.py   # 子进程入口：sleep 模拟耗时 + Pillow 生成 64x64 缩略图
  manager.py  # 槽位 / 对冲 / 让位 / 首份交付 的调度核心
  main.py     # FastAPI 路由与 /docs
scripts/
  selftest.py # 端到端自测（标准库，自动拉起 uvicorn）
Dockerfile, docker-compose.yml, requirements.txt
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
```

环境变量（compose 中可改）：

| 变量 | 默认 | 说明 |
|------|------|------|
| `MAX_SLOTS` | 2 | 子进程槽位数 |
| `HEDGE_THRESHOLD` | 2.0 | 默认对冲阈值（秒），提交时可按瓦片覆盖 |
| `TICK_INTERVAL` | 0.1 | 调度 tick 间隔（秒） |
| `STORAGE_QUOTA_BYTES` | 0（不限） | 成品留存上限（字节），按已入库 PNG 实际字节计；支持 `K/M/G` 后缀 |
| `STATIC_DIR` / `OUT_DIR` | /data/static、/data/output | 内置图块与成品目录（compose 卷） |

## API（/docs 可直接操作）

- `GET  /tiles` — 内置图块 ID 列表（tile-0-0 … tile-2-2）
- `GET  /tiles/{tile_id}` — 查看原图
- `POST /jobs` — **提交一批瓦片**，每块可分别设置原任务/副本耗时、模拟失败、对冲阈值
- `GET  /jobs` — 全部作业与每次尝试（original/duplicate）的状态、退出码、耗时、终止原因；
  每个作业含 `availability`（downloadable/recycled/space_insufficient/none）与 `artifact` 档案，
  并附 `storage` 配额摘要
- `GET  /jobs/{job_id}` — 单作业详情（含成品可用性与档案）
- `GET  /jobs/{job_id}/thumbnail` — **下载成品**；支持 `chunk_delay`（秒，块间延迟，制造慢下载，测试用）
  - 可下载 → `200`；空间不足未入库 → `409`；已回收/文件丢失 → `410`；作业不存在 → `404`
- `GET  /storage` — 配额、已用/下载占用/可回收字节，以及全部成品档案（含已回收、被拒留痕）
- `GET  /health`

提交示例：

```bash
curl -X POST http://localhost:8000/jobs -H 'Content-Type: application/json' -d '{
  "tiles": [
    {"tile_id": "tile-0-0", "original_duration": 5, "original_fail": true,
     "duplicate_duration": 1, "hedge_threshold": 2},
    {"tile_id": "tile-1-0", "original_duration": 0.5}
  ]
}'
```

尝试状态：`running / stopping / succeeded / failed / killed`；
作业状态：`pending / running / succeeded / failed / space_insufficient`。
其中 `succeeded` 表示作业成功出图（即便其成品事后被回收，作业状态仍为
`succeeded`，可用性看 `availability`）；`space_insufficient` 表示 worker 已出图、
但因配额不足被拒绝入库。

## 本地自测（无 Docker 时）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python scripts/selftest.py
```

脚本会自动拉起两个本地实例：主实例（端口 8000，不限配额）跑对冲调度
T1–T6；配额实例（端口 8001，`STORAGE_QUOTA_BYTES=10000`）跑留存 T7–T9，
其中 T8 用 `chunk_delay` 制造真实慢下载，验证占用保护与断连释放。

## 设计说明 / 边界行为

- worker 先 sleep 模拟处理、再用 Pillow 出图；`--fail` 时以退出码 2 结束且不写文件。
- 成品先写临时文件再 `os.replace` 原子改名；首份成功后，其他尝试即便也写了文件也会被清理。
- 被终止的进程进入 `stopping`，**只有 reap 到实际退出才变为 `killed` 并释放槽位**。
- 若一个 tick 内同时存在排队作业和可撤副本：先让位、再启动排队原任务、最后才评估副本，
  因此队列非空时永远不会启动新副本。
- 配额只统计**在库（available）成品的实际字节**；回收/被拒档案保留记账信息但不计入已用。
- 下载用引用计数占用：`begin_download` 在锁内登记后，文件分块传输完全在锁外进行，
  慢下载不影响其他作业；响应在 `finally` 中 `end_download`，传完或客户端断开都会释放。
- 入库事务先 `unlink` 回收目标、再 `os.replace` 新成品：任一步失败都在提交前，
  档案状态不变、本次新图被清理（极端情况下若回收已删而改名失败，按拒绝处理，旧档案保持一致）。
- 配额小于单个成品时所有入库都会被拒，目录中不残留任何成品文件。
