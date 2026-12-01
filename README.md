# 地图瓦片缩略图出图服务（对冲调度）

地图发版前需要看整批瓦片的预览图。一个慢任务会拖住出图，本服务用
**FastAPI + 固定数量子进程槽位（默认 2 个）+ Pillow** 实现对冲（hedging）调度：
每个瓦片先跑原任务，满足条件时最多加跑一次副本，谁先出图就交付谁。

## 调度规则

| # | 规则 | 实现位置 |
|---|------|----------|
| 1 | 固定 2 个子进程槽，**进程实际退出（reap 到 returncode）后槽位才释放**；终止中的进程仍占槽 | `manager.py` `_reap` / `_occupied_slots` |
| 2 | 原任务运行**超过该作业设定的对冲阈值仍未出图**、**有空槽**、且**没有排队等待的原任务**时，才加跑一次副本（每块最多一次） | `manager.py` `_plan_duplicate_launches` |
| 3 | 同一块瓦片**只交付首份成功成品**，落盘为作业级唯一文件 `<job_id>.png`，并终止同块其余在跑进程 | `manager.py` `_deliver_first_success` |
| 4 | **所有已启动的尝试都结束仍无成品**才判定作业失败；原任务在阈值前就失败则不会加跑副本 | `manager.py` `_mark_terminal_jobs` |
| 5 | 有新瓦片排队等槽时，**撤掉“原进程仍在运行”的副本**让位（只撤副本，不撤原任务） | `manager.py` `_plan_preemption` |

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
| `STATIC_DIR` / `OUT_DIR` | /data/static、/data/output | 内置图块与成品目录（compose 卷） |

## API（/docs 可直接操作）

- `GET  /tiles` — 内置图块 ID 列表（tile-0-0 … tile-2-2）
- `GET  /tiles/{tile_id}` — 查看原图
- `POST /jobs` — **提交一批瓦片**，每块可分别设置原任务/副本耗时、模拟失败、对冲阈值
- `GET  /jobs` — 全部作业与每次尝试（original/duplicate）的状态、退出码、耗时、终止原因
- `GET  /jobs/{job_id}` — 单作业详情
- `GET  /jobs/{job_id}/thumbnail` — **下载成品**（仅 succeeded 可下载）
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
作业状态：`pending / running / succeeded / failed`。

## 本地自测（无 Docker 时）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python scripts/selftest.py
```

## 设计说明 / 边界行为

- worker 先 sleep 模拟处理、再用 Pillow 出图；`--fail` 时以退出码 2 结束且不写文件。
- 成品先写临时文件再 `os.replace` 原子改名；首份成功后，其他尝试即便也写了文件也会被清理。
- 被终止的进程进入 `stopping`，**只有 reap 到实际退出才变为 `killed` 并释放槽位**。
- 若一个 tick 内同时存在排队作业和可撤副本：先让位、再启动排队原任务、最后才评估副本，
  因此队列非空时永远不会启动新副本。
