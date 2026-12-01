"""缩略图 worker：以独立子进程方式运行。

用法:
    python -m app.worker --tile-id tile-0-0 --attempt-id <uuid> \
        --static-dir /data/static --out-dir /data/output \
        --duration 3.0 [--fail]

行为:
  * --duration: 模拟处理耗时（秒），先干活（sleep）再出图，便于编排超时/让位场景；
  * --fail:     模拟处理失败，sleep 结束后以非零码退出，不写成品；
  * 成功时把 64x64 PNG 写到 <out-dir>/<attempt-id>.png，并在 stdout 打印输出路径。
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

THUMBNAIL_SIZE = (64, 64)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Tile thumbnail worker")
    parser.add_argument("--tile-id", required=True)
    parser.add_argument("--attempt-id", required=True)
    parser.add_argument("--static-dir", required=True)
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--duration", type=float, default=1.0)
    parser.add_argument("--fail", action="store_true",
                        help="simulate a processing failure after the duration")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    # 可被 SIGTERM 立即结束（默认行为即可），sleep 分小段以便较快响应终止信号
    remaining = max(0.0, args.duration)
    while remaining > 0:
        step = min(0.1, remaining)
        time.sleep(step)
        remaining -= step

    if args.fail:
        print(f"[worker] tile={args.tile_id} attempt={args.attempt_id} "
              f"simulated failure", flush=True)
        return 2

    static_dir = Path(args.static_dir)
    out_dir = Path(args.out_dir)
    src = static_dir / f"{args.tile_id}.png"
    if not src.exists():
        print(f"[worker] source tile not found: {src}", file=sys.stderr,
              flush=True)
        return 3

    # 先写临时文件再原子改名，避免调度器读到半成品
    out_dir.mkdir(parents=True, exist_ok=True)
    final_path = out_dir / f"{args.attempt_id}.png"
    tmp_path = out_dir / f".{args.attempt_id}.png.tmp"

    from PIL import Image

    with Image.open(src) as img:
        img.convert("RGB").resize(THUMBNAIL_SIZE, Image.LANCZOS).save(
            tmp_path, format="PNG")
    os.replace(tmp_path, final_path)

    print(f"[worker] tile={args.tile_id} attempt={args.attempt_id} "
          f"output={final_path}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
