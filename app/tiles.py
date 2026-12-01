"""内置地图图块。

首次导入时在静态目录下生成一组 256x256 的 PNG 地图图块，
供 worker（Pillow）读取并生成缩略图。
"""
from __future__ import annotations

import math
from pathlib import Path

from PIL import Image, ImageDraw

# 内置 3x3 = 9 个图块，z/x/y 风格命名
GRID = 3
TILE_SIZE = 256

# 每个图块一个稳定的基调色
_PALETTE = [
    (76, 140, 92),    # 绿地
    (96, 158, 102),
    (122, 176, 110),
    (84, 132, 170),   # 水域
    (110, 150, 188),
    (196, 178, 120),  # 沙地
    (170, 150, 104),
    (130, 120, 96),
    (92, 110, 84),
]


def tile_id(x: int, y: int) -> str:
    return f"tile-{x}-{y}"


def all_tile_ids() -> list[str]:
    return [tile_id(x, y) for y in range(GRID) for x in range(GRID)]


def tile_path(static_dir: Path, t_id: str) -> Path:
    return static_dir / f"{t_id}.png"


def generate_builtin_tiles(static_dir: Path) -> None:
    """在 static_dir 生成内置图块（已存在则跳过）。"""
    static_dir.mkdir(parents=True, exist_ok=True)
    index = 0
    for y in range(GRID):
        for x in range(GRID):
            t_id = tile_id(x, y)
            path = tile_path(static_dir, t_id)
            if path.exists():
                index += 1
                continue
            base = _PALETTE[index % len(_PALETTE)]
            img = Image.new("RGB", (TILE_SIZE, TILE_SIZE), base)
            draw = ImageDraw.Draw(img)

            # 伪地形：由图块坐标派生的确定性“等高线”
            for r in range(0, TILE_SIZE, 14):
                shade = int(28 * math.sin((x + 1) * (r + 7) * 0.05)
                            + 20 * math.cos((y + 1) * (r + 3) * 0.07))
                color = tuple(max(0, min(255, c + shade)) for c in base)
                draw.ellipse(
                    (r - 40, r - 20, r + TILE_SIZE // 2, r + TILE_SIZE // 3),
                    outline=color,
                    width=2,
                )

            # 路网感的交叉线
            line_color = tuple(max(0, c - 55) for c in base)
            draw.line((0, TILE_SIZE // 2, TILE_SIZE, TILE_SIZE // 2),
                      fill=line_color, width=3)
            draw.line((TILE_SIZE // 2, 0, TILE_SIZE // 2, TILE_SIZE),
                      fill=line_color, width=3)

            # 边框与坐标标注
            draw.rectangle((0, 0, TILE_SIZE - 1, TILE_SIZE - 1),
                           outline=(20, 20, 20), width=4)
            draw.rectangle((6, 6, 92, 34), fill=(255, 255, 255))
            draw.text((12, 12), f"{x},{y}", fill=(20, 20, 20))

            img.save(path, format="PNG")
            index += 1
