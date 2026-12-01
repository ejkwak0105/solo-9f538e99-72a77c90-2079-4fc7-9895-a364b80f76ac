FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    STATIC_DIR=/data/static \
    OUT_DIR=/data/output \
    MAX_SLOTS=2 \
    HEDGE_THRESHOLD=2.0 \
    TICK_INTERVAL=0.1 \
    STORAGE_QUOTA_BYTES=0

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY app /app/app

# 启动时即生成内置地图图块到挂载卷
RUN python -c "from app.tiles import generate_builtin_tiles; from pathlib import Path; generate_builtin_tiles(Path('/data/static'))"

RUN mkdir -p /data/output
VOLUME ["/data/static", "/data/output"]

EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
