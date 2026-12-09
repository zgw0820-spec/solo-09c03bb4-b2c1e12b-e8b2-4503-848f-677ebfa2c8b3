FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    WAVE_DATA=/data/sample.bin \
    WAVE_CHUNK_SIZE=65536 \
    WAVE_OPT_CHUNK_SIZE=2097152 \
    WAVE_OPTIMIZATION_ENABLED=0 \
    WAVE_INTERLEAVE_DELAY=0.05

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY web ./web
COPY scripts ./scripts

# 只读录波样例：构建时生成并置为 0444
RUN python scripts/make_sample.py --out /data/sample.bin --size 4194304

EXPOSE 8000

# 单 worker：所有请求共用同一进程、同一录波句柄
CMD ["uvicorn", "app.server:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
