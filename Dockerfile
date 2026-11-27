FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    DB_PATH=/data/numa.db \
    TOPOLOGY_SOURCE=file \
    TOPOLOGY_FILE=/app/topology/topology.json

WORKDIR /app

# Install dependencies first for better layer caching.
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Copy the application, shipped topology and the stdlib-only demo client.
COPY app ./app
COPY topology ./topology
COPY demo ./demo

# Run as an unprivileged user; /data is the SQLite volume mount point.
RUN mkdir -p /data && useradd --create-home --uid 10001 appuser \
    && chown -R appuser:appuser /data /app
USER appuser

VOLUME ["/data"]
EXPOSE 8000

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=5 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2).status == 200 else 1)"

# Single uvicorn worker: the in-process serialization lock is what makes the
# reserve/plan/commit critical section atomic. The SQLite occupied_cores
# primary key still guarantees no double booking across processes.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
