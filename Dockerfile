FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    WORKSPACE_ROOT=/data/workspace \
    HOST=0.0.0.0 \
    PORTS=8080,8000,3000,5000

WORKDIR /app

# Standard-library only: no pip dependencies, builds offline-friendly.
COPY run.py /app/run.py
COPY streamedit /app/streamedit
COPY web /app/web

RUN mkdir -p /data/workspace && chmod 0777 /data/workspace

EXPOSE 8080 8000 3000 5000

HEALTHCHECK --interval=10s --timeout=3s --start-period=3s --retries=5 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=2)"

CMD ["python", "/app/run.py"]
