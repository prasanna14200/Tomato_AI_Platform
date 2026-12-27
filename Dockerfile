FROM python:3.11-slim@sha256:460ebf263e489b10d56154d7e3f4380623a3dbbb28c1c71d49a0a9766864801d

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_CONSTRAINT=/app/container-constraints.txt
WORKDIR /app
RUN groupadd --system tomato && useradd --system --gid tomato --home-dir /app tomato
COPY pyproject.toml ./
COPY container-constraints.txt ./
COPY agents ./agents
COPY services ./services
COPY shared ./shared
COPY scripts ./scripts
COPY web ./web
RUN pip install --no-cache-dir -c container-constraints.txt . && chown -R tomato:tomato /app
USER tomato
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=3s --start-period=15s --retries=3 CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health/ready', timeout=2)"
CMD ["uvicorn", "services.gateway.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", "--timeout-graceful-shutdown", "30"]
