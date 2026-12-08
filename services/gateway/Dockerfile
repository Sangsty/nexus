FROM python:3.12-slim AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /srv

COPY pyproject.toml .
RUN pip install --upgrade pip && pip install .

COPY app ./app
COPY migrations ./migrations
COPY alembic.ini .

RUN useradd --create-home --uid 10001 nexus
USER nexus

EXPOSE 8000
# Override CMD with `python -m app.relay` for the outbox relay deployment.
# --timeout-graceful-shutdown: uvicorn waits for open connections on SIGTERM, and a Server-Sent Events
# stream never ends on its own. Without this, `docker compose restart gateway` hangs until Docker's
# 10 s SIGKILL; with it, open streams are cut after 5 s and the dashboard reconnects (Last-Event-ID).
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--timeout-graceful-shutdown", "5"]
