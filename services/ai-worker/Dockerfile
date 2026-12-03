FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /srv

COPY pyproject.toml .
# Install dependencies first (cached layer), then the code.
RUN pip install --upgrade pip && mkdir worker && touch worker/__init__.py && pip install . && rm -rf worker
COPY worker ./worker
RUN pip install --no-deps .

RUN useradd --create-home --uid 10001 nexus
USER nexus

EXPOSE 9101
CMD ["python", "-m", "worker.main"]
