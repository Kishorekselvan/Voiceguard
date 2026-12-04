FROM python:3.14-slim@sha256:f57c4c23b985d95deea5bc5249e2f9c8a512b4cc9d5d3fd31900cbd2f5f0a604 AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src:/app

WORKDIR /app

RUN groupadd --gid 10001 voiceguard \
    && useradd --uid 10001 --gid 10001 --create-home --shell /bin/bash voiceguard \
    && chown voiceguard:voiceguard /app

COPY requirements/runtime.lock ./requirements/runtime.lock
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install --require-hashes -r requirements/runtime.lock

COPY --chown=voiceguard:voiceguard pyproject.toml alembic.ini ./
COPY --chown=voiceguard:voiceguard migrations ./migrations
COPY --chown=voiceguard:voiceguard policies ./policies
COPY --chown=voiceguard:voiceguard data ./data
COPY --chown=voiceguard:voiceguard scripts ./scripts
COPY --chown=voiceguard:voiceguard src ./src

USER voiceguard

EXPOSE 8000

CMD ["uvicorn", "voiceguard.main:app", "--host", "0.0.0.0", "--port", "8000"]

FROM runtime AS stt

USER root
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt,sharing=locked \
    apt-get update && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/*
COPY requirements/stt.lock ./requirements/stt.lock
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install --require-hashes -r requirements/stt.lock

USER voiceguard

FROM runtime AS dev

USER root
COPY requirements/dev.lock ./requirements/dev.lock
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install --require-hashes -r requirements/dev.lock
COPY --chown=voiceguard:voiceguard tests ./tests
COPY --chown=voiceguard:voiceguard benchmarks ./benchmarks

USER voiceguard
