FROM ghcr.io/astral-sh/uv:0.9.28@sha256:59240a65d6b57e6c507429b45f01b8f2c7c0bbeee0fb697c41a39c6a8e3a4cfb AS uv_bin

FROM python:3.14-slim@sha256:f57c4c23b985d95deea5bc5249e2f9c8a512b4cc9d5d3fd31900cbd2f5f0a604 AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src:/app

WORKDIR /app

RUN groupadd --gid 10001 voiceguard \
    && useradd --uid 10001 --gid 10001 --create-home --shell /bin/bash voiceguard \
    && chown voiceguard:voiceguard /app

COPY requirements/runtime.lock ./requirements/runtime.lock
RUN --mount=type=bind,from=uv_bin,source=/uv,target=/usr/local/bin/uv \
    --mount=type=cache,target=/root/.cache/uv \
    uv pip install --system --require-hashes -r requirements/runtime.lock

COPY --chown=voiceguard:voiceguard pyproject.toml alembic.ini ./
COPY --chown=voiceguard:voiceguard migrations ./migrations
COPY --chown=voiceguard:voiceguard policies ./policies
COPY --chown=voiceguard:voiceguard data ./data
COPY --chown=voiceguard:voiceguard scripts ./scripts
COPY --chown=voiceguard:voiceguard src ./src

USER voiceguard

EXPOSE 8000

CMD ["uvicorn", "voiceguard.main:app", "--host", "0.0.0.0", "--port", "8000"]

FROM runtime AS dev

USER root
COPY requirements/dev.lock ./requirements/dev.lock
RUN --mount=type=bind,from=uv_bin,source=/uv,target=/usr/local/bin/uv \
    --mount=type=cache,target=/root/.cache/uv \
    uv pip install --system --require-hashes -r requirements/dev.lock
COPY --chown=voiceguard:voiceguard tests ./tests
COPY --chown=voiceguard:voiceguard benchmarks ./benchmarks

USER voiceguard
