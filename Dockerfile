FROM python:3.14-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src:/app

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    ffmpeg \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --shell /bin/bash voiceguard

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pyproject.toml alembic.ini ./
COPY migrations ./migrations
COPY policies ./policies
COPY datasets ./datasets
COPY data ./data
COPY scripts ./scripts
COPY src ./src

RUN chown -R voiceguard:voiceguard /app
USER voiceguard

EXPOSE 8000

CMD ["uvicorn", "voiceguard.main:app", "--host", "0.0.0.0", "--port", "8000"]
