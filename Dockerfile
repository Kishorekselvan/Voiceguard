FROM python:3.14-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src:/app

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pyproject.toml alembic.ini ./
COPY migrations ./migrations
COPY policies ./policies
COPY datasets ./datasets
COPY data ./data
COPY scripts ./scripts
COPY src ./src

EXPOSE 8000

CMD ["uvicorn", "voiceguard.main:app", "--host", "0.0.0.0", "--port", "8000"]
