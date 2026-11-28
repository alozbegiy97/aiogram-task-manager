FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
WORKDIR /app

COPY pyproject.toml .
COPY app ./app
COPY migrations ./migrations
COPY alembic.ini .
RUN python -m pip install --no-cache-dir . \
    && useradd --no-create-home --uid 10001 bot

USER bot
CMD ["python", "-m", "app"]
