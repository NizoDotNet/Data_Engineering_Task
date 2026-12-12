FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY migrations ./migrations
COPY scripts ./scripts
COPY src ./src

# One image, several roles: the command is chosen per service in docker-compose.yml.
CMD ["python", "-m", "pipeline.consumer"]
