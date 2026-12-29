FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Install package + deps from pyproject.toml (rebuild image when either changes).
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir .

RUN useradd --create-home --uid 10001 appuser
USER appuser

# Overridden per service in docker-compose.yml (finnhub-producer | finnhub-postgres-consumer).
CMD ["finnhub-producer"]