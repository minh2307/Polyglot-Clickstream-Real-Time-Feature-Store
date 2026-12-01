FROM python:3.11-slim

WORKDIR /app

RUN groupadd -g 1000 appgroup && useradd -u 1000 -g 1000 -m appuser \
    && mkdir -p /data/lake /app \
    && chown -R appuser:appgroup /data /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src ./src
COPY tests ./tests

ENV PYTHONPATH=/app/src
ENV PYTHONUNBUFFERED=1

USER appuser
ENTRYPOINT ["python", "-m", "analytics.run_analytics"]
