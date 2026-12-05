FROM python:3.11-slim AS inference
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src ./src
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
USER 1000:1000
CMD ["uvicorn", "ml_inference.app:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]

FROM inference AS training
USER root
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
COPY requirements-training.txt .
RUN pip install --no-cache-dir -r requirements-training.txt
COPY tests ./tests
ENV OMP_NUM_THREADS=2
USER 1000:1000
CMD ["python", "-m", "ml_inference.train"]

FROM inference AS runtime
