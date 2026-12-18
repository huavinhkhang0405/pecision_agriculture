FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements-ml.txt /app/requirements-ml.txt
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r /app/requirements-ml.txt

COPY src/ml_batch /app/src/ml_batch

CMD ["python", "-m", "src.ml_batch.era5_angiang_loader"]
