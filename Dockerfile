FROM python:3.11-slim

# PySpark needs a Java runtime.
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pyproject.toml .
COPY src ./src
COPY tests ./tests

ENV PYTHONPATH=/app/src

# Default: generate synthetic data, then run the pipeline.
CMD ["python", "-m", "cdd_pipeline.run_pipeline", "--generate", "--input", "data/transactions.csv", "--output", "output"]