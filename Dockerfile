FROM python:3.11-slim-bookworm

# Spark 4 needs Java 17. procps provides ps, which Spark's scripts call.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt requirements-dev.txt ./
COPY dashboard/requirements.txt dashboard/
RUN pip install --no-cache-dir -r requirements-dev.txt

# Start Spark once so the Delta jars are downloaded into the image, not on every run.
COPY src/config.py src/spark_session.py src/
RUN python src/spark_session.py
