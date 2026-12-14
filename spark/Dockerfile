FROM python:3.11-slim-bookworm
# Spark 4 runs on Java 17+
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyspark==4.0.1
WORKDIR /opt/app
CMD ["python", "-u", "stream_job.py"]
