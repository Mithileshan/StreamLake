FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app \
    PYTHONUNBUFFERED=1 \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    SPARK_PACKAGES=io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt

# Pre-download the Delta, Hadoop S3A and AWS SDK jars into the Ivy cache at build time.
RUN python -c "from pyspark.sql import SparkSession; import os; SparkSession.builder.master('local[1]').appName('warm').config('spark.jars.packages', os.environ['SPARK_PACKAGES']).config('spark.ui.enabled','false').getOrCreate().stop()"

COPY . .
CMD ["sleep", "infinity"]
