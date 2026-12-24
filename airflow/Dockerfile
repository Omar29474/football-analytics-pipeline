FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

USER airflow
# Same tools the individual jobs use (Spark, S3, Parquet reader). psycopg2 and requests ship with Airflow.
RUN pip install --no-cache-dir pyspark==3.5.3 pyarrow boto3
