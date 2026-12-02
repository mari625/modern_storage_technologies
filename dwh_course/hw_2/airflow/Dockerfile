FROM apache/airflow:2.9.0-python3.11

USER root
RUN apt-get update && apt-get install -y \
    git \
    gcc \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

USER airflow
RUN pip install --no-cache-dir \
    dbt-core==1.8.0 \
    dbt-postgres==1.8.0 \
    pandas \
    psycopg2-binary \
    sqlalchemy