FROM apache/airflow:2.10.5-python3.12

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends libpq-dev \
    && rm -rf /var/lib/apt/lists/*
# a new named volume copies this ownership, so the landing volume is writable by airflow
RUN mkdir -p /opt/landing && chown 50000:0 /opt/landing
USER airflow

# dbt lives in its own virtualenv so its dependencies never clash with airflow's
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir "dbt-core~=1.9.0" "dbt-postgres~=1.9.0"
ENV PATH="${PATH}:/home/airflow/dbt-venv/bin"
