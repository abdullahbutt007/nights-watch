# Airflow 3 plus the two things the Night's Watch DAGs need:
#   - the Trino provider (SQL tasks and the "has silver landed?" check), pinned by Airflow's own
#     constraints file so it can't drag Airflow's dependencies somewhere untested;
#   - dbt-trino in its OWN virtualenv. dbt and Airflow pin overlapping libraries differently, and
#     isolating dbt is the standard way to stop them fighting.
ARG AIRFLOW_VERSION=3.3.2
ARG PYTHON_VERSION=3.12
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION
ARG PYTHON_VERSION
ARG DBT_TRINO_VERSION=1.12.0

RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" apache-airflow-providers-trino \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

RUN python -m venv /home/airflow/dbt \
    && /home/airflow/dbt/bin/pip install --no-cache-dir "dbt-trino==${DBT_TRINO_VERSION}"

# Metadata database lives on a named volume mounted here.
RUN mkdir -p /opt/airflow/db
