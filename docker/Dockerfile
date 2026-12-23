# Pipeline image: Airflow 3.3.2 (slim: core only, no bundled providers) + the extract scripts + dbt
# (in its own virtualenv so its dependencies never clash with Airflow's). 
# Built and pushed by CD; pulled by the Airflow VM. 

FROM apache/airflow:slim-3.3.2

ENV PYTHONPATH=/opt/cdebite/extract \
    DBT_PROJECT_DIR=/opt/cdebite/dbt \
    DBT_PROFILES_DIR=/opt/cdebite/dbt \
    DBT_VENV=/home/airflow/dbt-venv

# Only the providers this project uses (standard: BashOperator/EmptyOperator; fab: login), asyncpg (Airflow 3's
# async Postgres driver for its metadata database; the slim image doesn't include it) and the pipeline
# libraries (requirements.txt), every one pinned to an exact version.

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --retries 10 --timeout 120 \
      "apache-airflow==${AIRFLOW_VERSION}" \
      "apache-airflow-providers-standard==1.19.0" \
      "apache-airflow-providers-fab==3.9.0" \
      "asyncpg==0.31.0" \
      -r /tmp/requirements.txt

# dbt in a separate virtualenv, pinned to the versions tested
RUN python -m venv "${DBT_VENV}" && \
    "${DBT_VENV}/bin/pip" install --no-cache-dir --retries 10 --timeout 120 "dbt-core==1.12.8" "dbt-bigquery==1.12.5"

COPY --chown=airflow:root extract/ /opt/cdebite/extract/
COPY --chown=airflow:root dbt/ /opt/cdebite/dbt/
COPY --chown=airflow:root airflow/dags/ /opt/airflow/dags/

RUN cd /opt/cdebite/dbt && "${DBT_VENV}/bin/dbt" deps --quiet
