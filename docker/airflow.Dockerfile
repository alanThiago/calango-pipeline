ARG AIRFLOW_VERSION
FROM apache/airflow:${AIRFLOW_VERSION}-python3.12

WORKDIR /opt/airflow
COPY --chown=airflow:root pyproject.toml README.md /opt/calango/
COPY --chown=airflow:root src/ /opt/calango/src/
RUN uv pip install --no-cache --constraint "${HOME}/constraints.txt" \
    "apache-airflow==${AIRFLOW_VERSION}" apache-airflow-providers-celery \
    apache-airflow-providers-fab pytest /opt/calango

COPY --chown=airflow:root dags/ /opt/airflow/dags/
COPY --chown=airflow:root tests/dags/ /opt/airflow/tests/dags/
