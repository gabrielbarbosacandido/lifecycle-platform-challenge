ARG AIRFLOW_VERSION=3.0.6
ARG PYTHON_VERSION=3.11
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends git curl \
    && rm -rf /var/lib/apt/lists/*

USER airflow

ENV POETRY_VERSION=1.8.4 \
    POETRY_HOME=/home/airflow/.local \
    POETRY_NO_INTERACTION=1 \
    POETRY_VIRTUALENVS_CREATE=false \
    POETRY_CACHE_DIR=/home/airflow/.cache/pypoetry \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN curl -sSL https://install.python-poetry.org | python3 - --version ${POETRY_VERSION}

WORKDIR /opt/airflow
ENV PATH="/home/airflow/.local/bin:${PATH}" \
    PYTHONPATH="/opt/airflow/src:${PYTHONPATH}" \
    LIFECYCLE_LOG_CONFIG=/opt/airflow/config/logging.yaml

COPY --chown=airflow:0 pyproject.toml poetry.lock* ./

RUN poetry install --no-root --without dev \
    && rm -rf "${POETRY_CACHE_DIR}"

COPY --chown=airflow:0 src/ ./src/
COPY --chown=airflow:0 dbt/ ./dbt/
COPY --chown=airflow:0 dags/ ./dags/
COPY --chown=airflow:0 config/ ./config/

RUN poetry install --only-root --without dev

RUN cd /opt/airflow/dbt \
    && dbt deps --profiles-dir /opt/airflow/dbt || true
