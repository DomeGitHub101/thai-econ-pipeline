FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DAGSTER_HOME=/opt/dagster/dagster_home \
    THAI_ECON_REPO_ROOT=/app \
    DBT_PROJECT_DIR=/app/dbt \
    DBT_PROFILES_DIR=/app/dbt \
    PYTHONPATH=/app

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p "${DAGSTER_HOME}"

# Copy all pipeline modules (build context MUST be the repository root ".")
COPY ingest/ /app/ingest/
COPY dbt/ /app/dbt/
COPY quality/ /app/quality/
COPY orchestration/ /app/orchestration/

# Install orchestration and sibling Python packages if their pyproject.toml exists
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir /app/orchestration \
    && if [ -f /app/ingest/pyproject.toml ]; then pip install --no-cache-dir /app/ingest; fi \
    && if [ -f /app/quality/pyproject.toml ]; then pip install --no-cache-dir /app/quality; fi

# Install Dagster instance and workspace configs
COPY orchestration/dagster.yaml "${DAGSTER_HOME}/dagster.yaml"
COPY orchestration/workspace.yaml "${DAGSTER_HOME}/workspace.yaml"

# Bake dbt packages and compiled manifest.json into the image when dbt_project.yml is present
RUN if [ -f /app/dbt/dbt_project.yml ]; then \
        cd /app/dbt \
        && POSTGRES_HOST=localhost POSTGRES_PORT=5432 POSTGRES_DB=econ \
           POSTGRES_USER=econ_user POSTGRES_PASSWORD=build_placeholder \
           dbt deps --profiles-dir /app/dbt \
        && POSTGRES_HOST=localhost POSTGRES_PORT=5432 POSTGRES_DB=econ \
           POSTGRES_USER=econ_user POSTGRES_PASSWORD=build_placeholder \
           dbt parse --profiles-dir /app/dbt; \
    fi

EXPOSE 3000

CMD ["dagster-webserver", "-h", "0.0.0.0", "-p", "3000", "-w", "/opt/dagster/dagster_home/workspace.yaml"]
