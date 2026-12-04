FROM python:3.12-slim

WORKDIR /app

RUN pip install --no-cache-dir "dbt-postgres>=1.10,<2.0"

COPY . /app

ENV DBT_PROFILES_DIR=/app

RUN dbt deps --profiles-dir /app

CMD ["dbt", "build", "--profiles-dir", "/app"]
