FROM python:3.12-slim

WORKDIR /app

COPY . /app/ingest

RUN pip install --no-cache-dir /app/ingest

CMD ["python", "-m", "ingest.run"]
