FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY services/bronze_ingestor/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY infra/debezium/cdc_envelope.py ./cdc_envelope.py
COPY services/bronze_ingestor/contracts.py ./contracts.py
COPY services/bronze_ingestor/ingestor.py ./ingestor.py

CMD ["python", "ingestor.py"]
