FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY services/event_ingestion_api/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY shared ./shared
COPY services/event_ingestion_api ./services/event_ingestion_api

EXPOSE 8000

CMD ["uvicorn", "services.event_ingestion_api.src.main:app", "--host", "0.0.0.0", "--port", "8000"]
