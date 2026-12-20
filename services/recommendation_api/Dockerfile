FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY services/recommendation_api/requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY shared ./shared
COPY services/recommendation_api ./services/recommendation_api

EXPOSE 8001

CMD ["uvicorn", "services.recommendation_api.src.main:app", "--host", "0.0.0.0", "--port", "8001"]
