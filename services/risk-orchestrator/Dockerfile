FROM python:3.11-slim

WORKDIR /app
ENV PYTHONPATH=/app

COPY shared/python/nexus_contracts /app/nexus_contracts
COPY services/risk-orchestrator/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY services/risk-orchestrator/app ./app

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8011"]
