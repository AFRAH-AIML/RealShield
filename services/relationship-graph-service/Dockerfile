FROM python:3.11-slim

WORKDIR /app
ENV PYTHONPATH=/app

COPY shared/python/nexus_contracts /app/nexus_contracts
COPY services/relationship-graph-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY services/relationship-graph-service/app ./app

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8012"]
