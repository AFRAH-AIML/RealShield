FROM python:3.11-slim

WORKDIR /app
ENV PYTHONPATH=/app

# Shared contracts (monorepo build context must be repo root)
COPY shared/python/nexus_contracts /app/nexus_contracts

COPY fraud-engine/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY fraud-engine/app ./app
RUN mkdir -p models && python app/train.py

CMD ["python", "app/main.py"]
