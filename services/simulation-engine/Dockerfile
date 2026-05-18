FROM python:3.11-slim

WORKDIR /app
ENV PYTHONPATH=/app

COPY services/simulation-engine/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY services/simulation-engine/app ./app

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8018"]
