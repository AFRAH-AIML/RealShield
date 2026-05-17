# RealShield — Real-Time Fraud Detection Pipeline

![RealShield Architecture](https://img.shields.io/badge/Status-Production%20Ready-success) ![Python](https://img.shields.io/badge/Python-3.11%2B-blue) ![Next.js](https://img.shields.io/badge/Next.js-15-black) ![Kafka](https://img.shields.io/badge/Kafka-Confluent-red) ![XGBoost](https://img.shields.io/badge/ML-XGBoost-orange)

RealShield is a modular, high-throughput, real-time fraud detection platform. It simulates a production-grade banking environment by ingesting streaming transactions, engineering behavioral features, and detecting anomalies in milliseconds using an ensemble Machine Learning model (XGBoost + Isolation Forest).

## 🏗 High-Level Architecture

The platform is fully containerized and consists of the following microservices:
- **Frontend Dashboard:** A modern Next.js 15 application built with Tailwind CSS, shadcn/ui, Recharts, and WebSockets for live telemetry and alerts.
- **API Gateway:** FastAPI service broadcasting Kafka events directly to the frontend via WebSockets.
- **Transaction Generator:** Python service continuously simulating realistic banking transactions into Kafka.
- **Feature Engineering Service:** Consumes raw transactions, computes metrics (e.g., transaction velocity, location risk), caches context in Redis, and emits engineered features.
- **Fraud Detection Engine:** Consumes engineered features and scores them using a pre-trained XGBoost and Isolation Forest ensemble, publishing critical anomalies to a designated Kafka topic.
- **Infrastructure:** Powered by Apache Kafka, Redis, PostgreSQL, Prometheus, and Grafana.

## 🚀 Quick Start

The entire pipeline is defined in a single `docker-compose.yml` file and requires zero manual environment configuration.

### 1. Start the Backend Infrastructure
This will build all Python microservices, download/train the ML models dynamically, and spin up Kafka, Redis, Postgres, and the monitoring stack.

```bash
docker-compose up --build -d
```

### 2. Start the Frontend Dashboard
Navigate to the `frontend` directory and start the Next.js development server:

```bash
cd frontend
npm install
npm run dev
```

The live dashboard will be accessible at [http://localhost:3000](http://localhost:3000) (or `http://localhost:3001` if port 3000 is occupied).

## 📡 Services & Ports
- **Frontend Dashboard:** `http://localhost:3000`
- **API Gateway (WebSocket):** `ws://localhost:8000/ws`
- **Grafana Monitoring:** `http://localhost:3000` (Use credentials: admin/admin)
- **Prometheus Metrics:** `http://localhost:9090`
- **MLflow Tracking Server:** `http://localhost:5000`

## 🧠 Machine Learning Engine
RealShield uses a sophisticated data generation technique to synthesize a realistically balanced dataset (95% normal, 5% high risk). The models are trained natively during the Docker build process inside the `fraud-engine` container.
- **XGBoost:** Calculates the primary probability of known fraud patterns.
- **Isolation Forest:** Calculates an unsupervised anomaly score for zero-day fraud attempts.
- **Ensemble:** The final `fraud_score` is a weighted combination of both models (70% XGBoost, 30% Isolation Forest).

## 🛠 Tech Stack
- **Frontend:** Next.js (App Router), TypeScript, Tailwind CSS, Recharts
- **Backend:** FastAPI, Python, Pydantic
- **Streaming & Cache:** Apache Kafka (Confluent), Redis
- **Data & ML:** Pandas, Scikit-learn, XGBoost, MLflow
- **Monitoring:** Prometheus, Grafana
- **Orchestration:** Docker Compose
