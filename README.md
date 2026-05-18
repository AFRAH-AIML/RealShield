# RealShield Nexus

![Nexus](https://img.shields.io/badge/Nexus-Autonomous%20Fraud%20AI-0ea5e9) ![Kafka](https://img.shields.io/badge/Kafka-Streaming-red) ![Neo4j](https://img.shields.io/badge/Neo4j-Graph%20Intel-008CC1)

**Subtitle:** Explainable AI Fraud Intelligence & Autonomous Response Platform

RealShield Nexus is the evolution of the RealShield streaming fraud stack into an **enterprise-style AI fraud SOC**: SHAP-first assessments, behavioral DNA, Neo4j relationship intelligence, autonomous risk orchestration, LLM-ready narratives, and a cinematic analyst command center (not a trivial chart dashboard).

## What changed from RealShield?

| Before | Nexus |
| --- | --- |
| Score + short text | Full **explainability payloads** (`reasons`, SHAP, feature drivers, fraud typology) |
| Passive dashboard | **Risk orchestrator** + automated actions + **incident service** |
| Redis feature cache only | **Behavioral DNA engine** + drift beacons |
| — | **Neo4j graph** + relationship service |
| WebSocket alerts | **Socket.IO mesh** + multi-topic fan-out |
| — | **Fraud narrative engine** (OpenAI-compatible or template mode) |
| — | **Attack replay** + **simulation engine** + **mock payment gateway** |

## Architecture

See [`docs/architecture.md`](docs/architecture.md) for Mermaid diagrams, Kafka matrix, and pipeline notes.

## Quick start (Docker Compose)

```bash
docker compose up --build
```

This starts a **single-node KRaft Kafka broker** (no ZooKeeper), Redis, PostgreSQL, Neo4j, Prometheus, Grafana, the generators, the **Nexus fraud-engine** (trains at image build), and **all new microservices**.

#### Kafka / Compose troubleshooting

- **Upgrading from the old ZooKeeper + Confluent broker:** run `docker compose down --remove-orphans` once, then `docker compose up --build` so orphan `zookeeper` containers are removed.
- **Clear broker metadata if Kafka will not start:** `docker compose down` then delete the KRaft volume (check name with `docker volume ls`, e.g. `realshield_kafka_kraft_data`) and bring the stack up again.
- **Bootstrap addresses:** inside Compose, services use `kafka:29092`. On the Windows host, use `localhost:9092` for tools that run outside Docker.
- **`UNKNOWN_TOPIC_OR_PART`:** wait for the one-shot `kafka-init` container to finish creating topics (`docker compose logs kafka-init`), or re-run `docker compose up` so it completes after Kafka is healthy.
- **`could not convert string to float: '[5E-2]'`:** engineered-feature payloads are normalized with `_coerce_float` in fraud-engine and feature-service; rebuild images (`docker compose up --build`) after updating this repo.

### Ports (host)

| Surface | URL / Port |
| --- | --- |
| **Next.js command center** (run locally) | http://localhost:3000 |
| **API + Socket.IO gateway** | http://localhost:8000 |
| **Incident API** | http://localhost:8010 |
| **Risk orchestrator** | http://localhost:8011 |
| **Graph service** | http://localhost:8012 |
| **Behavioral DNA** | http://localhost:8013 |
| **Narrative engine** | http://localhost:8014 |
| **Notifications (Redis pub)** | http://localhost:8015 |
| **Attack replay** | http://localhost:8016 |
| **Mock payment gateway** | http://localhost:8017 |
| **Simulation engine** | http://localhost:8018 |
| **Neo4j Browser** | http://localhost:7474 |
| **Grafana** | http://localhost:3010 (admin/admin) |
| **Prometheus** | http://localhost:9090 |
| **MLflow** | http://localhost:5000 |

> **Note:** Grafana is mapped to **3010** so Next.js can use **3000** without collisions.

### Frontend

```bash
cd frontend
npm install
npm run dev
```

Optional environment overrides (create `.env.local`):

```
NEXT_PUBLIC_NEXUS_GATEWAY=http://127.0.0.1:8000
NEXT_PUBLIC_INCIDENT_API=http://127.0.0.1:8010
NEXT_PUBLIC_REPLAY_API=http://127.0.0.1:8016
NEXT_PUBLIC_SIM_API=http://127.0.0.1:8018
```

## Explainability output (example)

The fraud-engine emits assessments similar to:

```json
{
  "fraud_score": 0.94,
  "risk_level": "critical",
  "fraud_type": "Card Testing Attack",
  "confidence": 88.0,
  "reasons": ["Velocity spike detected", "Device fingerprint risk elevated (0.81)"],
  "feature_importance": { "transaction_velocity": 0.42, "location_risk": 0.21 },
  "shap_values": { "amount": -0.12, "transaction_velocity": 0.38 },
  "recommended_action": "FREEZE_CARD"
}
```

The **risk orchestrator** then applies the enterprise matrix (`allow` / `hold` / `OTP` / `freeze`) and produces **structured incidents** on `nexus-incidents`.

## Security demos

- **Mock payment gateway** (`/auth/login`) issues JWTs with `{ analyst | admin }` roles (`analyst@test.com` / `admin@test.com`, password `Nexus!234`).
- Rotate `JWT_SECRET` and `NEO4J_AUTH` before any real deployment.

## Testing

```bash
export PYTHONPATH=shared/python
python -m pytest tests/
```

## Screenshots

> Add hero shots of the **Nexus Command Center** tabs (Executive, Threat Mesh, XAI, Graph, DNA, Incidents, Replay, Copilot) after you bring up the stack — recruiters love proof of real telemetry.

## Resume bullet (copy/paste)

Built **RealShield Nexus**, an explainable AI fraud intelligence platform combining **Kafka streaming**, **SHAP explainability**, **behavioral DNA**, **Neo4j relationship analytics**, **autonomous risk orchestration**, **Socket.IO SOC dashboards**, and **LLM fraud narratives** with production-style microservice boundaries.

## License

Use and extend per your organization / portfolio needs.
