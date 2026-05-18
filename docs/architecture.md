# RealShield Nexus — Architecture

RealShield Nexus extends the original RealShield streaming pipeline into an **explainable, autonomous fraud intelligence mesh**.

## End-to-end data flow

```mermaid
flowchart TB
  subgraph ingress[Ingress & Simulation]
    TG[transaction-generator]
    MPG[mock-payment-gateway]
    SIM[simulation-engine]
  end

  subgraph stream[Streaming]
    K[Apache Kafka]
  end

  subgraph intel[Feature & Identity Intelligence]
    FE[feature-service]
    DNA[behavioral-dna-engine]
  end

  subgraph ml[Model Mesh]
    FD[fraud-engine SHAP + ensemble]
    RO[risk-orchestrator policy brain]
  end

  subgraph persistence[Persistence & Graph]
    PG[(PostgreSQL incidents)]
    RD[(Redis DNA + cache)]
    N4J[(Neo4j graph)]
    GS[relationship-graph-service]
  end

  subgraph narrative[Storytelling & Comms]
    FN[fraud-narrative-engine]
    NT[notification-service]
  end

  TG --> K
  MPG --> K
  SIM --> K
  K --> FE
  FE --> DNA
  FE --> K
  K --> FD
  FD --> K
  K --> RO
  RO --> K
  RO --> FN
  FN --> PG
  K --> GS
  GS --> N4J
  FE --> RD
  DNA --> RD
  RO --> NT
```

## Kafka topic reference

| Topic | Producer | Consumer(s) | Purpose |
| --- | --- | --- | --- |
| `transactions` | Generators / mock gateway / simulation | `feature-service` | Raw commerce telemetry |
| `engineered-features` | `feature-service` | `fraud-engine`, `behavioral-dna-engine` | Model-ready vectors + drift |
| `fraud-assessments` | `fraud-engine` | `risk-orchestrator`, `relationship-graph-service`, `api-gateway` | SHAP-aware assessments |
| `fraud-alerts` | `fraud-engine` | `api-gateway` | High-risk slice |
| `nexus-incidents` | `risk-orchestrator` | `incident-service`, `fraud-narrative-engine`, `notification-service`, `api-gateway` | Case file materialization |
| `behavioral-dna-updates` | `behavioral-dna-engine` | `api-gateway` | Drift beacons for UI |
| `replay-events` | `attack-replay-service` | `api-gateway` | Fraud Time Machine frames |
| `nexus-orchestration-trace` | `risk-orchestrator` | `api-gateway` | Policy audit / SOC replay |

## Explainability pipeline

1. **Feature intelligence** enriches each transaction with velocity, geo-risk, and device-risk proxies plus a lightweight **behavioral drift** scalar.
2. **Fraud-engine** blends **XGBoost + Isolation Forest** and runs **SHAP TreeExplainer** whenever models are present.
3. Payloads include `reasons`, `feature_importance`, optional signed `shap_values`, and `fraud_type` heuristics for analyst-grade transparency.
4. **Risk orchestrator** never stops at a score — it executes the **decision matrix** (allow → monitor/hold → OTP → freeze) and emits structured incidents.

## Autonomous response matrix

Scores map to `OrchestrationAction` values enforced in `shared/python/nexus_contracts/policy.py`, ensuring identical business logic in services and unit tests.

## Graph intelligence

`relationship-graph-service` projects assessments into **Neo4j** (`User`→`Transaction`, `User`→`Device`, `User`→`IPAddress`) enabling mule-ring analytics.

## Analyst command center

The Next.js **Nexus Command Center** consumes **Socket.IO** events from `api-gateway` and REST from `incident-service`, `attack-replay-service`, and `simulation-engine`.
