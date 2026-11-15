# ⚡ DataPulse Backend — Operational Telemetry & Anomaly Diagnostics API

[![Python](https://img.shields.io/badge/Python-3.10+-3776AB?style=flat&logo=python&logoColor=white)](https://www.python.org/)
[![Flask](https://img.shields.io/badge/Flask-3.0+-000000?style=flat&logo=flask&logoColor=white)](https://flask.palletsprojects.com/)
[![Ariadne GraphQL](https://img.shields.io/badge/Ariadne-GraphQL_Schema_First-E10098?style=flat&logo=graphql&logoColor=white)](https://ariadnegraphql.org/)
[![SQLAlchemy](https://img.shields.io/badge/SQLAlchemy-2.0+-D71F00?style=flat&logo=sqlalchemy&logoColor=white)](https://www.sqlalchemy.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15+-4169E1?style=flat&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis-Pub%2FSub_%26_Cache-DC382D?style=flat&logo=redis&logoColor=white)](https://redis.io/)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

A high-performance operational telemetry ingestion engine, GraphQL query runtime, and real-time anomaly diagnostics service.

DataPulse Backend ingests distributed system health metrics across microservices (such as `auth-service`, `payment-gateway`, `order-router`, `search-indexer`, and `database-pool`), executes automated threshold violation checks, broadcasts live Server-Sent Events (SSE) via Redis Pub/Sub, maintains a low-latency query cache, and provides an integrated AI diagnostic service for instant root-cause analysis (RCA) and mitigation suggestions.

---

## 📑 Table of Contents

- [Architecture & Data Flow](#-architecture--data-flow)
- [Key Features](#-key-features)
- [Anomaly Diagnostics & Severity Model](#-anomaly-diagnostics--severity-model)
- [Tech Stack](#-tech-stack)
- [Quick Start & Local Setup](#-quick-start--local-setup)
  - [Prerequisites](#prerequisites)
  - [1. Environment & Virtual Environment](#1-environment--virtual-environment)
  - [2. Install Dependencies](#2-install-dependencies)
  - [3. Configure Environment Variables](#3-configure-environment-variables)
  - [4. Start Backend Server](#4-start-backend-server)
  - [5. Run Automated Tests](#5-run-automated-tests)
- [Environment Configuration](#-environment-configuration)
- [GraphQL & REST API Reference](#-graphql--rest-api-reference)
  - [GraphQL Queries](#graphql-queries)
  - [GraphQL Mutations](#graphql-mutations)
  - [GraphQL Subscriptions & REST Streaming](#graphql-subscriptions--rest-streaming)
- [Testing](#-testing)
- [Deployment](#-deployment)
- [License](#-license)

---

## 🏗️ Architecture & Data Flow

```
                                  ┌────────────────────────────────────────┐
                                  │      Client Dashboard / Ingestors      │
                                  │   (Next.js Web App / Service Agents)   │
                                  └──────────────────┬─────────────────────┘
                                                     │
                                        GraphQL / REST & SSE Streams
                                                     │
                                                     ▼
                                  ┌────────────────────────────────────────┐
                                  │         Flask 3.0 Web Application      │
                                  │       Ariadne GraphQL Executable       │
                                  └──────┬───────────────┬───────────────┬─┘
                                         │               │               │
                            SQLAlchemy   │   Redis Cache │  Redis PubSub │
                            PostgreSQL   │   & Key Inval │  Live Stream  │
                                         │               │               │
                                         ▼               ▼               ▼
                                  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐
                                  │ PostgreSQL  │ │ Redis Cache │ │ Server-Sent │
                                  │  Database   │ │ (TTL 10s)   │ │ Events (SSE)│
                                  └─────────────┘ └─────────────┘ └─────────────┘
                                         │
                                         ▼
                            ┌─────────────────────────┐
                            │ Anomaly Diagnostic      │
                            │ Engine (RCA & Mitigate) │
                            └─────────────────────────┘
```

---

## ✨ Key Features

- **Schema-First GraphQL Engine:** Implemented with `Ariadne` for type-safe query, mutation, and subscription execution with native GraphiQL IDE on `GET /graphql`.
- **Real-Time Telemetry Streaming (SSE):** Provides high-frequency telemetry broadcasting over HTTP via Server-Sent Events on `/events`. Features automated keep-alive ping headers and transparent fallback to database polling when Redis is unavailable.
- **Multi-Tier L1/L2 Caching & Quota Protection:** High-speed in-memory L1 cache with Redis L2 fallback, zero-command health checking, automated circuit breaker for Upstash daily request limits, and in-process local SSE dispatch.
- **Autonomous Telemetry Simulator:** Built-in background worker simulating realistic stochastic traffic distributions across 5 microservices, occasionally injecting anomalous spikes for real-time testing.
- **Automated Root-Cause Analysis (RCA):** Algorithmic anomaly diagnostic service analyzing metric deviation percentages against SLAs and emitting precise remediation playbooks.
- **Database Resilience & Fallback:** SQLAlchemy 2.0 configuration with connection pooling (`pool_pre_ping=True`, recycling) and seamless SQLite automatic fallback for zero-friction local development.
- **Comprehensive Test Suite:** Fully automated pytest coverage testing resolvers, Redis caching logic, fallback mechanisms, CORS headers, and SSE streaming.

---

## 🔍 Anomaly Diagnostics & Severity Model

Metrics ingested into DataPulse are classified into three operational states:

| Status | Condition | Action Taken |
| :--- | :--- | :--- |
| **`HEALTHY`** | `metricValue <= thresholdLimit` | Normal telemetry stream; cached and logged. |
| **`WARNING`** | `metricValue > thresholdLimit` and `metricValue <= thresholdLimit * 1.5` | Flagged in service health summary; visible in dashboard feed. |
| **`CRITICAL`** | `metricValue > thresholdLimit * 1.5` | Critical anomaly event emitted; triggers RCA diagnostics modal with mitigation steps. |

### Diagnostic Playbooks

The anomaly diagnostic service evaluates:
1. **P99 Latency Spikes (`p99_latency_ms`):** Identifies database connection contention or thread pool saturation; recommends Redis cache flushes and HPA pod scaling.
2. **CPU Utilization Surges (`cpu_utilization_pct`):** Identifies runaway thread execution or payload serialization loops; recommends quota scaling and rate limiting.
3. **Error Rate Spikes (`error_rate`):** Flags downstream provider timeouts or connection failures; recommends circuit-breaker fallbacks.
4. **Memory Footprint Expansion (`memory_usage_mb`):** Detects uncollected heap garbage and memory leaks; recommends process heap dumps and restarts.

---

## 💻 Tech Stack

- **Runtime & Language:** Python 3.10+ / 3.12+
- **Web Framework:** Flask 3.0+ & Flask-CORS
- **GraphQL Engine:** Ariadne 0.23+ (`schema-first`)
- **Database ORM:** SQLAlchemy 2.0+ with `psycopg2-binary`
- **Primary Database:** PostgreSQL 15+ (with automatic SQLite local fallback)
- **Cache & Pub/Sub:** Redis 5.0+ (`redis-py`)
- **WSGI Production Server:** Gunicorn 21.2+
- **Testing Framework:** Pytest 8.0+

---

## 🚀 Quick Start & Local Setup

### Prerequisites

Ensure you have the following installed:
- [Python 3.10+](https://www.python.org/downloads/)
- [PostgreSQL](https://www.postgresql.org/) (optional; SQLite fallback enabled by default)
- [Redis](https://redis.io/) (optional; DB polling fallback enabled by default)

---

### 1. Environment & Virtual Environment

Navigate to the backend directory and create a Python virtual environment:

```bash
cd data-pulse-backend
python3 -m venv venv
source venv/bin/activate
```

---

### 2. Install Dependencies

Install all required production and testing packages:

```bash
pip install --upgrade pip
pip install -r requirements.txt
```

---

### 3. Configure Environment Variables

Create your local `.env` configuration file from the template:

```bash
cp .env.example .env
```

Edit `.env` to match your local setup:

```env
PORT=5000
DATA_PULSE_DATABASE_URL=postgresql://datapulse:datapulse_pass@localhost:5432/datapulse_db
REDIS_URL=redis://localhost:6379/0
REDIS_CACHE_TTL=10
```

> **Note:** If PostgreSQL or Redis are not running, DataPulse automatically defaults to SQLite (`sqlite:///./datapulse_local.db`) and in-memory polling without crashing.

---

### 4. Start Backend Server

Run the development server with live reload:

```bash
python app.py
```

Or run via Gunicorn for production-like WSGI testing:

```bash
gunicorn --bind 0.0.0.0:5000 app:app
```

The API will be available at `http://localhost:5000`. You can test:
- **API Health:** `http://localhost:5000/health`
- **Interactive GraphiQL Explorer:** `http://localhost:5000/graphql`
- **Real-Time SSE Stream:** `http://localhost:5000/events`

---

### 5. Run Automated Tests

Execute the automated test suite using `pytest`:

```bash
pytest -v
```

---

## ⚙️ Environment Configuration

| Variable | Required | Default | Description |
| :--- | :---: | :--- | :--- |
| `PORT` | No | `5000` | Port on which the Flask server listens |
| `DATA_PULSE_DATABASE_URL` | No | `postgresql://datapulse:datapulse_pass@localhost:5432/datapulse_db` | Dedicated PostgreSQL connection string (falls back to `DATABASE_URL` or SQLite) |
| `DATABASE_URL` | No | `postgresql://datapulse:datapulse_pass@localhost:5432/datapulse_db` | Fallback / shared PostgreSQL connection string |
| `REDIS_URL` | No | `redis://localhost:6379/0` | Redis connection URL for PubSub and caching (or disabled) |
| `REDIS_CACHE_TTL` | No | `20` | Cache time-to-live in seconds for aggregate GraphQL queries |
| `REDIS_PUBSUB_ENABLED` | No | `true` | Redis Pub/Sub toggle (set to `false` to use in-memory dispatch only) |
| `SIMULATOR_ENABLED` | No | `true` | Toggle for background telemetry generation daemon |
| `SIMULATOR_INTERVAL_SEC` | No | `15.0` | Simulator interval in seconds when users/SSE clients are active |
| `SIMULATOR_IDLE_INTERVAL_SEC` | No | `60.0` | Simulator interval when idle to conserve database writes and Redis quotas |

---

## 📡 GraphQL & REST API Reference

### GraphQL Queries (`POST /graphql`)

#### 1. Retrieve Recent Metrics
```graphql
query GetMetrics($service: String, $status: MetricStatus, $limit: Int, $offset: Int) {
  getMetrics(service: $service, status: $status, limit: $limit, offset: $offset) {
    id
    sourceService
    metricName
    metricValue
    thresholdLimit
    status
    createdAt
  }
}
```

#### 2. Service Health Summaries
```graphql
query GetServiceSummaries {
  getServiceSummaries {
    sourceService
    healthyCount
    warningCount
    criticalCount
    avgLatencyMs
  }
}
```

#### 3. Diagnose Anomaly
```graphql
query Diagnose($service: String!, $metricName: String!) {
  diagnoseAnomaly(service: $service, metricName: $metricName) {
    service
    metric
    detectedValue
    severity
    rootCauseAnalysis
    suggestedMitigation
    analyzedAt
  }
}
```

---

### GraphQL Mutations (`POST /graphql`)

#### Ingest Metric
```graphql
mutation Ingest($input: IngestMetricInput!) {
  ingestMetric(input: $input) {
    id
    sourceService
    metricName
    metricValue
    status
    createdAt
  }
}
```

---

### GraphQL Subscriptions & REST Streaming

| Protocol / Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/events` | Server-Sent Events (SSE) telemetry stream for continuous real-time metric updates. |
| `GET` | `/health` | System health check reporting database and Redis operational statuses. |
| `GET` | `/graphql` | Interactive GraphiQL explorer user interface. |
| `POST`| `/graphql` | GraphQL execution endpoint for queries and mutations. |

---

## 🧪 Testing

The test suite covers all critical paths:

```bash
# Run all tests
pytest tests/ -v

# Run specific test modules
pytest tests/test_resolvers.py -v
pytest tests/test_caching.py -v
pytest tests/test_events_cors.py -v
```

---

## 🚢 Deployment

### Production WSGI (Render / VPS)

Start Gunicorn with worker timeout adjustments for SSE connections:

```bash
gunicorn --workers 2 --threads 4 --timeout 120 --bind 0.0.0.0:$PORT app:app
```

---

## 📄 License

This project is licensed under the [MIT License](LICENSE).

