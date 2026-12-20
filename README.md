# Real-Time Content Recommendation Service

[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115.6-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9.0%20(KRaft)-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16%20(JSONB)-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis-7%20(Cache--Aside)-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![Docker Compose](https://img.shields.io/badge/Docker%20Compose-v2-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)
[![Pytest](https://img.shields.io/badge/Tests-Pytest%208.3-0A9EDC?logo=pytest&logoColor=white)](https://pytest.org/)

An event-driven microservices backend for real-time personalized content recommendations. Built with **FastAPI**, **Apache Kafka (KRaft mode)**, **PostgreSQL 16 (JSONB + GIN indexes)**, **Redis 7**, and **Docker Compose**, demonstrating asynchronous event processing, atomic database updates, cache-aside reads, shared viewed-item tracking, fault tolerance, and automated testing.

---

## Table of Contents

1. [Project Overview](#project-overview)
2. [Real-World Problem Statement](#real-world-problem-statement)
3. [Key Features](#key-features)
4. [Technology Stack](#technology-stack)
5. [Architecture Overview](#architecture-overview)
6. [Event & Recommendation Flows](#event--recommendation-flows)
7. [Database Schema & ER Diagram](#database-schema--er-diagram)
8. [Project Structure](#project-structure)
9. [Microservice Responsibilities](#microservice-responsibilities)
10. [Kafka Event Streaming Design](#kafka-event-streaming-design)
11. [PostgreSQL JSONB & Concurrency Design](#postgresql-jsonb--concurrency-design)
12. [Redis Cache-Aside & Viewed-Item Tracking](#redis-cache-aside--viewed-item-tracking)
13. [Recommendation Algorithm](#recommendation-algorithm)
14. [Setup & Installation](#setup--installation)
15. [Environment Variable Reference](#environment-variable-reference)
16. [API Endpoint Documentation](#api-endpoint-documentation)
17. [Database Initialization](#database-initialization)
18. [Testing Strategy & Execution](#testing-strategy--execution)
19. [Logging & Troubleshooting](#logging--troubleshooting)
20. [Architectural Decisions & Trade-offs](#architectural-decisions--trade-offs)
21. [Performance & Scalability Considerations](#performance--scalability-considerations)
22. [Future Improvements](#future-improvements)
23. [Project Status](#project-status)
24. [Author & Repository](#author--repository)

---

## Project Overview

This system decouples **high-throughput user interaction ingestion**, **asynchronous preference profile updates**, and **low-latency recommendation serving** into three independently deployable Python microservices communicating through Apache Kafka, backed by PostgreSQL and Redis.

## Real-World Problem Statement

Modern content platforms (news feeds, e-commerce catalogs, streaming services) must react immediately as users view items without letting database writes slow down incoming traffic or allowing heavy traffic spikes to degrade recommendation latency.

A synchronous monolith that updates preferences inside the click handler risks connection-pool exhaustion, tight coupling, and cascading failures. Separating ingestion, background processing, and read-optimized serving solves these challenges cleanly.

## Key Features

- **Decoupled Event Ingestion** (`POST /api/events/view`) returning `202 Accepted` immediately after queueing keyed events into Apache Kafka (`user_interactions`).
- **Apache Kafka in KRaft Mode** (no ZooKeeper dependency) with configurable partitions, idempotent producer, retries, and graceful shutdown flush.
- **Race-Condition-Safe Profile Updates** using a single atomic PostgreSQL CTE query with `FOR UPDATE` row locking and a `processed_events` idempotency guard inside the same transaction.
- **Safe Kafka Offset Management** with manual synchronous commits executed only after the PostgreSQL transaction commits (or after safely skipping malformed poison-pill messages).
- **Redis Cache-Aside Pattern** (`user:{user_id}:prefs`) with configurable TTL, best-effort cache invalidation on profile updates, and graceful PostgreSQL fallback if Redis is unavailable.
- **No Full-Catalog Scans**: Candidate retrieval filters directly in PostgreSQL using GIN-indexed `TEXT[]` overlap (`&&`) and bounded `LIMIT`.
- **Horizontally Scalable Viewed-Item Tracking** using Redis Sets (`user:{user_id}:viewed`) with TTL rather than local process memory.
- **Structured JSON Logging** across all three services with automatic redaction of sensitive keys.
- **Docker Compose Orchestration** of all 6 services with health checks and `condition: service_healthy` startup ordering.
- **Automated Testing Suite** covering unit tests for every microservice and a live cross-service end-to-end test script executed via `run_tests.sh`.

## Technology Stack

| Layer | Technology | Version | Purpose |
|---|---|---|---|
| Language | Python | 3.12 | Microservice implementation |
| REST Framework | FastAPI + Uvicorn | 0.115.6 / 0.34.0 | Event Ingestion & Recommendation APIs |
| Validation & Config | Pydantic + Pydantic Settings | 2.10.4 / 2.7.0 | Strict schema validation & 12-factor config |
| Message Broker | Apache Kafka (KRaft) | 3.9.0 | Durable event streaming (`user_interactions`) |
| Kafka Client | confluent-kafka | 2.6.1 | C-backed (`librdkafka`) producer, consumer, admin |
| Primary Database | PostgreSQL | 16 (alpine) | Users, items, JSONB preferences, idempotency log |
| DB Layer | SQLAlchemy + psycopg2-binary | 2.0.36 / 2.9.10 | Connection pooling & parameterized SQL transactions |
| Cache & State | Redis | 7 (alpine) | Preference cache-aside & shared viewed-item Sets |
| Testing | Pytest + httpx + requests | 8.3.4 / 0.28.1 | Unit, integration, and live E2E tests |
| Orchestration | Docker & Docker Compose | v2 | Containerized local stack with health checks |

## Architecture Overview

```mermaid
flowchart LR
    Client["Client Application"] -->|"POST /api/events/view<br/>(202 Accepted)"| Ingest["Event Ingestion API<br/>FastAPI :8000"]
    Ingest -->|"Keyed by user_id<br/>topic: user_interactions"| Kafka["Apache Kafka<br/>KRaft Broker :9092"]
    Kafka -->|"group: profile-update-group<br/>manual offset commit"| Worker["Profile Update Service<br/>Headless Worker"]
    Worker -->|"Atomic JSONB UPDATE<br/>+ processed_events"| PG[("PostgreSQL 16<br/>:5432")]
    Worker -.->|"DEL user:{id}:prefs<br/>(best-effort invalidation)"| Redis[("Redis 7<br/>:6379")]
    Client -->|"GET /api/recommendations/{user_id}<br/>(200 OK / 404)"| Rec["Recommendation API<br/>FastAPI :8001"]
    Rec -->|"1. Cache-Aside prefs<br/>2. Viewed Set (SMEMBERS/SADD)"| Redis
    Rec -->|"Fallback prefs &<br/>GIN-indexed candidate query"| PG
```

## Event & Recommendation Flows

### Asynchronous Event Ingestion & Profile Update Flow

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant I as Event Ingestion API
    participant K as Apache Kafka
    participant W as Profile Update Worker
    participant DB as PostgreSQL
    participant R as Redis

    C->>I: POST /api/events/view {user_id, item_id, timestamp}
    I->>I: Validate with Pydantic (400 if invalid)
    I->>K: Produce JSON event (key=user_id, acks=all, idempotent)
    I-->>C: 202 Accepted {status, event_id, topic}

    W->>K: Poll user_interactions
    K-->>W: Interaction message
    W->>W: Parse JSON & validate schema (skip poison pills)
    W->>DB: BEGIN -> check user/item -> insert processed_events -> FOR UPDATE atomic JSONB increment -> COMMIT
    W--)R: DEL user:{user_id}:prefs (best-effort)
    W->>K: Synchronous commit offset
```

### Recommendation Request Flow (Cache-Aside)

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant API as Recommendation API
    participant R as Redis
    participant DB as PostgreSQL

    C->>API: GET /api/recommendations/{user_id}
    API->>R: GET user:{user_id}:prefs
    alt Cache Hit
        R-->>API: JSON preference vector
    else Cache Miss or Redis Unavailable
        API->>DB: SELECT preferences FROM users WHERE user_id = ?
        alt User Missing
            DB-->>API: 0 rows
            API-->>C: 404 Not Found
        else User Found
            DB-->>API: JSONB preference vector
            API->>R: SETEX user:{user_id}:prefs <TTL> <json>
        end
    end
    API->>R: SMEMBERS user:{user_id}:viewed
    API->>DB: GIN-indexed SELECT ... WHERE categories && top_cats AND NOT (item_id = ANY(viewed)) LIMIT 50
    API->>API: Score, deduplicate, sort deterministically, take top 5
    API->>R: SADD user:{user_id}:viewed <ids> + EXPIRE
    API-->>C: 200 OK {user_id, recommendations, cache_hit}
```

## Database Schema & ER Diagram

```mermaid
erDiagram
    USERS {
        text user_id PK
        jsonb preferences "Default '{}'::jsonb, GIN indexed"
        timestamptz updated_at
    }
    ITEMS {
        text item_id PK
        text title
        text_array categories "GIN indexed"
        jsonb features "Default '{}'::jsonb, GIN indexed"
        timestamptz created_at
    }
    PROCESSED_EVENTS {
        text event_id PK
        text user_id
        text item_id
        timestamptz processed_at
    }
```

**Indexes** defined in [`scripts/seed_db.sql`](scripts/seed_db.sql):
- `idx_items_categories_gin` — GIN index on `items(categories)` accelerating `&&` overlap queries.
- `idx_items_features_gin` — GIN index on `items(features)`.
- `idx_users_preferences_gin` — GIN index on `users(preferences)`.
- `idx_processed_events_user_id` — B-tree index on `processed_events(user_id)`.

## Project Structure

```text
.
├── docker-compose.yml
├── .env.example
├── .gitignore
├── README.md
├── run_tests.sh
│
├── scripts/
│   ├── seed_db.sql                  # Schema, GIN indexes, 12 users, 25 items
│   └── test_e2e.py                  # Live cross-service E2E integration suite
│
├── shared/
│   ├── configuration/
│   │   └── settings.py              # Pydantic BaseSettings mixins
│   ├── schemas/
│   │   └── events.py                # Canonical event, response & error schemas
│   └── utilities/
│       └── logging.py               # Structured JSON logger with secret redaction
│
└── services/
    ├── event_ingestion_api/
    │   ├── Dockerfile
    │   ├── requirements.txt
    │   ├── src/
    │   │   ├── config.py
    │   │   ├── producer.py          # Singleton Kafka producer & topic bootstrap
    │   │   └── main.py              # FastAPI app (POST /api/events/view, GET /health)
    │   └── tests/
    │       └── test_event_ingestion.py
    │
    ├── profile_update_service/
    │   ├── Dockerfile
    │   ├── requirements.txt
    │   ├── src/
    │   │   ├── config.py
    │   │   ├── cache.py             # Best-effort Redis cache invalidation
    │   │   ├── db.py                # Atomic locked JSONB update + idempotency
    │   │   └── consumer.py          # Headless Kafka consumer worker
    │   └── tests/
    │       └── test_profile_update.py
    │
    └── recommendation_api/
        ├── Dockerfile
        ├── requirements.txt
        ├── src/
        │   ├── config.py
        │   ├── cache.py             # Redis cache-aside & viewed-item Set tracking
        │   ├── db.py                # GIN-indexed candidate retrieval repository
        │   ├── engine.py            # Deterministic ranking & session filtering
        │   └── main.py              # FastAPI app (GET /api/recommendations/{user_id})
        └── tests/
            └── test_recommendation_api.py
```

## Microservice Responsibilities

| Service | Port | Responsibility | Dependencies |
|---|---|---|---|
| **Event Ingestion API** | `8000` | Validates interaction payloads, generates `event_id`, publishes keyed JSON events to Kafka `user_interactions` | Kafka |
| **Profile Update Service** | *None* | Consumes Kafka events, isolates malformed payloads, atomically updates PostgreSQL JSONB preferences, invalidates Redis cache, commits offsets safely | Kafka, PostgreSQL, Redis |
| **Recommendation API** | `8001` | Serves ranked unviewed recommendations using Redis cache-aside, GIN-indexed candidate lookup, and Redis Set viewed tracking | PostgreSQL, Redis |

## Kafka Event Streaming Design

- **KRaft Mode**: `apache/kafka:3.9.0` acts as both controller and broker with zero ZooKeeper overhead.
- **Listeners**: Internal Docker listener `PLAINTEXT://kafka:9092` and host listener `PLAINTEXT_HOST://localhost:29092`.
- **Topic**: `user_interactions` (default `3` partitions, replication factor `1`), auto-created at producer startup via `AdminClient` (with broker auto-create fallback).
- **Partition Key**: `user_id` — guarantees per-user event ordering inside a partition.
- **Event Payload Schema**:

```json
{
  "event_id": "a7f2c0b2-5a32-4b88-9a21-6c4d9f5e8d10",
  "user_id": "user_001",
  "item_id": "item_002",
  "timestamp": "2026-12-20T10:15:30+00:00"
}
```

- **Producer Reliability**: Singleton long-lived `confluent_kafka.Producer` with `acks=all`, `enable.idempotence=True`, configurable retries/backoff, asynchronous delivery callback logging, and graceful `flush()` on shutdown.
- **Consumer Reliability**: `group.id=profile-update-group`, `auto.offset.reset=earliest`, `enable.auto.commit=False`. Malformed JSON and invalid schemas are logged and committed so poison-pill messages never crash or stall the consumer. Database outages exhaust retries, keep the offset uncommitted, and rewind the partition offset for safe retry.

## PostgreSQL JSONB & Concurrency Design

User preference vectors are stored in `users.preferences` (`JSONB`), allowing dynamic categories without schema migrations.

To prevent lost updates when multiple events for the same user execute concurrently:
1. All updates run inside a single SQLAlchemy transaction (`with engine.begin() as conn:`).
2. `processed_events` enforces idempotency (`ON CONFLICT (event_id) DO NOTHING`).
3. A single atomic CTE query fetches and counts item categories (`unnest(categories)`), acquires a row-level lock (`SELECT ... FROM users WHERE user_id = :user_id FOR UPDATE`), merges incremented scores into `preferences`, and updates `updated_at`.
4. Missing users or items are detected before mutating state and never recorded as processed.

## Redis Cache-Aside & Viewed-Item Tracking

- **Preference Cache Key**: `user:{user_id}:prefs` (JSON object, TTL `REDIS_CACHE_TTL`, default `3600`s).
- **Invalidation**: The Profile Update Service deletes `user:{user_id}:prefs` after committing an update (best-effort; TTL remains as a safety net).
- **Viewed-Item Set Key**: `user:{user_id}:viewed` (Redis Set, TTL `REDIS_VIEWED_TTL`, default `3600`s). Storing viewed items in Redis allows multiple horizontally scaled Recommendation API replicas to share session state consistently.
- **Resilience**: If Redis is temporarily unreachable, preference lookups fall back to PostgreSQL, corrupted cache entries are treated as misses, and viewed-item tracking degrades gracefully without causing 500 errors.

## Recommendation Algorithm

1. Retrieve the user's preference vector via Redis cache-aside (returning `404` if the user does not exist).
2. Read the user's previously returned `item_id`s from the Redis Set `user:{user_id}:viewed`.
3. Select the user's top categories sorted by `(-score, category_name)` (up to `TOP_CATEGORIES_LIMIT`, default `5`).
4. Query PostgreSQL using the GIN-indexed overlap operator:
   ```sql
   SELECT item_id, categories, features
   FROM items
   WHERE categories && CAST(:categories AS TEXT[])
     AND NOT (item_id = ANY(CAST(:excluded_ids AS TEXT[])))
   ORDER BY item_id
   LIMIT :limit;
   ```
5. Rank unique candidates deterministically by:
   - Total affinity score: $\sum_{c \in \text{categories}} \text{preferences}[c]$ (descending)
   - Number of matching preferred categories (descending)
   - `item_id` (ascending tie-breaker)
6. If fewer than `limit` items are found (e.g., cold-start user with `{}` preferences or exhausted top categories), run a bounded fallback query excluding already-viewed and already-selected items.
7. Record up to `5` returned item IDs in Redis Set `user:{user_id}:viewed` and return the JSON response.

## Setup & Installation

### Prerequisites

- **Docker Engine** & **Docker Compose v2**
- **Python 3.12+** with `requests`, `psycopg2-binary`, and `redis` (for running `scripts/test_e2e.py` from the host)
- **Bash** (macOS/Linux native, or Git Bash on Windows) for executing `run_tests.sh`

### Step-by-Step Local Setup

```bash
# 1. Clone the repository
git clone https://github.com/sucha6174/Content-Recommendation-Service-with-Apache-Kafka-and-Microservices.git
cd Content-Recommendation-Service-with-Apache-Kafka-and-Microservices

# 2. Create your local environment file (never commit .env)
cp .env.example .env

# 3. Build and start all 6 services, waiting until every service is healthy
docker compose up --build -d --wait

# 4. Verify container health status
docker compose ps
```

To stop the stack cleanly without deleting volumes:

```bash
docker compose down
```

To reset all persisted database/cache/Kafka volumes (re-runs `seed_db.sql`):

```bash
docker compose down -v
```

## Environment Variable Reference

See [`.env.example`](.env.example) for the complete template. Key variables:

| Variable | Default / Example | Description |
|---|---|---|
| `POSTGRES_DB` | `recommendation_db` | PostgreSQL database name |
| `POSTGRES_USER` | `rec_user` | PostgreSQL username |
| `POSTGRES_PASSWORD` | *(set in `.env`)* | PostgreSQL password (required; never hardcoded) |
| `POSTGRES_HOST` | `postgres` | PostgreSQL hostname inside Docker network |
| `POSTGRES_PORT` | `5432` | PostgreSQL container port |
| `POSTGRES_HOST_PORT` | `5432` | Optional host port mapping for PostgreSQL |
| `POSTGRES_POOL_SIZE` | `5` | SQLAlchemy connection pool size |
| `POSTGRES_MAX_OVERFLOW` | `10` | SQLAlchemy overflow connections |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Internal Kafka broker address |
| `KAFKA_HOST_PORT` | `29092` | Host-accessible Kafka listener port |
| `KAFKA_TOPIC` | `user_interactions` | Kafka topic for interaction events |
| `KAFKA_PARTITIONS` | `3` | Partition count for topic initialization |
| `KAFKA_REPLICATION_FACTOR` | `1` | Replication factor (local single broker) |
| `KAFKA_GROUP_ID` | `profile-update-group` | Kafka consumer group ID |
| `KAFKA_AUTO_OFFSET_RESET` | `earliest` | Consumer offset reset strategy |
| `KAFKA_PRODUCER_RETRIES` | `5` | Producer retry attempts |
| `REDIS_HOST` | `redis` | Redis hostname inside Docker network |
| `REDIS_PORT` | `6379` | Redis container port |
| `REDIS_HOST_PORT` | `6379` | Optional host port mapping for Redis |
| `REDIS_CACHE_TTL` | `3600` | Preference vector TTL (seconds) |
| `REDIS_VIEWED_TTL` | `3600` | Viewed-item Set TTL (seconds) |
| `API_PORT` | `8000` | Host port for Event Ingestion API |
| `RECOMMENDATION_API_PORT` | `8001` | Host port for Recommendation API |
| `LOG_LEVEL` | `INFO` | Logging verbosity across all services |
| `MAX_RECOMMENDATIONS` | `5` | Maximum items returned per recommendation call |
| `CANDIDATE_FETCH_LIMIT` | `50` | Max candidate rows retrieved per DB query |
| `DB_MAX_RETRIES` | `3` | Transient DB failure retry count in worker |
| `DB_RETRY_BACKOFF_SEC` | `0.5` | Base exponential backoff delay (seconds) |

## API Endpoint Documentation

### Event Ingestion API (`http://localhost:8000`)

Interactive OpenAPI docs: `http://localhost:8000/docs`

#### `POST /api/events/view`

Accepts a user interaction event, validates it, and publishes it to Kafka.

**Request:**

```bash
curl -X POST http://localhost:8000/api/events/view \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "user_001",
    "item_id": "item_002",
    "timestamp": "2026-12-20T10:15:30Z"
  }'
```

**Response (`202 Accepted`):**

```json
{
  "status": "accepted",
  "event_id": "a7f2c0b2-5a32-4b88-9a21-6c4d9f5e8d10",
  "topic": "user_interactions",
  "user_id": "user_001",
  "item_id": "item_002"
}
```

**Validation Error (`400 Bad Request`):**

```json
{
  "error": "Invalid request payload",
  "detail": [
    {
      "field": "body.timestamp",
      "message": "Input should be a valid datetime or date, input is too short",
      "type": "datetime_from_date_parsing"
    }
  ],
  "service": "event-ingestion-api"
}
```

#### `GET /health`

```bash
curl http://localhost:8000/health
```

```json
{
  "status": "healthy",
  "service": "event-ingestion-api",
  "kafka_topic": "user_interactions",
  "producer_ready": true
}
```

---

### Recommendation API (`http://localhost:8001`)

Interactive OpenAPI docs: `http://localhost:8001/docs`

#### `GET /api/recommendations/{user_id}`

Returns up to 5 personalized, unviewed item IDs. Optional query param: `limit` (`1..5`, default `5`).

**Request:**

```bash
curl http://localhost:8001/api/recommendations/user_001
```

**Response (`200 OK`):**

```json
{
  "user_id": "user_001",
  "recommendations": [
    "item_002",
    "item_004",
    "item_007",
    "item_001",
    "item_003"
  ],
  "cache_hit": false
}
```

**Unknown User (`404 Not Found`):**

```json
{
  "error": "User not found",
  "detail": "User 'unknown_user' does not exist.",
  "service": "recommendation-api"
}
```

#### `DELETE /api/recommendations/{user_id}/viewed`

Clears the user's viewed-item tracking Set in Redis.

```bash
curl -X DELETE http://localhost:8001/api/recommendations/user_001/viewed
```

```json
{
  "user_id": "user_001",
  "cleared": true
}
```

#### `GET /health`

```bash
curl http://localhost:8001/health
```

```json
{
  "status": "healthy",
  "service": "recommendation-api",
  "postgres": "up",
  "redis": "up"
}
```

## Database Initialization

PostgreSQL automatically mounts [`scripts/seed_db.sql`](scripts/seed_db.sql) into `/docker-entrypoint-initdb.d/seed_db.sql` on first volume creation. It creates the `users`, `items`, and `processed_events` tables, adds GIN/B-tree indexes, and idempotently seeds:

- **12 users** (`user_001`–`user_012`), including `user_012` with empty `{}` preferences for cold-start testing.
- **25 multi-category items** (`item_001`–`item_025`) spanning `technology`, `sports`, `entertainment`, `science`, `business`, and `lifestyle`.

## Testing Strategy & Execution

### Run the Full Suite

With the Docker Compose stack running and healthy:

```bash
chmod +x run_tests.sh
./run_tests.sh
```

`run_tests.sh` executes:
1. Unit tests inside `event_ingestion_api` container.
2. Unit tests inside `profile_update_service` container.
3. Unit tests inside `recommendation_api` container.
4. Live cross-service integration and end-to-end suite (`scripts/test_e2e.py`).

### Run Suites Individually

```bash
# Unit tests inside containers
docker compose exec -T event_ingestion_api pytest -v services/event_ingestion_api/tests
docker compose exec -T profile_update_service pytest -v services/profile_update_service/tests
docker compose exec -T recommendation_api pytest -v services/recommendation_api/tests

# Live end-to-end integration test
python3 scripts/test_e2e.py
```

The E2E script creates an isolated temporary user (`e2e_user_<random>`), validates ingestion (`202` and `400`), Kafka consumption, atomic updates under 6 concurrent POST requests, Redis cache miss/TTL/hit, recommendation relevance, Redis Set viewed-item exclusion, `404` handling, and cleans up its temporary data in a `finally` block.

## Logging & Troubleshooting

All services emit single-line structured JSON logs to stdout:

```json
{"timestamp":"2026-12-20T10:15:30.123456+00:00","level":"INFO","service":"event-ingestion-api","logger":"services.event_ingestion_api.src.main","message":"Interaction event accepted for publishing","event_id":"...","user_id":"user_001","item_id":"item_002","topic":"user_interactions"}
```

Common commands:

```bash
# Follow logs for a specific service
docker compose logs -f profile_update_service

# Inspect Kafka topic metadata
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic user_interactions

# Check PostgreSQL seeded counts
docker compose exec postgres psql -U rec_user -d recommendation_db -c "SELECT count(*) FROM users; SELECT count(*) FROM items;"

# Inspect Redis cached keys
docker compose exec redis redis-cli KEYS "user:*"
```

## Architectural Decisions & Trade-offs

| Decision | Benefit | Trade-off |
|---|---|---|
| Event-driven Kafka backbone | Decouples write spikes from DB throughput; buffers failures durably | Introduces eventual consistency (typically milliseconds) and broker ops complexity |
| KRaft mode instead of ZooKeeper | Simpler topology, fewer containers, lower memory footprint | Requires KRaft listener/quorum configuration |
| Keyed partitioning by `user_id` + `FOR UPDATE` DB lock | Preserves per-user order and eliminates lost updates across parallel workers | Slight per-user row lock contention during extreme single-user bursts |
| `processed_events` idempotency table | Prevents double-incrementing on Kafka at-least-once redelivery | Extra storage/index row per processed event (needs retention policy in production) |
| Redis Cache-Aside + best-effort invalidation | Sub-millisecond reads + quick freshness after profile updates | Cache misses hit DB after updates until repopulated |
| Redis Sets for viewed tracking | Enables horizontal scaling of stateless Recommendation API replicas | Bounded session TTL (`REDIS_VIEWED_TTL`) rather than permanent impression history |

## Performance & Scalability Considerations

- **Event Ingestion API**: Stateless; scale horizontally behind a load balancer while reusing one singleton producer per worker process.
- **Profile Update Service**: Scale consumer replicas up to `KAFKA_PARTITIONS` within `profile-update-group` to increase throughput without duplicating work.
- **Recommendation API**: Stateless; scale horizontally while sharing both preference cache and viewed-item Sets in Redis.
- **PostgreSQL Candidate Retrieval**: Uses GIN index overlap (`categories && ...`) and bounded `LIMIT` to avoid full-table scans on every request.

## Future Improvements

- Add Schema Registry with Avro/Protobuf for strict message schema evolution.
- Add a Dead Letter Queue (DLQ) topic for poison-pill messages to enable offline inspection and replay.
- Add periodic retention cleanup / partitioning for `processed_events`.
- Expose Prometheus metrics (request latency, cache hit ratio, consumer lag) and Grafana dashboards.
- Evolve rule-based ranking toward hybrid/collaborative filtering or vector similarity (`pgvector`).

## Project Status

Local development, container orchestration, unit tests, integration tests, and end-to-end verification are complete. Cloud deployment is intentionally out of scope for this repository.

## Author & Repository

- **GitHub Account**: [@sucha6174](https://github.com/sucha6174)
- **Repository**: [Content-Recommendation-Service-with-Apache-Kafka-and-Microservices](https://github.com/sucha6174/Content-Recommendation-Service-with-Apache-Kafka-and-Microservices)
