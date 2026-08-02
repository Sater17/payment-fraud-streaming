# AGENTS.md - Project working memory

This file is the persistent handoff for Codex and other coding agents working in this repository.
Read it before changing the project. Keep it accurate, update **Last reviewed**, and append a short
entry to **Work log** after every material task. Never report a check as passing unless it was run.

## Last reviewed

- Date: 2026-08-02 (Asia/Saigon)
- Review scope: all Python source, tests, SQL, Docker/Compose, Flink, Spark/Iceberg, and monitoring config.
- Repository state: Git/CI/CD bootstrap is in progress; see the latest work-log entry.
- No application runtime code was changed during the CI/CD bootstrap.

## What this project is

A portfolio/demo real-time payment-fraud pipeline:

```text
producer -> Redpanda/Kafka `payments` -> Flink keyed fraud job
                                      -> `payments-enriched` -> sinker -> PostgreSQL -> Streamlit
                                      -> `fraud-alerts` ------^                |
                                                                 Spark -> Iceberg/MinIO

Redpanda/Flink/producer/sinker metrics -> Prometheus -> Grafana
```

The active `docker-compose.yml` path uses `flink/fraud_job.py` plus
`src/fraud_stream/sinker.py`. `src/fraud_stream/detector.py` is a separate Python detector that
writes directly to PostgreSQL, but Compose does not currently start it. Do not assume both
detectors run together.

## Component map

- `src/fraud_stream/producer.py`: generates normal traffic and periodic synthetic fraud; Kafka key
  is `card_id`.
- `src/fraud_stream/models.py`: Pydantic payment/alert models used by the Python detector.
- `src/fraud_stream/engine.py`: testable in-memory event-time rule engine used only by the Python
  detector.
- `src/fraud_stream/detector.py`: validates input, evaluates `FraudEngine`, writes transactions and
  alerts in one PostgreSQL transaction, and routes invalid events to `payments-dlq`.
- `flink/fraud_job.py`: active stateful detector; keys by `card_id`, checkpoints every 10 seconds,
  uses a 120-second bounded-out-of-orderness watermark, and emits enriched events plus alert side
  output.
- `src/fraud_stream/sinker.py`: consumes both Flink output topics and performs idempotent PostgreSQL
  upserts before synchronously committing Kafka offsets.
- `sql/init.sql`: `transactions` and `fraud_alerts` schema and indexes.
- `src/fraud_stream/dashboard.py`: Streamlit dashboard querying PostgreSQL; refreshes every 5 seconds.
- `lakehouse/streaming.py`: Spark Structured Streaming Bronze/Silver/Gold Iceberg pipeline on MinIO.
- `monitoring/`: Prometheus scrape config and provisioned Grafana dashboard.
- `tests/test_engine.py`: six unit tests for the standalone Python rule engine.

## Event and fraud contracts

Required payment fields are `event_id`, `event_time`, `account_id`, `card_id`, `amount`, `currency`,
`merchant_id`, `country`, and `ip_address`. Enriched events add `is_suspicious`. Alerts contain
`event_id`, `rule_name`, `severity`, and `reason`.

Default rules documented and implemented are:

- `high_amount`: amount >= 2000, severity `high`.
- `velocity`: at least 6 card transactions within 60 seconds, severity `high`.
- `small_then_large`: amount <= 2 followed by amount >= 1000 within 10 minutes, severity `critical`.
- `card_shared_accounts`: one card used by at least 3 accounts within 10 minutes, severity `critical`.

Idempotency keys are PostgreSQL `transactions.event_id` and
`fraud_alerts(event_id, rule_name)`. Kafka partitioning by `card_id` is essential for keyed state.

## Local operations

- Start stack: `docker compose up --build`
- Stop stack: `docker compose down`
- Destructively remove persisted Compose volumes: `docker compose down -v` (only with explicit user
  intent).
- Unit tests: set `PYTHONPATH=src`, install `requirements-dev.txt`, then run `pytest -q`.
- Load test: `docker compose run --rm producer python -m fraud_stream.loadgen --brokers redpanda:9092 --rate 1000 --duration 60`
- Main ports: Streamlit 8501, Redpanda Console 8080, Flink 8081, Grafana 3000,
  Prometheus 9090, MinIO Console 9001, PostgreSQL host port 5433.

## Known realities and follow-up risks

These are observations, not yet fixed:

1. README claims schema validation and a dead-letter topic, but the active Flink job directly
   `json.loads` input and has no DLQ path. Those features exist only in `detector.py`.
2. Compose passes configurable rule values, but the Flink job only reads `HIGH_AMOUNT` and
   `VELOCITY_COUNT`. Broker/topic names and the other thresholds/windows are hard-coded in
   `flink/fraud_job.py`.
3. The standalone `FraudEngine` stores history in insertion order. Out-of-order events can make its
   left-edge eviction incomplete because it assumes the deque is event-time sorted.
4. `sinker.py` consumes enriched transactions and alerts from separate topics while alerts have a
   PostgreSQL foreign key to transactions. An alert can arrive first and retry; carefully verify
   offset behavior and starvation under that race before calling the sink exactly-once.
5. The Spark Gold job appends per-microbatch hourly aggregates. Multiple rows for the same
   hour/country are possible; it is not a cumulative upsert.
6. The generator declares 120 cards but normal traffic maps only the first 100 cards from the 100
   accounts.
7. Infrastructure is demo-grade: credentials are committed defaults and there is no Schema
   Registry, TLS/SASL, secrets manager, durable remote Flink checkpoint store, or reconciliation.

## Verification status

On 2026-08-02 neither Docker nor a Python/`py` executable was available in the agent shell, so
`docker compose config` and `pytest` were **not run**. Static reading is complete, but runtime claims
must be verified in an environment with those tools before relying on them.

## Working protocol for future agents

1. Read this file and `README.md`, then inspect files relevant to the requested change.
2. Treat `docker-compose.yml` as the source of truth for which runtime path is active.
3. Preserve Kafka keying by `card_id`, database idempotency, and offset-after-database-commit order.
4. If changing fraud rules, keep README, Compose env vars, Flink logic, Python `RuleConfig`, and tests
   aligned, or explicitly document why they differ.
5. Run the smallest relevant unit tests and Compose validation; record exact results below.
6. Update stale sections of this file and append a dated work-log entry describing files changed,
   decisions made, checks run, failures, and the next unresolved action.

## Work log

### 2026-08-02 - Git and CI/CD bootstrap

- Added GitHub Actions CI for Python tests, source compilation, Compose validation, and builds of
  both Dockerfiles.
- Added tag/manual CD that publishes application and Flink images to GHCR using the ephemeral
  `GITHUB_TOKEN`; no long-lived registry secret is required.
- Added `.dockerignore` and documented the release flow in `README.md`.
- Local verification remains unavailable because Docker and Python launchers are absent. GitHub
  Actions is expected to provide both tools; record its first run result here.
- Remote GitHub repository creation/push and the first release tag remain follow-up actions until
  GitHub authentication and repository visibility are confirmed.

### 2026-08-02 - Initial repository review

- Read the complete repository structure and source/config files.
- Documented active architecture, data contracts, operational commands, and seven follow-up risks.
- Created this persistent memory file; made no application-code changes.
- Verification blocked locally because Docker and Python launchers were unavailable.
