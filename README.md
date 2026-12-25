# Payment Notification Engine

An event-driven backend that records payment activity and notifies users about it. Each payment state change is published to Kafka once, and independent consumers react to it: one writes the audit ledger, one sends notifications, one pushes live updates, and so on.

Built with Java 17, Spring Boot 3.3, Apache Kafka, Redis and PostgreSQL.

## How it works

```
Client ──▶ REST API ──▶ Kafka: payment.events ──┬──▶ ledger-cg ─────────▶ PostgreSQL
                                                ├──▶ notification-cg ───▶ email / SMS
                                                └──▶ websocket-cg ──────▶ Redis pub/sub
                                                          │
                                            fails 3 times │
                                                          ▼
                                                Kafka: payment.dlq ─────▶ reconciliation-cg
```

- **Ordering:** events are keyed by `paymentId`, so all events for one payment stay in order on one partition.
- **Duplicates:** Kafka can deliver a message more than once. Every event carries an `idempotencyKey` that consumers use to skip repeats.
- **Failures:** an event that fails 3 times goes to `payment.dlq`, along with the error and the consumer group that gave up.
- **Audit trail:** the ledger is append-only. Rows are never updated or deleted.

## Status

| Part | Status |
|---|---|
| Data models and local infrastructure | Done |
| Kafka producer and topic creation | Done |
| REST API | Planned |
| `ledger-cg` | Planned |
| `notification-cg` | Planned |
| `websocket-cg` | Planned |
| Retries, dead-letter queue and `reconciliation-cg` | Planned |

## Payment states

```
INITIATED ──▶ PROCESSING ──┬──▶ SUCCESS ──┬──▶ REFUNDED
                           │              └──▶ DISPUTED
                           └──▶ FAILED
```

A payment can have several refunds or disputes, for example two partial refunds.

## Running locally

You need JDK 17 or later, Maven and Docker.

```bash
docker compose up -d      # Kafka :9092, Redis :6379, PostgreSQL :5432
mvn spring-boot:run       # app on http://localhost:8080
```

The credentials in `docker-compose.yml` and `application.yml` are for local development only.

## Tests

```bash
mvn test
```

The tests start an in-memory Kafka broker, so Docker isn't needed.

## Project layout

```
docker-compose.yml                  local Kafka, Redis and PostgreSQL
src/main/resources/application.yml  app settings, topic names, retry policy
src/main/java/com/paymentengine/
  config/                           typed settings, topic creation
  producer/                         publishes events to Kafka
  model/                            event, ledger entity, dead-letter wrapper
```
