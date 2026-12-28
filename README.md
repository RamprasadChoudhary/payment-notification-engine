# Payment Notification Engine

An event-driven backend that records payment activity and notifies users about it. Each payment state change is published to Kafka once, and independent consumers react to it: one writes the audit ledger, one sends notifications, one pushes live updates, and so on.

Built with Java 17, Spring Boot 3.3, Apache Kafka, Redis and PostgreSQL.

For how each part works inside, see the [technical guide](docs/technical-guide.md).

## How it works

```
Client ──▶ REST API ──▶ Kafka: payment.events ──┬──▶ ledger-cg ─────────▶ PostgreSQL
                                                ├──▶ notification-cg ───▶ email / SMS
                                                └──▶ websocket-cg ──────▶ Redis pub/sub ──▶ WebSocket clients
                                                          │
                                            fails 3 times │
                                                          ▼
                                                Kafka: payment.dlq ─────▶ reconciliation-cg
```

- **Ordering:** events are keyed by `paymentId`, so all events for one payment stay in order on one partition.
- **Duplicates:** Kafka can deliver a message more than once. Every event carries an `idempotencyKey` that consumers use to skip repeats.
- **Failures:** an event that fails 3 times goes to `payment.dlq`, along with the error and the consumer group that gave up.
  Retries wait 5 and then 10 seconds. Messages that can never succeed, such as invalid JSON, go there without retries.
- **Recovery:** `reconciliation-cg` reads `payment.dlq`. It replays ledger writes and notifications that failed because PostgreSQL or Redis was down, once they are back. It saves everything else to the `unresolved_failure` table for someone to check.
- **Notifications:** `notification-cg` tells users about successful and failed payments, refunds and disputes. Redis remembers what was sent on each channel, so a retry doesn't repeat it. In rare cases, such as a crash right after sending, a message can still go out twice.
- **Live updates:** `websocket-cg` passes each event through Redis pub/sub, so it reaches clients connected to any app instance. Updates are not retried; a client that reconnects gets the full history from the ledger.
- **Audit trail:** the ledger is append-only. Rows are never updated or deleted.

## Status

| Part | Status |
|---|---|
| Data models and local infrastructure | Done |
| Kafka producer and topic creation | Done |
| REST API | Done |
| Razorpay webhook | Done; not yet tried with a real Razorpay account |
| API key authentication | Done |
| `ledger-cg` | Done |
| `notification-cg` | Email done; SMS is only logged until a provider is chosen |
| `websocket-cg` | Done |
| Retries and dead-letter queue | Done |
| `reconciliation-cg` | Done |

## Payment states

```
INITIATED ──▶ PROCESSING ──┬──▶ SUCCESS ──┬──▶ REFUNDED
                           │              └──▶ DISPUTED
                           └──▶ FAILED
```

A payment can have several refunds or disputes, for example two partial refunds. With Razorpay, a `FAILED` payment can still become a `SUCCESS`, because the customer can try again or the bank can confirm late.

## Running locally

You need JDK 17 or later, Maven and Docker.

```bash
docker compose up -d      # Kafka :9092, Redis :6379, PostgreSQL :5432, Mailpit :8025
export PAYMENTENGINE_APIKEYS_LOCAL=$(openssl rand -hex 32)   # the key for your requests
mvn spring-boot:run       # app on http://localhost:8080
```

The credentials in `docker-compose.yml` and `application.yml` are for local development only.

To call the app from another terminal, set `PAYMENTENGINE_APIKEYS_LOCAL` there to the same value.

## Running in production

```bash
docker build -t payment-notification-engine .
docker run --env-file prod.env -p 8080:8080 payment-notification-engine
```

The image uses the `prod` profile, which takes its settings from environment variables. If a required one is missing, the app stops and names it. Keep the values in your host's secret store, not in this repository.

| Variable | Required | Meaning |
|---|---|---|
| `DATABASE_JDBC_URL` | Yes | For example `jdbc:postgresql://<host>:5432/<database>?sslmode=require`. Hosts often show it as `postgres://…`, which doesn't work here |
| `DATABASE_USERNAME`, `DATABASE_PASSWORD` | Yes | |
| `KAFKA_BOOTSTRAP_SERVERS` | Yes | |
| `KAFKA_SASL_JAAS_CONFIG` | With a Kafka login | For example `org.apache.kafka.common.security.plain.PlainLoginModule required username="…" password="…";` |
| `KAFKA_SECURITY_PROTOCOL`, `KAFKA_SASL_MECHANISM` | No | `SASL_SSL` and `PLAIN` by default |
| `REDIS_HOST` | Yes | |
| `REDIS_PORT`, `REDIS_USERNAME`, `REDIS_PASSWORD` | No | Port 6379 and no login by default |
| `REDIS_SSL` | No | `true` by default |
| `MAIL_HOST`, `MAIL_USERNAME`, `MAIL_PASSWORD` | Yes | The server must support STARTTLS |
| `MAIL_PORT` | No | 587 by default |
| `EMAIL_FROM` | Yes | The sender address, which your mail provider must accept |
| `ALERT_EMAIL_TO` | Yes | Who is told about [problems that need a person](#alerts) |
| `PAYMENTENGINE_APIKEYS_<CLIENT>` | For API access | See [Authentication](#authentication) |
| `PAYMENTENGINE_RAZORPAY_WEBHOOKSECRETS` | For Razorpay | See [Razorpay webhook](#razorpay-webhook) |
| `PORT` | No | 8080 by default |

- **HTTPS:** the app serves plain HTTP, so put it behind your host's HTTPS proxy.
- **Health checks:** use a TCP check on the port. HTTP checks get a `401`, because every path needs an API key.
- **Database tables:** the app applies new [migrations](#changing-the-database) at startup, so its database user needs permission to create and change tables.

## API

The payment endpoints return `202 Accepted` once Kafka has stored the event. Invalid input returns `400` with the reasons, and `503` means Kafka or the database is unavailable, so try again later.

### Authentication

Every request, including WebSocket connections, needs an API key in the `X-API-Key` header. Without a valid one the answer is `401`. Only the [Razorpay webhook](#razorpay-webhook) works without a key; it checks a signature instead.

- **Adding a client:** set `PAYMENTENGINE_APIKEYS_<CLIENT>` to at least 32 random characters, for example from `openssl rand -hex 32`, and restart. With no keys set, every request is rejected.
- **Changing a key:** add the new one under a second name, move the client over, then remove the old one.
- **Access:** every key can do everything, for every payment and every user's contact details. Keys are for your own backend services, so never put one in a browser or mobile app.
- **HTTPS:** the app itself serves plain HTTP. Put it behind HTTPS in production, or keys can be read on the way.

### Create a payment

```bash
curl -X POST http://localhost:8080/api/payments \
  -H "X-API-Key: $PAYMENTENGINE_APIKEYS_LOCAL" \
  -H 'Content-Type: application/json' \
  -d '{"userId": "usr_1", "amount": 1500.50, "currency": "INR", "gateway": "razorpay", "metadata": {"orderId": "ord_1"}}'
```

This publishes `PAYMENT_INITIATED` and returns the new `paymentId`. Each call creates a new payment, so retrying a request can create a second one.

### Add an event to a payment

For testing, and for gateways without a webhook of their own here. It doesn't check that the payment exists or that the state change is allowed.

```bash
curl -X POST http://localhost:8080/api/payments/<paymentId>/events \
  -H "X-API-Key: $PAYMENTENGINE_APIKEYS_LOCAL" \
  -H 'Content-Type: application/json' \
  -d '{"eventType": "PAYMENT_REFUNDED", "referenceId": "rfnd_1", "userId": "usr_1", "amount": 500, "currency": "INR", "gateway": "razorpay"}'
```

`eventType` is one of `PAYMENT_PROCESSING`, `PAYMENT_SUCCESS`, `PAYMENT_FAILED`, `PAYMENT_REFUNDED` or `PAYMENT_DISPUTED`. Refunds and disputes need a `referenceId` that is unique within the payment. `gatewayTxnId` and `metadata` are optional.

### Save a user's contact details

Tells the app where to send a user's notifications. Call it when a user signs up or changes their details.

```bash
curl -X PUT http://localhost:8080/api/users/usr_1/contact \
  -H "X-API-Key: $PAYMENTENGINE_APIKEYS_LOCAL" \
  -H 'Content-Type: application/json' \
  -d '{"email": "usr_1@example.com", "phone": "+919876543210"}'
```

This replaces everything saved for the user, so leaving out `email` or `phone` removes it. At least one is required, and `phone` must be in international format. The response shows what is now saved.

To remove a user's details, send `DELETE` to the same address. It returns `204`, even if nothing was saved.

## Razorpay webhook

Razorpay reports what happens to a payment to `POST /webhooks/razorpay`.

| Razorpay event | Recorded as |
|---|---|
| `payment.authorized` | `PAYMENT_PROCESSING` |
| `payment.captured` | `PAYMENT_SUCCESS` |
| `payment.failed` | `PAYMENT_FAILED` |
| `refund.processed` | `PAYMENT_REFUNDED` |
| `payment.dispute.created` | `PAYMENT_DISPUTED` |

To set it up:

1. Create a secret with `openssl rand -hex 32` and set it as `PAYMENTENGINE_RAZORPAY_WEBHOOKSECRETS`. Without one, every webhook is rejected.
2. In the Razorpay Dashboard, add a webhook with the address `https://<your domain>/webhooks/razorpay`, the same secret and the five events above.
3. For each payment, first call `POST /api/payments`, then put the returned `paymentId` in the `notes` of the Razorpay payment, for example in the Checkout options: `notes: {paymentId: "pay_…"}`.

- **Checks:** the payment must be in the ledger with the same amount and currency. If not, the webhook is acknowledged but only logged, because notes can be changed in the customer's browser. This also rules out partial payments, and fees added on top of the amount.
- **Repeats:** Razorpay can send an event twice or out of order. Repeats are skipped. If the app can't store an event, it answers `503`, and Razorpay tries again for up to 24 hours.
- **Changing the secret:** set the new and the old one, separated by a comma, and remove the old one after 24 hours.

## Notifications

Events carry only a `userId`, so `notification-cg` looks up the address in the `user_contact` table. Users who aren't in it get no notification, and a warning is logged. Your own services fill it through the [contact endpoint](#save-a-users-contact-details).

To try it, save a contact for `usr_1`, then send a `PAYMENT_SUCCESS` event for `usr_1` and open http://localhost:8025. Mailpit catches every email locally, so nothing reaches a real inbox. To send real email, set `spring.mail.*` and `payment-engine.notifications.email-from`.

Events older than 24 hours are still recorded in the ledger, but users aren't notified about them. This avoids messages about old payments when `notification-cg` runs for the first time or catches up after a long outage. Change the limit with `payment-engine.notifications.max-age`.

If the mail server or SMS provider keeps failing, the notification is saved to `unresolved_failure` and not sent again automatically.

To add an SMS provider, replace `LoggingSmsSender` with another `NotificationSender`.

## Live updates

Connect to `ws://localhost:8080/ws/payments/<paymentId>` to follow a payment. You first get everything already in the ledger, then each new event as it happens:

```json
{"eventId": "…", "paymentId": "pay_…", "eventType": "PAYMENT_SUCCESS", "amount": 1500.50, "currency": "INR", "referenceId": null, "timestamp": "2026-01-01T10:00:00Z"}
```

For example, with Node.js: `npx wscat -H "X-API-Key: $PAYMENTENGINE_APIKEYS_LOCAL" -c ws://localhost:8080/ws/payments/<paymentId>`

- The same event can arrive twice, so ignore an `eventId` you have already seen.
- Reconnect if the connection closes. The server closes it if live updates can't be started, for example when Redis is down.
- Browsers can't connect directly, because they can't send the `X-API-Key` header on a WebSocket. Connect from your backend and pass the updates on.

## Changing the database

Flyway creates and changes the tables with the SQL files in `src/main/resources/db/migration`, and records in `flyway_schema_history` which ones have run. To change a table, add a file with the next number, such as `V2__add_payment_country.sql`, and update the entity to match. The app doesn't start if the two don't fit.

Never edit a file that is already merged: databases that ran the old version would refuse to start.

## Tests

```bash
mvn test
```

The tests start their own Kafka, PostgreSQL, Redis and mail servers, so Docker isn't needed.

GitHub Actions runs them on every pull request and on every push to `main`, and checks that the Docker image builds and starts.

## Alerts

When a customer has paid twice, or an event could not be processed or repaired, the app emails `payment-engine.alerts.email-to` (`ALERT_EMAIL_TO` in production). It checks every 15 minutes and puts everything new in one email. Each problem is reported once, without reminders. If the mail server is down, the app tries again every 15 minutes.

Locally, these emails go to Mailpit too. The next two sections show how to look up the details.

## Inspecting failed messages

```bash
docker exec payment-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic payment.dlq --from-beginning
```

Each message holds the original event, the consumer group that failed, the error and the number of attempts. To list the failures that need a person:

```bash
docker exec payment-postgres psql -U payment_user -d payment_engine \
  -c "SELECT id, recorded_at, failed_consumer_group, error_code, envelope FROM unresolved_failure ORDER BY id"
```

## Finding double payments

If a customer pays twice for the same `paymentId`, the ledger keeps the first success and the second goes to `duplicate_payment`. The app logs `Needs a refund` but doesn't refund anything itself. To list those not fully refunded yet:

```bash
docker exec payment-postgres psql -U payment_user -d payment_engine -c "
  SELECT d.payment_id, d.user_id, d.amount, d.currency, d.gateway, d.gateway_txn_id, d.recorded_at
  FROM duplicate_payment d
  WHERE d.amount > (SELECT coalesce(sum(r.amount), 0) FROM payment_ledger r
                    WHERE r.event_type = 'PAYMENT_REFUNDED'
                      AND r.gateway = d.gateway AND r.gateway_txn_id = d.gateway_txn_id)
  ORDER BY d.id"
```

Refund the `gateway_txn_id` shown, for example in the Razorpay Dashboard. It leaves this list once Razorpay reports the refund.

## Project layout

```
Dockerfile                          production image
docs/technical-guide.md             how each part works
docker-compose.yml                  local Kafka, Redis, PostgreSQL and Mailpit
src/main/resources/application.yml  app settings, topic names, retry policy
src/main/resources/application-prod.yml  settings from environment variables
src/main/resources/db/migration/    database changes, applied in order
src/main/java/com/paymentengine/
  alert/                            emails a person about problems
  api/                              REST endpoints and request validation
  config/                           typed settings, API keys, topic creation
  dlq/                              moves failed messages to payment.dlq
  ledger/                           ledger-cg: writes events to PostgreSQL
  notification/                     notification-cg: sends email and SMS
  producer/                         publishes events to Kafka
  reconciliation/                   reconciliation-cg: replays or records failures
  webhook/                          receives payment updates from Razorpay
  websocket/                        websocket-cg: pushes live updates to clients
  model/                            events, database entities, dead-letter wrapper
```
