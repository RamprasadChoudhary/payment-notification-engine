# Technical guide

How the Payment Notification Engine works inside: each service, what it reads and writes, and what happens when something fails. It is for developers who will change, run or debug the project.

For setup commands, API examples and the list of production variables, see the [README](../README.md).

**Contents**

1. [Overview](#1-overview)
2. [The payment event](#2-the-payment-event)
3. [Services that accept requests](#3-services-that-accept-requests): API key check, payments API, contacts API, Razorpay webhook, live updates
4. [Services that process events](#4-services-that-process-events): `ledger-cg`, `notification-cg`, `websocket-cg`, `reconciliation-cg`
5. [Failure handling](#5-failure-handling)
6. [Data storage](#6-data-storage)
7. [Configuration and security](#7-configuration-and-security)
8. [Build, tests and deployment](#8-build-tests-and-deployment)
9. [Known limits](#9-known-limits)
10. [Common changes](#10-common-changes)

## 1. Overview

The system records what happens to a payment and tells people about it. Every change, such as "payment succeeded", is one **event**. The event is stored in Kafka once, and several consumers each do their own job with it.

It is **one Spring Boot application**, not a set of separately deployed services. "Service" in this guide means a part of that application with its own job. The consumers are still independent: each has its own Kafka consumer group, so a slow mail server does not delay the ledger.

```mermaid
flowchart LR
    Backend[Your backend] -->|API key| API[Payments API]
    Razorpay -->|signature| Hook[Razorpay webhook]
    API --> Events[(Kafka: payment.events)]
    Hook --> Events
    Events --> Ledger[ledger-cg]
    Events --> Notify[notification-cg]
    Events --> Push[websocket-cg]
    Ledger --> PG[(PostgreSQL)]
    Notify --> Out[Email / SMS]
    Push --> Redis[(Redis pub/sub)]
    Redis --> Clients[WebSocket clients]
    Ledger -.->|gives up| DLQ[(Kafka: payment.dlq)]
    Notify -.->|gives up| DLQ
    Push -.->|gives up| DLQ
    DLQ --> Recon[reconciliation-cg]
    Recon --> PG
    Recon --> Out
```

| Technology | Used for |
|---|---|
| Java 17, Spring Boot 3.3 | The application |
| Apache Kafka | Stores events and delivers them to every consumer |
| PostgreSQL 16 | Ledger, user contacts, double payments, failures that need a person |
| Redis 7 | Remembering sent notifications; passing live updates between app instances |
| SMTP server | Email. Locally this is Mailpit, which catches everything |

### A payment from start to finish

```mermaid
sequenceDiagram
    participant B as Your backend
    participant A as Payments API
    participant K as Kafka
    participant L as ledger-cg
    participant R as Razorpay
    participant N as notification-cg
    B->>A: POST /api/payments
    A->>K: PAYMENT_INITIATED
    A-->>B: 202 with paymentId
    K->>L: write the first ledger row
    Note over B,R: Customer pays. The checkout puts paymentId in the notes
    R->>A: webhook payment.captured
    A->>L: look up the payment, compare amount and currency
    A->>K: PAYMENT_SUCCESS
    A-->>R: 200
    K->>L: write the second ledger row
    K->>N: send the email
```

## 2. The payment event

Defined in [PaymentEvent](../src/main/java/com/paymentengine/model/PaymentEvent.java). This is the message every consumer receives.

| Field | Meaning |
|---|---|
| `eventId` | Unique ID of this event |
| `paymentId` | The payment it belongs to, `pay_` followed by a UUID. Also the Kafka message key |
| `userId` | Who paid |
| `amount`, `currency` | Exact decimal and 3-letter code. For a refund or dispute, the refunded or disputed amount |
| `eventType` | What happened, see below |
| `gateway`, `gatewayTxnId` | The payment provider and its own payment ID |
| `referenceId` | The refund or dispute ID. Empty for other types |
| `idempotencyKey` | Identifies what happened, so a repeat can be recognised |
| `schemaVersion` | Version of this message format |
| `timestamp` | When it happened. Webhook events use Razorpay's time, API events the time of the request |
| `metadata` | Extra details as JSON |

### Event types

| Type | Meaning | User is notified | Can repeat |
|---|---|---|---|
| `PAYMENT_INITIATED` | Payment created | No | No |
| `PAYMENT_PROCESSING` | Provider has authorised it | No | No |
| `PAYMENT_SUCCESS` | Money received | Yes | No |
| `PAYMENT_FAILED` | Declined | Yes | No |
| `PAYMENT_REFUNDED` | Full or partial refund | Yes | Yes |
| `PAYMENT_DISPUTED` | Customer's bank opened a dispute | Yes | Yes |

The normal order is initiated, processing, then success or failed. Refunds and disputes follow a success. **The application does not enforce this order.** With Razorpay, a failed payment can also succeed later, because the customer can try again.

### Two rules everything relies on

**Order.** `paymentId` is the message key, so all events of one payment land on the same partition and are read in the order they were stored. Events of different payments have no fixed order.

**Repeats are safe.** Kafka and Razorpay can both deliver something twice. The idempotency key is `{paymentId}_{eventType}`, plus `_{referenceId}` for refunds and disputes. The same event sent again gets the same key, and consumers skip it. This is also why refunds and disputes must have a `referenceId`: without one, a second partial refund would look like a repeat of the first.

## 3. Services that accept requests

### 3.1 API key check

[ApiKeyFilter](../src/main/java/com/paymentengine/config/ApiKeyFilter.java) runs before every request, including WebSocket connections.

1. It reads the `X-API-Key` header and compares it with every configured key. The comparison takes the same time wherever a wrong key differs, so timing does not help to guess one.
2. A known key lets the request through. Anything else gets `401`.
3. The only exception is the exact path `/webhooks/razorpay`, which checks a signature instead. Other spellings of that path, such as with a trailing slash, still need a key.

Because the filter covers all paths, a new endpoint is protected without extra work. With no keys configured, every request is rejected. A key shorter than 32 characters stops the app at startup.

### 3.2 Payments API

[PaymentController](../src/main/java/com/paymentengine/api/PaymentController.java)

| Endpoint | What it does |
|---|---|
| `POST /api/payments` | Creates a `paymentId` and publishes `PAYMENT_INITIATED` |
| `POST /api/payments/{paymentId}/events` | Publishes any other event by hand, for testing or for providers without a webhook here |

For each request it validates the body, builds the event, and hands it to [PaymentEventProducer](../src/main/java/com/paymentengine/producer/PaymentEventProducer.java). The producer **waits until Kafka confirms** the event is stored. Only then does the client get `202 Accepted`. So a `202` means the event is safe, but consumers may not have processed it yet.

If Kafka is down, the client gets `503` after about 20 seconds at most.

Things to know:

- `POST /api/payments` creates a new payment every time. A client that retries after a timeout can create two.
- The events endpoint does not check that the payment exists or that the change makes sense.

### 3.3 Contacts API

[UserContactController](../src/main/java/com/paymentengine/api/UserContactController.java)

| Endpoint | What it does |
|---|---|
| `PUT /api/users/{userId}/contact` | Saves an email, a phone number or both. Returns what is now saved |
| `DELETE /api/users/{userId}/contact` | Removes the contact. Returns `204`, even if there was none |

Events carry only a `userId`, so `notification-cg` needs this data to reach the user. The service that owns your user data should call it when someone signs up or changes their details.

`PUT` replaces the whole contact: leaving out `phone` deletes the saved number. It writes to PostgreSQL directly, without Kafka, in a single statement, so simultaneous requests cannot conflict.

### 3.4 Razorpay webhook

`POST /webhooks/razorpay`, in three classes:

| Class | Job |
|---|---|
| [RazorpayWebhookController](../src/main/java/com/paymentengine/webhook/RazorpayWebhookController.java) | Reads the raw body, at most 256 KB |
| [RazorpaySignature](../src/main/java/com/paymentengine/webhook/RazorpaySignature.java) | Checks the HMAC-SHA256 signature of that body |
| [RazorpayEventHandler](../src/main/java/com/paymentengine/webhook/RazorpayEventHandler.java) | Turns it into a payment event |

| Razorpay event | Becomes |
|---|---|
| `payment.authorized` | `PAYMENT_PROCESSING` |
| `payment.captured` | `PAYMENT_SUCCESS` |
| `payment.failed` | `PAYMENT_FAILED` |
| `refund.processed` | `PAYMENT_REFUNDED` |
| `payment.dispute.created` | `PAYMENT_DISPUTED` |

**How a payment is matched.** The checkout puts our `paymentId` in the Razorpay payment's `notes`. A customer can change notes in the browser, so they are not trusted. The handler looks up the `PAYMENT_INITIATED` row in the ledger, takes the user from it, and requires the same amount and currency. Without this check, someone could pay ₹1 with another payment's ID and have that one marked as paid.

**What the answer means.** Razorpay repeats a webhook for up to 24 hours unless it gets a 2xx, and disables it if failures continue. So errors are only returned when a repeat can help:

| Situation | Answer | Result |
|---|---|---|
| Event accepted | `200` | Published to Kafka |
| Event type not used here | `200` | Ignored |
| No `paymentId` in the notes | `200` | Ignored, logged as a warning |
| Amount or currency differs | `200` | Ignored, logged as an error |
| Payment not in the ledger, event under 10 minutes old | `503` | Razorpay tries again; `ledger-cg` may just be behind |
| Payment not in the ledger, older event | `200` | Ignored, logged as an error |
| Kafka or PostgreSQL down | `503` | Razorpay tries again |
| Wrong signature | `401` | Rejected |
| Body too large | `413` | Rejected |

The customer's email, phone and card details in the webhook are not stored.

### 3.5 Live updates over WebSocket

[PaymentSocketHandler](../src/main/java/com/paymentengine/websocket/PaymentSocketHandler.java) serves `/ws/payments/{paymentId}`. When a client connects:

1. It subscribes to the payment's Redis channel, `payment-updates:<paymentId>`.
2. It sends everything already in the ledger for that payment.
3. It passes on each new event as it arrives.

Subscribing first means nothing is missed while the history loads, but an event can then arrive twice. Clients should ignore an `eventId` they have already seen.

If Redis or PostgreSQL is down, the server closes the new connection so the client tries again. A client that reads too slowly is also disconnected: the limits are 5 seconds per send and 64 KB waiting.

Updates leave out the user ID, provider details and metadata. Browsers cannot connect directly, because they cannot send the API key header on a WebSocket. Your backend has to connect and pass the updates on.

## 4. Services that process events

| Consumer group | Reads | Writes to | On its first run |
|---|---|---|---|
| `ledger-cg` | `payment.events` | PostgreSQL | Reads all events still in Kafka |
| `notification-cg` | `payment.events` | Email, SMS, Redis | Reads all, but skips those over 24 hours old |
| `websocket-cg` | `payment.events` | Redis pub/sub | Starts with new events only |
| `reconciliation-cg` | `payment.dlq` | PostgreSQL, email, SMS | Reads all failures still in Kafka |

If you run several copies of the app, Kafka splits the partitions between them. `payment.events` has 12 partitions, so up to 12 copies can share the work.

### 4.1 `ledger-cg`: the permanent record

[LedgerConsumer](../src/main/java/com/paymentengine/ledger/LedgerConsumer.java) writes one row to `payment_ledger` per event. Rows are only ever added, never changed or deleted, so the table shows the full history of each payment.

A unique constraint on the idempotency key makes repeats harmless: `INSERT … ON CONFLICT DO NOTHING` skips them without an error. [LedgerWriter](../src/main/java/com/paymentengine/ledger/LedgerWriter.java) then checks one special case.

**Double payments.** A second `PAYMENT_SUCCESS` for the same payment, but with a different provider transaction, means the customer paid twice. It is saved to `duplicate_payment` and logged as `Needs a refund`. Nothing is refunded automatically, and the user gets no message about it. This is checked here rather than in the webhook, because two payments can arrive before the first is in the ledger. The README has the [query for open refunds](../README.md#finding-double-payments).

Events with missing required fields are refused by the table's `NOT NULL` rules and go to `payment.dlq`.

### 4.2 `notification-cg`: telling the user

[NotificationConsumer](../src/main/java/com/paymentengine/notification/NotificationConsumer.java) receives the event, and [UserNotifier](../src/main/java/com/paymentengine/notification/UserNotifier.java) does the work:

1. Skip the event if it is incomplete, of a type users are not told about, or older than 24 hours.
2. Look up the user's contact. Without one, log a warning and stop.
3. For each channel, email first and then SMS:
   - Skip it if the user has no address for it.
   - Skip it if Redis says this message was already sent on this channel.
   - Send it, then record it in Redis for 7 days.
4. If any channel failed, report the failure so the event is retried. The retry skips channels that worked.

The message is recorded *after* sending. A crash in between can repeat a message, but does not lose one. If Redis is down before sending, the event is retried rather than risking a repeat.

**SMS is not really sent yet.** [LoggingSmsSender](../src/main/java/com/paymentengine/notification/LoggingSmsSender.java) only writes to the log, but the message is recorded as sent.

### 4.3 `websocket-cg`: feeding live updates

[PaymentUpdateConsumer](../src/main/java/com/paymentengine/websocket/PaymentUpdateConsumer.java) publishes each event to the payment's Redis channel. Redis is needed because Kafka gives an event to only one copy of the app, while the client may be connected to another.

If Redis is down, the update is dropped with a warning and not retried. A late live update is of little use, and the client gets the full history when it reconnects.

### 4.4 `reconciliation-cg`: repairing failures

[ReconciliationConsumer](../src/main/java/com/paymentengine/reconciliation/ReconciliationConsumer.java) reads what the others gave up on:

| Failure | What it does |
|---|---|
| Ledger write failed because the database was down | Writes the row once the database is back |
| Notification failed because PostgreSQL or Redis was down | Sends it once they are back, unless it is now over 24 hours old |
| Anything else | Saves it to `unresolved_failure` for a person |

It repairs directly instead of putting the event back on `payment.events`, because then every other consumer would see it again. While the database is down it keeps waiting, and it never sends its own failures to `payment.dlq`, which would create an endless loop.

If the mail server fails during a repair, the notification goes to `unresolved_failure`, so that it does not hold up ledger repairs.

## 5. Failure handling

```mermaid
flowchart TD
    E[Event fails in a consumer] --> Q{Can a retry help?}
    Q -->|Yes| R[Try again after 5 s, then 10 s]
    Q -->|No: unreadable or breaks a table rule| D[(payment.dlq)]
    R -->|works| OK[Continue]
    R -->|third failure| D
    D --> C{Database or Redis was down?}
    C -->|Yes| P[reconciliation-cg repairs it when they are back]
    C -->|No| U[(unresolved_failure)]
```

Retries happen in place. Later events on the same partition wait, which keeps the order. In a database outage, each attempt can also wait up to 30 seconds for a connection, so giving up takes about 1 minute 45 seconds instead of 15 seconds.

[DeadLetterPublisher](../src/main/java/com/paymentengine/dlq/DeadLetterPublisher.java) wraps the failed event with the consumer group, the error, the number of attempts and the times. If Kafka does not confirm this message, the original is tried again, so it is not lost.

| Error code | Meaning | Repaired automatically |
|---|---|---|
| `DB_ERROR` | PostgreSQL or Redis was unavailable | Yes, for the ledger and notifications |
| `DB_CONSTRAINT_VIOLATION` | The event breaks a table rule, such as a missing field | No |
| `DESERIALIZATION_ERROR` | The message is not a readable event | No |
| `PROCESSING_ERROR` | Anything else, such as a mail server failure | No |

### What happens when a part is down

| Down | Still works | Affected | Recovery |
|---|---|---|---|
| Kafka | Contacts API, history for clients that connect | New payments and webhooks get `503` | Clients and Razorpay send again |
| PostgreSQL | Accepting payments through the API | Ledger, notifications, contacts, webhooks, new live connections | Automatic for the ledger and notifications |
| Redis | API, ledger | Notifications wait, live updates are lost | Automatic; clients reconnect for the history |
| Mail server | Everything else | Email | Not automatic after 3 attempts, see `unresolved_failure` |

The app needs PostgreSQL to **start**, because it checks the tables first.

### Finding failures

Rows in `unresolved_failure` and `duplicate_payment` need a person. [AlertMailer](../src/main/java/com/paymentengine/alert/AlertMailer.java) checks both tables every 15 minutes and emails everything new to one address:

- **One email per run**, with counts per kind of failure and up to 20 double payments, so an outage does not cause a flood.
- **Reported once.** It fills the `alerted_at` column and sends the email in one transaction. If sending fails, the column stays empty and the next run tries again. A crash right after sending can repeat an alert.
- **Safe with several copies of the app**, because the update locks the rows.
- **No personal data:** user IDs and error texts are left out.

The app has no other way to raise an alert. If the mail server stays down, or the app itself is, nobody is told. The README has the [query](../README.md#inspecting-failed-messages).

## 6. Data storage

### PostgreSQL

Flyway creates the tables from [db/migration](../src/main/resources/db/migration). Hibernate only checks at startup that they fit the code.

| Table | Contents | Protection against repeats |
|---|---|---|
| `payment_ledger` | One row per event | Unique `idempotency_key` and `event_id` |
| `user_contact` | Email and phone per user | `user_id` is the primary key |
| `duplicate_payment` | Second payments that need a refund | Unique provider and transaction ID |
| `unresolved_failure` | Failures for a person, with the full event as JSON | Unique topic, partition, offset and consumer group |
| `flyway_schema_history` | Which migrations have run | Managed by Flyway |

### Kafka

| Topic | Partitions | Contents |
|---|---|---|
| `payment.events` | 12 | Payment events as JSON |
| `payment.dlq` | 3 | Failed events with the error details |

The app creates both at startup if they do not exist. The number of copies of each and how long messages are kept follow the Kafka server's settings.

### Redis

| Name | Kind | Purpose |
|---|---|---|
| `notification-sent:<channel>:<idempotencyKey>` | Key, kept for 7 days | This message was already sent on this channel |
| `payment-updates:<paymentId>` | Pub/sub channel | Live updates. Nothing is stored |

If Redis loses its data, live updates are not harmed, but an event processed again could notify the user twice.

## 7. Configuration and security

| File | Purpose |
|---|---|
| [application.yml](../src/main/resources/application.yml) | Defaults and local development |
| [application-prod.yml](../src/main/resources/application-prod.yml) | Production values, read from environment variables |

[ProductionSettings](../src/main/java/com/paymentengine/config/ProductionSettings.java) stops the app at startup if a required production variable is missing, and names all of them.

Settings you may want to change, all under `payment-engine`:

| Setting | Default | Effect |
|---|---|---|
| `retry.max-attempts` | 3 | Attempts before an event goes to `payment.dlq` |
| `retry.initial-interval-ms`, `retry.multiplier` | 5000, 2.0 | Waiting time between attempts |
| `notifications.max-age` | 24h | Older events are not notified |
| `alerts.email-to`, `alerts.interval` | Local test address, 15 minutes | Who is told about problems, and how often at most |
| `partitions.payment-events` | 12 | Used when the topic is created, and to add partitions later. Adding some can break the order of payments in progress |

Security in short:

- **Requests:** an API key, or a signature for Razorpay. Keys and secrets come only from environment variables.
- **Access:** every key can do everything. There are no roles.
- **Encryption:** the app serves plain HTTP, so it needs an HTTPS proxy in front. In production, connections to Kafka and Redis are encrypted by default, and mail always is. For PostgreSQL, add `sslmode=require` to the address.
- **Personal data:** emails and phone numbers are stored in `user_contact`. The SMS stand-in logs only the last four digits.

## 8. Build, tests and deployment

- **Tests:** `mvn test` starts its own Kafka, PostgreSQL, Redis and mail servers. Docker is not needed.
- **CI:** [ci.yml](../.github/workflows/ci.yml) runs two jobs on every pull request and every push to `main`. `test` runs all tests. `image` builds the Docker image and checks that it starts. `main` only accepts pull requests where both pass.
- **Image:** the [Dockerfile](../Dockerfile) builds the jar and runs it as a non-root user with the `prod` profile.
- **Shutdown:** the app finishes running requests before it stops. Events that were not finished are read again after the restart.

## 9. Known limits

**Not finished**

- SMS is only logged until a provider is connected.
- The webhook has not been tried with a real Razorpay account, and the image has not been tried with encrypted Kafka, Redis, PostgreSQL or mail servers.

**Payments**

- Double payments are recorded and reported by email, but a person has to refund them.
- Only the first failed attempt of a payment is recorded.
- Partial payments, and fees added on top for the customer, are ignored because the amount differs.
- Failed refunds and the outcome of disputes are not tracked.

**Notifications**

- If the contact is saved after the event was processed, that message is not sent later.
- Messages in `unresolved_failure` are not sent again automatically.
- After an outage of more than 24 hours, the messages in between are skipped and only logged.

**Operation**

- Alerts go out by email only, once per problem. There are no metrics and no HTTP health check. Hosts have to use a TCP check.
- There is no limit on the number of requests per client.

## 10. Common changes

| Task | Steps |
|---|---|
| Connect an SMS provider | Replace `LoggingSmsSender` with a class that implements [NotificationSender](../src/main/java/com/paymentengine/notification/NotificationSender.java) |
| Add a channel, such as WhatsApp | Add another `NotificationSender`. `UserNotifier` finds it by itself. Add a column for the address if email and phone are not enough |
| Add an event type | Extend `PaymentEventType` and `NotificationMessage`, and add a migration that extends the list allowed in `payment_ledger` |
| Change a table | Add a migration with the next number and update the entity. Never edit a merged migration |
| Add a consumer | Add a `@KafkaListener` with a new `groupId`. Retries and `payment.dlq` apply automatically; for automatic repair, also extend `ReconciliationConsumer` |
| Add another payment provider | Add a webhook that checks the provider's signature, and allow its path in `ApiKeyFilter` |
