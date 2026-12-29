# Banking Transaction Service

**Java 21 · Spring Boot · PostgreSQL · Kafka · Docker Compose**

What happens if a transfer commits but the client times out before it receives a receipt? This local simulation lets you retry a request, race competing withdrawals and follow a completed transfer into Kafka.

> Educational project with two fictional USD accounts and one trusted demo caller. No real funds, authentication or production banking connections. Run locally only.

## Try the duplicate-request demo

With JDK 21 and Maven 3.9+, run `mvn spring-boot:run`. This starts the API on loopback with an in-memory H2 database and event publishing disabled. In a second terminal run:

```sh
sh demo.sh
```

The script sends the same $25 transfer twice. On a fresh database, expect:

| Request | HTTP | Checking | Savings |
| --- | --- | ---: | ---: |
| Initial state | 200 | $1,000 | $250 |
| First transfer | 201 | $975 | $275 |
| Same key and payload | 200 | $975 | $275 |

Compare the two Location headers and the Idempotent-Replay flag. Each new script run uses a new key. Restarting the default in-memory application resets the demo.

## Design

```mermaid
flowchart TD
    A[POST transfer] --> B[Lock accounts in ID order]
    B --> C{Key already used?}
    C -->|Same payload| D[Return original receipt]
    C -->|Different payload| E[409 Conflict]
    C -->|New| F[Check funds and update balances]
    F --> G[Store receipt and outbox event]
    G --> H[Commit database transaction]
    H --> I[Return 201]
    H --> J[Outbox poller]
    J --> K[Kafka transfers.completed]
    K -->|Acknowledged| L[Mark event published]
```

The debit, credit, receipt and event share one SQL transaction. A failure rolls back all four changes. A unique key guards against duplicate submissions. The service checks for a replay after acquiring locks so a retry can succeed even when the original debit used the remaining balance.

The poller waits for a broker acknowledgment before marking an event as published. A crash between those actions can cause redelivery. Consumers must deduplicate by receipt ID. This is **at-least-once delivery** with one publisher and no promise of global ordering.

## Run with PostgreSQL and Kafka

Stop the standalone API first. With Docker Compose v2:

```sh
docker compose up --build -d
docker compose logs -f app
# Once Spring Boot starts, use a second terminal:
sh demo.sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic transfers.completed --from-beginning --max-messages 1
```

Stop with `docker compose down`. The named PostgreSQL volume retains account balances, receipts and pending events. The single Kafka broker is disposable. Local demo credentials are defined in compose.yaml. Only the API port is published to the host.

To observe retries, stop Kafka with `docker compose stop kafka`, run the demo with a fresh key, then start Kafka with `docker compose start kafka`. Check pending events before and after recovery:

```sh
docker compose exec db psql -U demo -d transfers -c 'SELECT transfer_id, published_at FROM outbox'
```

## HTTP API

```sh
curl -i http://127.0.0.1:8080/api/transfers \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: example-001' \
  -d '{"from":"checking","to":"savings","amountCents":2500}'
```

| Endpoint | Behavior |
| --- | --- |
| GET /api/accounts | List account balances in USD cents |
| POST /api/transfers | Create a receipt or replay a previous success |
| GET /api/transfers/{id} | Return the receipt identified by the Location header |

Amounts must be whole cents from 1 through 500000. Keys contain 1–80 letters, digits, underscores or hyphens. A key is reserved only for a successful transfer. Errors include 400 for invalid requests, 404 for missing records, 409 for conflicting key reuse and 422 for insufficient funds.

## Verification

Run `mvn test` for API, rollback, parallel request and event delivery tests with H2 and an embedded Kafka broker. The delivery test simulates one failed send, then reads the retried event from Kafka.

To test PostgreSQL, use **only a disposable empty test database**. The test fixture deletes demo rows and temporarily changes a table constraint. Never point it at your application database.

```sh
mvn test -Dtest.db.url=jdbc:postgresql://localhost:5432/transfer_tests -Dtest.db.user=demo -Dtest.db.password=ci-only
```

## Scope

This simulation assumes a single trusted user. Multi-user use would require authentication, account authorization, tenant-scoped keys, audit retention and operational controls. The [banking support agent](https://github.com/2197345/banking-support-agent) is a separate project with its own simulated accounts.
