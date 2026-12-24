# Distributed Messaging Quality Platform

**Relay** is a Java 21 and Spring Boot lab for testing an order across Kafka, ActiveMQ Artemis, PostgreSQL and MongoDB. Submit an order, inspect its two delivery records, then resubmit it to see how the API handles duplicates.

[Design and failure model](docs/DESIGN.md) · [Docker verification](docs/docker-verification.md) · [Original sample](docs/sample-run.md) · [Event schema](contracts/order-created-v1.schema.json) · [Project handoff](NEW_CHAT.md)

**Verified on Docker** · [28 of 28 tests passed](docs/docker-verification.md) with real Kafka, Artemis, PostgreSQL and MongoDB containers. The first order on the final fresh stack reconciled in 3,191 ms. The run report also records an earlier late order and the startup changes.

## Run the demo

Install Docker Desktop or Docker Engine with Compose v2, Make and Python 3.10+. Start Docker, then run these commands from the extracted repository. The first launch downloads the images and Maven dependencies. The application builds inside Docker.

```sh
make demo
```

Open [the dashboard](http://127.0.0.1:8092). The smoke test submits an order, repeats it, rejects a conflicting request and waits for both database records. It saves the reconciled order to `target/smoke-order.json` on success. Click **Send test order**, select a row and choose **Check idempotency**. The event ID should stay the same. **Export JSON** downloads the current report.

If port 8092 is busy, use `make demo LAB_PORT=8095` and open [port 8095](http://127.0.0.1:8095). To run without Make or Python, use `docker compose up -d --build --wait --wait-timeout 240 app` and submit orders through the dashboard.

```sh
make logs
make down
```

The Compose demo uses `-XX:TieredStopAtLevel=1` for faster JVM startup on short runs. Use `APP_JAVA_TOOL_OPTIONS='' make demo` to select the JVM defaults. Leave the default builder in place on a connected host. An offline build can supply a preloaded Maven image with the Docker build argument `MAVEN_IMAGE`.

Stopping the stack preserves the named volumes. The demo binds only to the loopback interface. Use synthetic data and keep these local development credentials and unauthenticated endpoints private.

## How the order moves

```mermaid
flowchart TD
    API["Order API"] --> SQL["PostgreSQL order and transactional outbox"]
    SQL --> K["Kafka inventory topic"]
    SQL --> A["Artemis payment queue"]
    K --> I["Inventory consumer"]
    A --> P["Payment consumer"]
    I --> R["PostgreSQL reservations"]
    P --> M["MongoDB payments"]
    R --> Q["Reconciliation API"]
    M --> Q
    SQL --> Q
    Q --> D["Live dashboard"]
    I -->|Rejected| T["Kafka dead-letter topic"]
    P -->|Three failures| L["Artemis dead-letter queue"]
```

The application hosts both listeners and the REST interface in one JVM. Each broker has a separate outbox row. At-least-once delivery can result in repeated messages. The order ID protects both ledgers against duplicate business effects. Payments and inventory are simulated.

## Run the tests

| Command | Prerequisites | What it runs |
| --- | --- | --- |
| `make test` | JDK 21, Maven 3.9+ | Unit tests and Pact consumer generation |
| `make verify` | JDK 21, Maven 3.9+, Docker, Python | Full JUnit 5 suite with Testcontainers, including Pact provider verification |
| `make verify-compose` | Docker Compose and Python | Same full suite in an isolated Compose project. Java runs in a container. |
| `make smoke` | Running demo and Python | HTTP checks including both persisted results |
| `make evidence` | Python and a completed full run | Check suite coverage and export JSON and Markdown |
| `make report` | Allure 2 CLI and Java | Serve the most recent Allure results |

Use a single verification mode at a time because they write to the same `target` directory. A clean Maven run removes previous generated reports. The isolated Compose verification script deletes only its own temporary service volumes on exit.

Both verification commands collect evidence even when the build fails. The report records the command mode and exit code. A passing run requires all five JUnit suites, at least **29 tests**, zero failures, errors or skips, and a generated message Pact. The check compares Allure method names and invocation counts against JUnit. Every Allure result must have a unique ID and a passing status.

Review `target/evidence.md` or `target/evidence.json` first. The raw reports are in `target/surefire-reports/`, `target/failsafe-reports/`, `target/pacts/` and `target/allure-results/`. Run `python3 -m unittest -v scripts.test_evidence` to exercise the evidence checks without Docker.

The GitHub Actions workflow defines separate Testcontainers and Compose jobs. It archives the reports and the successful smoke order as separate artifacts.

### Optional browser checks

With the demo running, use a Python virtual environment.

```sh
python3 -m pip install playwright
python3 -m playwright install chromium
python3 scripts/ui_check.py
```

Set `BASE_URL` if you changed the demo port. The test validates submission, repeat requests, filters and JSON export. It captures desktop and mobile layouts in `target/`.

## REST API

| Endpoint | Purpose |
| --- | --- |
| `POST /api/orders` | 202 for a new order, 200 for an identical repeat, 409 for conflicting data, 400 for invalid input |
| `GET /api/orders/{orderId}` | Order, inventory, payment, verdict, latency and field discrepancies |
| `GET /api/quality` | Latest 50 orders, nearest-rank P95, pending count, exceptions and outbox counters |
| `GET /actuator/health` | Application health. Use the smoke test to check actual delivery. |

```sh
curl -i http://127.0.0.1:8092/api/orders \
  -H 'Content-Type: application/json' \
  -H 'X-Correlation-Id: demo-101' \
  -d '{"orderId":"b43af4ba-56cd-4a3d-9c6b-52ee97d63971","sku":"BOOK-9","quantity":3,"unitPriceCents":499}'

curl -s http://127.0.0.1:8092/api/orders/b43af4ba-56cd-4a3d-9c6b-52ee97d63971
```

The client supplies an order UUID. The server generates an event UUID and calculates the amount in USD cents. A repeated request returns the original trace and event. Reconciliation can initially show PENDING because the consumers process asynchronously.

## Connect to a separate test environment

For developers who already run isolated brokers and databases, set `JDBC_URL`, `DB_USER`, `DB_PASSWORD`, `MONGO_URI`, `KAFKA_SERVERS`, `ARTEMIS_URL`, `MQ_USER` and `MQ_PASSWORD`. The defaults are in [application.yml](src/main/resources/application.yml). Kafka needs topic creation rights. Artemis requires local transacted JMS sessions and automatic queue creation.

Use dedicated test infrastructure and stop any other copies of the app that share these destinations. The tests create synthetic records, deliberately send malformed messages and change one test payment before restoring it. Do not point them at a shared or production environment.

```sh
mvn -B -ntp -Pintegration -Dlab.external=true clean verify
python3 scripts/evidence.py
```

## Troubleshooting

- **A cold start takes longer than four minutes.** Inspect `docker compose ps -a` and `docker compose logs --tail=100`. On slower hosts, `make demo STARTUP_TIMEOUT=540` extends the wait for service health while retaining the order latency target.
- **An order stays pending.** Check `docker compose ps` and `docker compose logs --tail=100 app`. An unsent outbox row means broker confirmation is outstanding. A sent row with no receipt points to listener processing or quarantine.
- **Two JMS warnings occur during a negative test.** The payment consumer rolls back the malformed message twice. The third delivery places it in the application dead-letter queue. Check the test verdict.
- **Testcontainers cannot reach Docker.** Make sure the Docker daemon is running, or use `make verify-compose` to run Maven inside the isolated stack.
- **A cold start exceeds the demo latency objective.** First inspect the recorded trace, then run `make smoke` again with the services warm. The demo target defaults to 5000 ms and is configurable through `SLA_MS`.

## Controlled outage checks

Use a disposable local Docker engine with port 8092 free. Run the following in one shell.
The exercise stops Kafka and MongoDB in turn and attempts to restart each in a finally block.

```sh
export COMPOSE_PROJECT_NAME=relay-chaos-$(date +%s)
make demo && python3 scripts/chaos.py
docker compose down -v
```

The Compose job checks a real failed send, an independent payment, duplicate submission,
outbox recovery within 90 seconds, and a controlled 503 during a MongoDB read outage.
See target/chaos.json for time from restart to observed recovery, end-to-end latency and
missing or duplicate business effects. A LATE order retains its normal SLA violation even
when the outage recovery check passes. The counters cover this synthetic order only.

MessagingIT also checks committed Kafka offsets after listener restart and quarantines
an older conflicting creation after the canonical order has settled. This lab has one
creation per order, so it rejects stale writes rather than reordering a lifecycle stream.
