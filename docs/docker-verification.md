# Docker verification · 16 December 2026

The original [local-process run](sample-run.md) and its three evidence files remain unchanged. The measurements below come from a separate Linux amd64 Docker environment. All orders contain synthetic data.

## Final result

The isolated suite passed all 28 tests. On the final Compose run, a new project created four empty volumes and started all five services. The first order reached both ledgers in **3,191 ms** against a **5,000 ms** objective. Chromium passed the desktop and mobile checks.

| Order | Inventory | Payment | Overall | Verdict |
| --- | ---: | ---: | ---: | --- |
| [First order before tuning](evidence/docker-2026-12-16/first-order-before.json) | 5,509 ms | 3,719 ms | 5,509 ms | LATE |
| [Warm order before tuning](evidence/docker-2026-12-16/warm-order-before.json) | 272 ms | 409 ms | 409 ms | PASS |
| [First order on the fresh stack](evidence/docker-2026-12-16/smoke-order.json) | 3,191 ms | 1,846 ms | 3,191 ms | PASS |

The two lanes run concurrently. Each duration starts at order creation and ends at the recorded database receipt. The later receipt determines the overall time. These individual observations cannot establish a repeatable speedup.

The first order missed the target by 509 ms despite correct ledger values. The Compose app now uses first-tier JVM compilation for short demo runs. The final run reused the built image with fresh volumes and kept the same order target. The build cache, service readiness and runtime conditions can also affect these measurements.

The API returned 202 on creation, 200 with the original event on replay and 409 for a changed quantity. The stored order remained intact. The Kafka consumer reserved two MUG-07 units. The Artemis consumer recorded an authorized payment of 2,190 cents on its first delivery. The IDs and trace matched across the records.

Playwright exercised the running Compose app in Chromium 156.0.8078.79. Submission, replay, filtering, row selection, JSON export and overflow checks at 1,380 and 390 pixels passed. [Docker images, startup events and browser result](evidence/docker-2026-12-16/docker.json)

## Isolated Testcontainers run

`make verify` passed in 3 minutes 11 seconds, including container provisioning. Maven ran with the integration profile and no external-infrastructure override. It used Java 21.0.13.1, Maven 3.9.11, Testcontainers 1.21.4 and Docker Engine 28.5.2.

| JUnit suite | Passed | What it checked |
| --- | ---: | --- |
| ConsumerTest | 12 | Invalid input, identity checks, payment rollback and Kafka offsets |
| QualityReportTest | 3 | Timing boundaries and field mismatches |
| OrderContractTest | 1 | Consumer Pact generation and event decoding |
| MessagingIT | 11 | Real broker delivery, idempotency, rollback, recovery, ordering, quarantine and reconciliation |
| OrderProviderIT | 1 | Production message body and metadata against the generated Pact |
| **Total** | **28** | **0 failures, 0 errors, 0 skipped** |

All 28 Allure results finished with a passing status. The per-method counts matched the JUnit XML, including the five parameterized input cases. The two JMS rollback warnings belong to the malformed-payment test. It verified the dead-letter message on the third attempt. The retry warning belongs to the controlled Artemis publish failure. That test checked one failure on the Artemis lane and zero on Kafka.

Docker started a separate container for each dependency. The Kafka server logged readiness about 123 seconds after container start and Artemis announced its broker about 136 seconds after start. Both observations include software emulation. The broker startup allowance is now three minutes. The integration suite retains its 30-second reconciliation target.

Docker recorded the removal of all four service containers and Ryuk after the test JVM exited. The subsequent Compose project used its own volumes and network.

[Results by case](evidence/docker-2026-12-16/test-results.json) · [JUnit timings](evidence/docker-2026-12-16/junit.xml) · [Allure results](evidence/docker-2026-12-16/allure.json) · [Message Pact](evidence/docker-2026-12-16/message-pact.json)

The JUnit snapshot contains suite counters, names and timings. The Allure snapshot contains result IDs, method and display names, statuses and timestamps. The snapshots omit environment properties, workstation paths, console logs and attachments. Fresh runs generate the full reports in `target/`.

## Compose environment

The demo used Docker Compose v2.39.4 with Docker Engine 28.5.2 inside an isolated Linux VM. The host lacked a local Docker socket. The Docker client and Maven connected to the temporary Docker daemon over mutual TLS. The guest had no external network route. The build used preloaded images and a cached Maven repository.

The two-stage Dockerfile compiled the application in Docker. Its optional `MAVEN_IMAGE` build argument selected a local image derived from `maven:3.9.11-eclipse-temurin-21` with the dependency cache and offline mode enabled. The runtime remained `eclipse-temurin:21-jre-jammy`. On a connected machine, use the default builder and `make demo`. The VM run used `STARTUP_TIMEOUT=540` for service startup and a local forwarded port for HTTP. The order latency objective remained 5,000 ms.

The first successful MongoDB ping took 16.2 seconds and the first successful Kafka topic listing took 17.7 seconds. Under emulation these exceeded the original 8-second and 15-second probe limits. The new limits are 30 and 45 seconds. Kafka uses a smaller heap for its probe JVM. PostgreSQL checks the TCP listener so the temporary initialization server cannot satisfy the check through a local socket.

### Failed attempts and recovery

- Without Docker, the 16 unit and consumer tests and the Pact provider test passed. The 11 broker tests failed during Spring context initialization. The evidence check rejected the run.
- A workspace reset interrupted the first Compose check. A subsequent VM stopped while building and testing simultaneously. The recorded verification used a fresh set of Testcontainers services and ran before the Compose build.
- The first Compose startup in the restored workspace stopped when the Artemis JVM reported `SIGILL` in a compiled XML parser method. The same container started successfully on the next attempt. The log identifies a JVM crash under emulation. Its underlying cause remains unconfirmed.
- A VM port forwarding issue prevented the first HTTP connection after startup. Restoring the local forward allowed the smoke client to reach the application. The final fresh run required no service restart.

All nine regression tests for the evidence checks passed. The workflow file was checked locally. Hosted GitHub Actions and the optional `make verify-compose` path were outside this run. These observations describe one emulated test environment and do not measure production throughput.
