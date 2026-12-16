# Continue the Distributed Messaging Quality Platform

Read [README.md](README.md), [the design](docs/DESIGN.md), [the original sample](docs/sample-run.md) and [the Docker verification](docs/docker-verification.md). Keep those measured runs separate from new results. GitHub publication requires a separate request.

## Completed milestone · Docker verification

On 16 December 2026, `make verify` passed all 28 tests on isolated Testcontainers services, with 28 passing Allure results. The generated consumer Pact passed provider verification. Nine Python tests passed for the evidence checks. The Docker verification report links the JUnit, Allure, Pact, Docker and order snapshots.

`make demo` and `scripts/ui_check.py` passed on a fresh Compose project with new volumes. The first order reconciled in 3,191 ms against the unchanged 5,000 ms target. An earlier 5,509 ms order, a JVM crash during emulation and the changes made for cold starts are documented in the report.

The run used a Linux amd64 VM, cached dependencies and a local Docker daemon inside the VM. Hosted GitHub Actions, the default online image build and the separate `make verify-compose` command have not been exercised here. No GitHub publication was performed.

## Suggested next milestone · Broker outage recovery

Test a real broker outage in a disposable stack. The current tests pause listeners and inject a publisher exception. They do not restart a broker during delivery.

1. Confirm a baseline order, interrupt one broker and submit a second synthetic order. Verify that the unaffected lane completes and the interrupted lane retains its outbox row.
2. Restore the broker with its original storage. Await both matching receipts, then assert one reservation and one payment, consistent IDs and no pending dispatches for that order.
3. Exercise both broker directions independently. Always restore the affected service, use bounded polling and save separate evidence for each scenario.

Use a dedicated test project. Never interrupt a shared service or reuse the interactive demo volumes. Keep the existing latency checks and distinguish planned outage time from ordinary delivery time in the new report.

## Entry points

- `OrderStore` and `OutboxRelay` manage acceptance, durable dispatch and retry.
- `Consumers` and `BrokerConfig` manage Kafka, JMS and dead lettering.
- `DeliveryStore` and `QualityReport` persist and compare receipts.
- `LabInfrastructure` and `MessagingIT` provision real services and exercise delivery.
- `scripts/evidence.py` and `scripts/smoke.py` validate and export runtime evidence.
