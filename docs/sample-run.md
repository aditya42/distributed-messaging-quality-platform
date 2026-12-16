# Sample verification run

The Java 21 build ran with Apache Kafka 3.9.1 in KRaft mode, ActiveMQ Artemis 2.40.0, PostgreSQL 16.4 and MongoDB 7.0.14. These were real services launched locally on Linux. Maven ran the integration profile with external infrastructure.

- The packaged app passed the [HTTP smoke test](evidence/smoke-order.json) on the default 5-second objective.
- A separate Playwright check in Chromium passed submission, replay, filtering, JSON export and layout checks at 1380 and 390 pixels.
- Docker Compose v2.39.4 validated the configuration. Container execution, the Testcontainers provisioning path and hosted GitHub Actions still need verification in a Docker environment.

The timestamps and latency values belong to synthetic test orders. They do not establish production capacity.

[Per-test results](evidence/test-results.json) · [Generated Pact](evidence/message-pact.json)

## Messaging quality verification

**PASS** · 28 tests · 28 Allure results

| Suite | Tests | Failures | Errors | Skipped |
|---|---:|---:|---:|---:|
| ConsumerTest | 12 | 0 | 0 | 0 |
| OrderContractTest | 1 | 0 | 0 | 0 |
| QualityReportTest | 3 | 0 | 0 | 0 |
| MessagingIT | 11 | 0 | 0 | 0 |
| OrderProviderIT | 1 | 0 | 0 | 0 |

## Broker scenarios

- PASS · orderReachesBothStoresWithOriginalTraceAndAmount
- PASS · paymentListenerRestartDrainsBacklog
- PASS · rollingBackTheOrderSuppressesDispatch
- PASS · reconciliationExposesSingleCentDifference
- PASS · duplicatePaymentIsHarmlessAndMalformedPaymentIsQuarantinedAfterThreeAttempts
- PASS · keyedReplaysKeepOffsetOrderAndOriginalReservation
- PASS · temporaryPublishFailureRetriesOnlyTheAffectedLane
- PASS · unsupportedEventVersionCannotCreateAnInventoryRecord
- PASS · invalidOrderAndInvalidTraceAreRejectedBeforeSubmission
- PASS · kafkaRestartCatchesUpWithPayment
- PASS · concurrentSubmissionsCreateOneLogicalOrderAndTwoDispatches
