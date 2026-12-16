# Delivery guarantees and test strategy

## What can fail between HTTP acceptance and a completed order?

A client submits a UUID, SKU, quantity and price in USD cents. The service calculates the total with integer arithmetic and accepts a caller-supplied trace or creates one. A PostgreSQL transaction writes the order and two durable dispatch records. An HTTP 202 acknowledges that transaction. It says nothing about broker delivery.

| Failure boundary | Expected behaviour | Evidence |
| --- | --- | --- |
| The client loses its response | Identical submissions return the existing event. A changed payload receives 409. | Six concurrent submissions, one new event, two outbox rows |
| The order transaction aborts | No order or dispatch rows survive. | Database rollback test |
| One broker send throws | The affected lane schedules another attempt, while the other lane continues. | Mockito injects a single publish failure. The successful retry uses the real broker. |
| A relay crashes after publication | Publication can repeat. One order creates at most one business record in each store. | Kafka replay, JMS replay and stable original receipt tests |
| A listener is stopped | Its broker retains work. The other projection can complete. | Separate listener stop and restart tests |
| Inventory receives an unknown schema | The rejected record goes to the corresponding dead-letter partition. | Independent Kafka reader from the end of the dead-letter topic |
| Payment receives malformed JSON | The transacted listener rolls back twice, then consumes and sends to the application DLQ together. | JMS selector checks correlation, body and delivery count |
| A payment total diverges by one cent | The API identifies the payment field and returns MISMATCH. | A controlled MongoDB edit is restored in a finally block. |

## Broker contracts

| Property | Kafka | ActiveMQ Artemis |
| --- | --- | --- |
| Destination | `inventory.orders.v1` | `payments.orders.v1` |
| Delivery identity | Key is the order UUID | String property `orderId` |
| Trace | UTF-8 header `correlationId` | `JMSCorrelationID` |
| Body | JSON string | JMS text message |
| Quarantine | `inventory.orders.v1.DLT` | `payments.orders.v1.DLQ` |
| Completion | Record offset after successful handling | Transacted JMS session |
| Effect | PostgreSQL reservation | MongoDB simulated payment |

Both consumers call the same event decoder. A Pact consumer test defines an independent example. Maven writes a contract into `target/pacts` during the test phase. The provider test consumes this artifact during integration testing and invokes the production order factory and JSON encoder. The broker tests cover the transport details that the Pact example leaves out. The JSON Schema in `contracts/` documents the wire shape. The Java decoder enforces the runtime rules.

An additive optional field is accepted. A new schema version, a mismatched transport identity, an inconsistent total, ambiguous JSON or a different source order is rejected. The SQL source lookup in both consumers is an intentional coupling for this validation lab.

## Ordering and recovery

The Kafka key selects one of three partitions. The test observes a sequence of replay markers with a single key and increasing offsets. There is no global ordering promise. The application currently models one event per order. Additional lifecycle transitions would need a per-order sequence, partition-preserving relay, gap detection and a versioned state machine.

Each scheduled lane processes up to 24 rows per tick using a row lock and SKIP LOCKED. A failed publication backs off from one second to 32 seconds and remains visible until successful. A broker confirmation followed by a database commit failure can cause replay. The SQL primary key and MongoDB upsert make the observable state idempotent. The stores and brokers share no distributed transaction.

An invalid Kafka record is classified as non-retryable. Other listener errors have two retries. The recoverer requires the dead-letter send to succeed. Artemis application failures reach the lab queue after three attempts. A broker or session failure can also invoke the broker's own redelivery policy. Inspect rejected records, correct the underlying condition and verify the order state before any manual replay.

## Reconciliation

The quality endpoint reads the 50 most recent orders. It compares event and trace IDs, reserved SKU and quantity, authorized status and total cents. The slower of the two persisted receipt timestamps defines observed latency from order creation. P95 uses nearest rank among consistent completed orders. Pending and missing receipts have no completed latency. Unsent rows and publication failures cover the full outbox history.

| Verdict | Rule |
| --- | --- |
| PASS | Both records match within the target |
| PENDING | Waiting for a store within the target |
| OVERDUE | Still waiting after the target |
| LATE | Both records match but completion exceeded the target |
| MISMATCH | One or more observed fields differ |

A mismatch takes priority over timing. The dashboard polls every three seconds. An intermediate read may show one projection before the other. The most recent state wins on the next poll.

## Scope

This is an isolated development lab. It has one application process, two external brokers, two databases and synthetic orders. A reservation records intent and does not decrement a stock counter. Payments have no connection to a financial system. The default 5-second target is illustrative. Integration tests use 30 seconds to accommodate planned listener restarts. These runs do not establish load capacity.

For a shared deployment, address authentication, secret management, TLS, broker replication, access controls, schema migrations, retention and bounded query cost first. The current dashboard reads individual receipts for a bounded window. Large-scale reconciliation would batch the reads and compare a consistent watermark across stores.
