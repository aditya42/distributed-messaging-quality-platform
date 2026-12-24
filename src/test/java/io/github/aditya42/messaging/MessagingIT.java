package io.github.aditya42.messaging;

import static io.github.aditya42.messaging.BrokerConfig.*;
import static io.restassured.RestAssured.given;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.*;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;

import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import io.qameta.allure.Feature;
import io.restassured.response.Response;
import jakarta.jms.TextMessage;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jms.config.JmsListenerEndpointRegistry;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"lab.target-ms=30000", "lab.relay-ms=60", "logging.level.root=WARN"})
@Timeout(75)
class MessagingIT extends LabInfrastructure {
    @LocalServerPort int port;
    @Value("${spring.kafka.bootstrap-servers}") String servers;
    @Autowired DeliveryStore ledger;
    @Autowired OrderStore store;
    @Autowired QualityReport report;
    @Autowired JdbcTemplate db;
    @Autowired TransactionTemplate tx;
    @Autowired KafkaListenerEndpointRegistry kafkaRegistry;
    @Autowired JmsListenerEndpointRegistry jmsRegistry;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired JmsTemplate jms;
    @Autowired EventCodec codec;
    @MockitoSpyBean OrderPublisher publisher;

    private final UUID id = UUID.randomUUID();
    private final String key = id.toString();
    private final String trace = "trace-" + key;
    private final PlaceOrder order = new PlaceOrder(id, "BOOK-9", 3, 499);

    @BeforeEach
    void waitForKafka() {
        await().atMost(Duration.ofSeconds(40)).until(() -> {
            var partitions = kafkaRegistry.getListenerContainer("inventoryListener").getAssignedPartitions();
            return partitions != null && partitions.size() == 3;
        });
    }

    private Response submit(PlaceOrder command) {
        return given().port(port).contentType("application/json").header("X-Correlation-Id", trace)
                .body(command).post("/api/orders");
    }

    private OrderEvent create() {
        return submit(order).then().statusCode(202).header("X-Correlation-Id", trace)
                .header("Location", endsWith("/api/orders/" + key)).extract().as(OrderEvent.class);
    }

    private QualityReport.Result completed() {
        await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> assertThat(report.one(id).verdict()).isEqualTo(QualityReport.Verdict.PASS));
        return report.one(id);
    }

    private long sent(String lane) {
        return db.queryForObject("SELECT count(*) FROM outbox WHERE order_id=? AND lane=? AND sent_at IS NOT NULL",
                Long.class, id, lane);
    }

    @Test @Feature("Reconciliation")
    void orderReachesBothStoresWithOriginalTraceAndAmount() {
        var event = create();
        var result = completed();
        assertThat(result.inventory().eventId()).isEqualTo(event.eventId());
        assertThat(result.payment().eventId()).isEqualTo(event.eventId().toString());
        assertThat(result.payment().deliveries()).isEqualTo(1);
        given().port(port).get("/api/orders/" + id).then().statusCode(200)
                .body("inventory.correlationId", equalTo(trace)).body("payment.correlationId", equalTo(trace))
                .body("inventory.quantity", equalTo(3)).body("payment.totalCents", equalTo(1497))
                .body("verdict", equalTo("PASS")).body("latencyMs", lessThanOrEqualTo(30000));
        given().port(port).get("/api/quality").then().statusCode(200)
                .body("results.order.orderId", hasItem(key));
    }

    @Test @Feature("Idempotency")
    void concurrentSubmissionsCreateOneLogicalOrderAndTwoDispatches() throws Exception {
        List<Future<Response>> calls = new ArrayList<>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 6; i++) calls.add(pool.submit(() -> submit(order)));
            var statuses = new ArrayList<Integer>();
            var ids = new ArrayList<String>();
            for (var call : calls) {
                var response = call.get(20, TimeUnit.SECONDS);
                statuses.add(response.statusCode());
                ids.add(response.jsonPath().getString("eventId"));
            }
            assertThat(statuses).containsExactlyInAnyOrder(202, 200, 200, 200, 200, 200);
            assertThat(ids).doesNotContainNull().containsOnly(ids.getFirst());
        }
        submit(new PlaceOrder(id, "OTHER", 3, 499)).then().statusCode(409);
        completed();
        assertThat(db.queryForObject("SELECT count(*) FROM outbox WHERE order_id=?", Long.class, id)).isEqualTo(2);
    }

    @Test @Feature("API validation")
    void invalidOrderAndInvalidTraceAreRejectedBeforeSubmission() {
        submit(new PlaceOrder(id, "INVALID", 0, 9)).then().statusCode(400);
        given().port(port).contentType("application/json").header("X-Correlation-Id", "not valid")
                .body(order).post("/api/orders").then().statusCode(400);
        given().port(port).get("/api/orders/" + key).then().statusCode(404);
        assertThat(store.find(id)).isEmpty();
    }

    @Test @Feature("Atomicity")
    void rollingBackTheOrderSuppressesDispatch() {
        tx.executeWithoutResult(status -> {
            store.submit(order, trace);
            assertThat(db.queryForObject("SELECT count(*) FROM outbox WHERE order_id=?", Long.class, id)).isEqualTo(2);
            status.setRollbackOnly();
        });
        assertThat(store.find(id)).isEmpty();
        assertThat(db.queryForObject("SELECT count(*) FROM outbox WHERE order_id=?", Long.class, id)).isZero();
    }

    @Test @Feature("Delivery recovery")
    void temporaryPublishFailureRetriesOnlyTheAffectedLane() throws Exception {
        doThrow(new IllegalStateException("controlled failure")).doCallRealMethod()
                .when(publisher).publish(eq("ARTEMIS"), eq(key), eq(trace), anyString());
        create();
        completed();
        await().atMost(Duration.ofSeconds(10)).until(() -> sent("ARTEMIS") == 1 && sent("KAFKA") == 1);
        assertThat(db.queryForList("SELECT failures FROM outbox WHERE order_id=? ORDER BY lane",
                Integer.class, id)).containsExactly(1, 0);
    }

    @Test @Feature("Delivery recovery")
    void kafkaRestartCatchesUpWithPayment() {
        var listener = kafkaRegistry.getListenerContainer("inventoryListener");
        listener.stop();
        try {
            create();
            await().atMost(Duration.ofSeconds(15)).until(() -> sent("KAFKA") == 1 && ledger.payment(id) != null);
            assertThat(report.one(id).issues()).containsExactly("inventory.missing");
        } finally {
            listener.start();
        }
        var receipt = completed().inventory();
        var partition = new org.apache.kafka.common.TopicPartition(INVENTORY, receipt.partition());
        try (var admin = org.apache.kafka.clients.admin.Admin.create(
                java.util.Map.of("bootstrap.servers", servers))) {
            await().atMost(Duration.ofSeconds(15)).until(() -> {
                var offsets = admin.listConsumerGroupOffsets("mq-lab.inventory.v1")
                        .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
                return offsets.containsKey(partition) && offsets.get(partition).offset() > receipt.offset();
            });
        }
    }

    @Test @Feature("Ordering")
    void lateConflictingCreationCannotReplaceCommittedState() throws Exception {
        var current = create();
        var before = completed();
        var stale = OrderEvent.create(new PlaceOrder(id, "BOOK-9", 1, 499), trace,
                UUID.randomUUID(), current.createdAtMs() - 1000);
        assertDeadLetter(codec.encode(stale), key);
        var after = report.one(id);
        assertThat(after.order()).isEqualTo(current);
        assertThat(after.inventory()).isEqualTo(before.inventory());
        assertThat(after.payment()).isEqualTo(before.payment());
        assertThat(after.verdict()).isEqualTo(QualityReport.Verdict.PASS);
    }

    @Test @Feature("Delivery recovery")
    void paymentListenerRestartDrainsBacklog() {
        var listener = jmsRegistry.getListenerContainer("paymentsListener");
        listener.stop();
        try {
            create();
            await().atMost(Duration.ofSeconds(15)).until(() -> sent("ARTEMIS") == 1 && ledger.inventory(id) != null);
            assertThat(report.one(id).issues()).containsExactly("payment.missing");
        } finally {
            listener.start();
        }
        completed();
    }

    @Test @Feature("Data quality")
    void reconciliationExposesSingleCentDifference() {
        create();
        completed();
        var filter = Filters.eq("_id", key);
        try {
            ledger.payments().updateOne(filter, Updates.inc("totalCents", 1L));
            var result = report.one(id);
            assertThat(result.verdict()).isEqualTo(QualityReport.Verdict.MISMATCH);
            assertThat(result.issues()).containsExactly("payment.totalCents");
        } finally {
            ledger.payments().updateOne(filter, Updates.set("totalCents", 1497L));
        }
        completed();
    }

    @Test @Feature("Kafka ordering")
    void keyedReplaysKeepOffsetOrderAndOriginalReservation() throws Exception {
        String body = codec.encode(create());
        var first = completed().inventory();
        try (var probe = new KafkaProbe(servers, INVENTORY)) {
            for (int i = 0; i < 3; i++) {
                var record = new ProducerRecord<>(INVENTORY, key, body);
                record.headers().add(CORRELATION, trace.getBytes(UTF_8));
                record.headers().add("sequence", Integer.toString(i).getBytes(UTF_8));
                kafka.send(record).get(10, TimeUnit.SECONDS);
            }
            var records = probe.next(key, 3);
            assertThat(records).hasSize(3);
            for (int i = 0; i < 3; i++) {
                var r = records.get(i);
                assertThat(r.partition()).isEqualTo(first.partition());
                assertThat(r.offset()).isGreaterThan(i == 0 ? first.offset() : records.get(i - 1).offset());
                assertThat(new String(r.headers().lastHeader("sequence").value(), UTF_8)).isEqualTo("" + i);
            }
        }
        // A subsequent poison record on the same partition is a processing barrier for the replays.
        assertDeadLetter("{", key);
        assertThat(ledger.inventory(id)).isEqualTo(first);
    }

    private void assertDeadLetter(String body, String orderKey) throws Exception {
        try (var probe = new KafkaProbe(servers, DLT)) {
            publisher.publish("KAFKA", orderKey, trace, body);
            var dead = probe.next(orderKey, 1);
            assertThat(dead).hasSize(1);
            assertThat(dead.getFirst().value()).isEqualTo(body);
            assertThat(new String(dead.getFirst().headers().lastHeader(CORRELATION).value(), UTF_8)).isEqualTo(trace);
        }
    }

    @Test @Feature("Dead lettering")
    void unsupportedEventVersionCannotCreateAnInventoryRecord() throws Exception {
        var event = OrderEvent.create(order, trace, UUID.randomUUID(), System.currentTimeMillis());
        String invalid = codec.encode(event).replace("\"schemaVersion\":1", "\"schemaVersion\":2");
        assertDeadLetter(invalid, key);
        assertThat(ledger.inventory(id)).isNull();
    }

    @Test @Feature("Redelivery")
    void duplicatePaymentIsHarmlessAndMalformedPaymentIsQuarantinedAfterThreeAttempts() throws Exception {
        String body = codec.encode(create());
        var initial = completed().payment();
        publisher.publish("ARTEMIS", key, trace, body);
        publisher.publish("ARTEMIS", key, trace, "invalid-json");
        var dead = await().atMost(Duration.ofSeconds(25)).until(
                () -> jms.receiveSelected(DLQ, "JMSCorrelationID = '" + trace + "'"), java.util.Objects::nonNull);
        assertThat(((TextMessage) dead).getText()).isEqualTo("invalid-json");
        assertThat(dead.getIntProperty("attempts")).isEqualTo(3);
        assertThat(dead.getStringProperty("failureType")).isEqualTo("InvalidEvent");
        assertThat(ledger.payment(id)).isEqualTo(initial);
        assertThat(ledger.payments().countDocuments(Filters.eq("_id", key))).isEqualTo(1);
    }
}
