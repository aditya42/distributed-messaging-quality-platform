package io.github.aditya42.messaging;

import static io.github.aditya42.messaging.DeliveryStore.*;
import static io.github.aditya42.messaging.QualityReport.*;
import static io.github.aditya42.messaging.QualityReport.Verdict.*;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.UUID;
import org.junit.jupiter.api.Test;

class QualityReportTest {
    private final OrderEvent event = OrderEvent.create(
            new PlaceOrder(UUID.randomUUID(), "MUG", 2, 350), "abc", UUID.randomUUID(), 1000);
    private final Inventory item = new Inventory(event.eventId(), "abc", "MUG", 2, 0, 10, 1100);
    private final Payment charge = new Payment(event.eventId().toString(), "abc", 700L, "AUTHORIZED", 1200, 1);

    @Test void pendingBecomesOverdue() {
        assertThat(assess(event, item, null, 1200, 200).verdict()).isEqualTo(PENDING);
        assertThat(assess(event, item, null, 1201, 200).verdict()).isEqualTo(OVERDUE);
    }

    @Test void slowestProjectionDefinesLatency() {
        var result = assess(event, item, charge, 89000, 200);
        assertThat(result.latencyMs()).isEqualTo(200);
        assertThat(result.verdict()).isEqualTo(PASS);
        assertThat(assess(event, item, charge, 89000, 199).verdict()).isEqualTo(LATE);
    }

    @Test void flagsEveryMismatch() {
        var wrongItem = new Inventory(UUID.randomUUID(), "abc", "BOOK", 3, 0, 11, 1100);
        var wrongCharge = new Payment(event.eventId().toString(), "def", 701L, "DECLINED", 1200, 1);
        var result = assess(event, wrongItem, wrongCharge, 1400, 200);
        assertThat(result.verdict()).isEqualTo(MISMATCH);
        assertThat(result.issues()).containsExactly("inventory.eventId", "inventory.sku", "inventory.quantity",
                "payment.correlationId", "payment.totalCents", "payment.status");
    }
}
