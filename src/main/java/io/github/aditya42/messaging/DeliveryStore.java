package io.github.aditya42.messaging;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.UpdateOptions;
import java.util.UUID;
import org.bson.Document;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class DeliveryStore {
    private final JdbcTemplate db;
    private final MongoTemplate mongo;
    private final OrderStore orders;

    public DeliveryStore(JdbcTemplate db, MongoTemplate mongo, OrderStore orders) {
        this.db = db;
        this.mongo = mongo;
        this.orders = orders;
    }

    private void requireCanonical(OrderEvent event) {
        if (!orders.find(event.orderId()).filter(event::equals).isPresent()) {
            throw new InvalidEvent("Order data differs from the committed source");
        }
    }

    public void reserve(OrderEvent event, int partition, long offset) {
        requireCanonical(event);
        db.update("""
                INSERT INTO inventory(order_id,event_id,correlation_id,sku,quantity,partition_id,record_offset,applied_ms)
                VALUES(?,?,?,?,?,?,?,?) ON CONFLICT (order_id) DO NOTHING
                """, event.orderId(), event.eventId(), event.correlationId(), event.sku(), event.quantity(),
                partition, offset, System.currentTimeMillis());
    }

    MongoCollection<Document> payments() {
        return mongo.getCollection("payments");
    }

    // A payment is a simulated ledger entry, never a call to an external payment processor.
    public void authorize(OrderEvent event, int deliveries) {
        requireCanonical(event);
        var document = new Document("eventId", event.eventId().toString())
                .append("correlationId", event.correlationId())
                .append("totalCents", event.totalCents()).append("status", "AUTHORIZED")
                .append("appliedMs", System.currentTimeMillis()).append("deliveries", deliveries);
        payments().updateOne(Filters.eq("_id", event.orderId().toString()),
                new Document("$setOnInsert", document), new UpdateOptions().upsert(true));
    }

    public record Inventory(UUID eventId, String correlationId, String sku, int quantity,
                            int partition, long offset, long appliedMs) {}
    public record Payment(String eventId, String correlationId, Long totalCents, String status,
                          long appliedMs, int deliveries) {}

    public Inventory inventory(UUID id) {
        return db.query("SELECT * FROM inventory WHERE order_id=?", (rs, i) -> new Inventory(
                rs.getObject("event_id", UUID.class), rs.getString("correlation_id"), rs.getString("sku"),
                rs.getInt("quantity"), rs.getInt("partition_id"), rs.getLong("record_offset"),
                rs.getLong("applied_ms")), id).stream().findFirst().orElse(null);
    }

    public Payment payment(UUID id) {
        var row = payments().find(Filters.eq("_id", id.toString())).first();
        if (row == null) return null;
        return new Payment(row.getString("eventId"), row.getString("correlationId"),
                row.getLong("totalCents"), row.getString("status"), row.getLong("appliedMs"),
                row.getInteger("deliveries"));
    }
}
