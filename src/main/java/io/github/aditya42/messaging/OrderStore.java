package io.github.aditya42.messaging;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class OrderStore {
    private final JdbcTemplate db;
    private final EventCodec codec;

    public OrderStore(JdbcTemplate db, EventCodec codec) {
        this.db = db;
        this.codec = codec;
    }

    public record Acceptance(OrderEvent event, boolean created) {}

    @Transactional
    public Acceptance submit(PlaceOrder request, String correlationId) {
        var event = OrderEvent.create(request, correlationId, UUID.randomUUID(), System.currentTimeMillis());
        event.validate(request.orderId().toString(), correlationId);
        int inserted = db.update("""
                INSERT INTO orders(order_id, event_id, correlation_id, sku, quantity, unit_price_cents,
                                   total_cents, created_ms) VALUES(?,?,?,?,?,?,?,?)
                ON CONFLICT (order_id) DO NOTHING
                """, event.orderId(), event.eventId(), event.correlationId(), event.sku(), event.quantity(),
                event.unitPriceCents(), event.totalCents(), event.createdAtMs());
        if (inserted == 0) {
            var original = find(request.orderId()).orElseThrow();
            if (!original.sameRequest(request)) throw new OrderConflict();
            return new Acceptance(original, false);
        }
        String body = codec.encode(event);
        db.update("""
                INSERT INTO outbox(order_id, lane, body)
                VALUES (?, 'KAFKA', ?), (?, 'ARTEMIS', ?)
                """, event.orderId(), body, event.orderId(), body);
        return new Acceptance(event, true);
    }

    public Optional<OrderEvent> find(UUID id) {
        return db.query("SELECT * FROM orders WHERE order_id=?", this::map, id).stream().findFirst();
    }

    public List<OrderEvent> recent(int count) {
        return db.query("SELECT * FROM orders ORDER BY created_ms DESC, order_id LIMIT ?", this::map, count);
    }

    private OrderEvent map(ResultSet rs, int row) throws SQLException {
        return new OrderEvent(1, OrderEvent.TYPE, rs.getObject("event_id", UUID.class),
                rs.getObject("order_id", UUID.class), rs.getString("correlation_id"),
                rs.getLong("created_ms"), rs.getString("sku"), rs.getInt("quantity"),
                rs.getLong("unit_price_cents"), rs.getLong("total_cents"));
    }

    static class OrderConflict extends RuntimeException {}
}
