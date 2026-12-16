package io.github.aditya42.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
public class OutboxRelay {
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    private final JdbcTemplate db;
    private final TransactionTemplate tx;
    private final OrderPublisher publisher;

    public OutboxRelay(JdbcTemplate db, TransactionTemplate tx, OrderPublisher publisher) {
        this.db = db;
        this.tx = tx;
        this.publisher = publisher;
    }

    @Scheduled(fixedDelayString = "${lab.relay-ms}")
    public void kafka() { drain("KAFKA"); }

    @Scheduled(fixedDelayString = "${lab.relay-ms}")
    public void artemis() { drain("ARTEMIS"); }

    private void drain(String lane) {
        for (int i = 0; i < 24 && !Thread.currentThread().isInterrupted(); i++) {
            if (!Boolean.TRUE.equals(tx.execute(status -> sendOne(lane)))) break;
        }
    }

    record Work(long sequence, String key, String correlation, String body) {}

    // The row lock fences competing relays. A crash after send can replay the message.
    private boolean sendOne(String lane) {
        var rows = db.query("""
                SELECT b.sequence_id, b.order_id, o.correlation_id, b.body
                  FROM outbox b JOIN orders o ON o.order_id=b.order_id
                 WHERE b.lane=? AND b.sent_at IS NULL AND b.available_at <= now()
                 ORDER BY b.sequence_id LIMIT 1 FOR UPDATE OF b SKIP LOCKED
                """, (rs, i) -> new Work(rs.getLong(1), rs.getString(2), rs.getString(3),
                rs.getString(4)), lane);
        if (rows.isEmpty()) return false;
        var row = rows.getFirst();
        try {
            publisher.publish(lane, row.key, row.correlation, row.body);
        } catch (Exception e) {
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            log.warn("Retrying {} delivery for {} after {}", lane, row.key, e.getClass().getSimpleName());
            db.update("""
                    UPDATE outbox SET failures=failures+1, last_error=?,
                       available_at=clock_timestamp() + interval '1 second' * power(2,least(failures,5))
                     WHERE sequence_id=?
                    """, e.getClass().getSimpleName(), row.sequence);
            return false;
        }
        db.update("UPDATE outbox SET sent_at=clock_timestamp(),last_error=NULL WHERE sequence_id=?",
                row.sequence);
        return true;
    }
}
