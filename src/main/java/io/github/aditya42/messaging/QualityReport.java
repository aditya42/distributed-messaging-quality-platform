package io.github.aditya42.messaging;

import static io.github.aditya42.messaging.DeliveryStore.*;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

@Service
public class QualityReport {
    public enum Verdict { PENDING, PASS, LATE, MISMATCH, OVERDUE }
    public record Result(OrderEvent order, Inventory inventory, Payment payment,
                         Verdict verdict, Long latencyMs, List<String> issues) {}
    public record Summary(long targetMs, int sampled, long passed, long pending, long failed, Long p95Ms,
                          long unsent, long retries, List<Result> results) {}

    private final OrderStore orders;
    private final DeliveryStore ledger;
    private final JdbcTemplate db;
    private final long target;

    public QualityReport(OrderStore orders, DeliveryStore ledger, JdbcTemplate db,
                         @Value("${lab.target-ms}") long target) {
        if (target < 1) throw new IllegalArgumentException("SLA_MS must be positive");
        this.orders = orders;
        this.ledger = ledger;
        this.db = db;
        this.target = target;
    }

    public Result one(UUID id) {
        return orders.find(id).map(this::read).orElseThrow(MissingOrder::new);
    }

    private Result read(OrderEvent event) {
        return assess(event, ledger.inventory(event.orderId()), ledger.payment(event.orderId()),
                System.currentTimeMillis(), target);
    }

    static Result assess(OrderEvent event, Inventory inventory, Payment payment, long now, long target) {
        var issues = new ArrayList<String>();
        if (inventory != null) {
            if (!event.eventId().equals(inventory.eventId())) issues.add("inventory.eventId");
            if (!event.correlationId().equals(inventory.correlationId())) issues.add("inventory.correlationId");
            if (!event.sku().equals(inventory.sku())) issues.add("inventory.sku");
            if (event.quantity() != inventory.quantity()) issues.add("inventory.quantity");
        }
        if (payment != null) {
            if (!event.eventId().toString().equals(payment.eventId())) issues.add("payment.eventId");
            if (!event.correlationId().equals(payment.correlationId())) issues.add("payment.correlationId");
            if (!Long.valueOf(event.totalCents()).equals(payment.totalCents())) issues.add("payment.totalCents");
            if (!"AUTHORIZED".equals(payment.status())) issues.add("payment.status");
        }
        boolean complete = inventory != null && payment != null;
        Long latency = complete ? Math.max(inventory.appliedMs(), payment.appliedMs()) - event.createdAtMs() : null;
        if (complete && latency < 0) issues.add("clock");
        Verdict verdict;
        if (!issues.isEmpty()) verdict = Verdict.MISMATCH;
        else if (!complete) verdict = now - event.createdAtMs() > target ? Verdict.OVERDUE : Verdict.PENDING;
        else verdict = latency > target ? Verdict.LATE : Verdict.PASS;
        if (inventory == null) issues.add("inventory.missing");
        if (payment == null) issues.add("payment.missing");
        if (verdict == Verdict.LATE) issues.add("latency.exceeded");
        return new Result(event, inventory, payment, verdict, latency, List.copyOf(issues));
    }

    public Summary summary() {
        var results = orders.recent(50).stream().map(this::read).toList();
        long passed = results.stream().filter(r -> r.verdict == Verdict.PASS).count();
        long pending = results.stream().filter(r -> r.verdict == Verdict.PENDING).count();
        var latencies = results.stream().filter(r -> r.verdict == Verdict.PASS || r.verdict == Verdict.LATE)
                .map(Result::latencyMs).sorted().toList();
        Long p95 = latencies.isEmpty() ? null : latencies.get((int) Math.ceil(.95 * latencies.size()) - 1);
        long unsent = db.queryForObject("SELECT count(*) FROM outbox WHERE sent_at IS NULL", Long.class);
        long retries = db.queryForObject("SELECT coalesce(sum(failures),0) FROM outbox", Long.class);
        return new Summary(target, results.size(), passed, pending, results.size() - passed - pending,
                p95, unsent, retries, results);
    }

    static class MissingOrder extends RuntimeException {}
}
