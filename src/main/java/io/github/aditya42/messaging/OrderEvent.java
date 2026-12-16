package io.github.aditya42.messaging;

import java.util.UUID;

public record OrderEvent(int schemaVersion, String type, UUID eventId, UUID orderId,
                         String correlationId, long createdAtMs, String sku, int quantity,
                         long unitPriceCents, long totalCents) {
    public static final String TYPE = "ORDER_CREATED";
    public static final String CORRELATION = "[A-Za-z0-9][A-Za-z0-9._-]{0,79}";

    public static OrderEvent create(PlaceOrder request, String correlationId, UUID eventId, long now) {
        return new OrderEvent(1, TYPE, eventId, request.orderId(), correlationId, now, request.sku(),
                request.quantity(), request.unitPriceCents(),
                Math.multiplyExact(request.quantity(), request.unitPriceCents()));
    }

    public boolean sameRequest(PlaceOrder request) {
        return sku.equals(request.sku()) && quantity == request.quantity()
                && unitPriceCents == request.unitPriceCents() && orderId.equals(request.orderId());
    }

    public void validate(String key, String correlation) {
        if (schemaVersion != 1 || !TYPE.equals(type) || orderId == null || eventId == null
                || !orderId.toString().equals(key) || correlationId == null
                || !correlationId.matches(CORRELATION) || !correlationId.equals(correlation)
                || createdAtMs <= 0 || sku == null || !sku.matches("[A-Z0-9][A-Z0-9_-]{0,47}")
                || quantity < 1 || quantity > 10000 || unitPriceCents < 1 || unitPriceCents > 100000000
                || totalCents != quantity * unitPriceCents) {
            throw new InvalidEvent("Event identity, version or business fields are invalid");
        }
    }
}
