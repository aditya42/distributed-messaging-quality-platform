package io.github.aditya42.messaging;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import java.util.UUID;

public record PlaceOrder(
        @NotNull UUID orderId,
        @NotNull @Pattern(regexp = "[A-Z0-9][A-Z0-9_-]{0,47}") String sku,
        @Min(1) @Max(10000) int quantity,
        @Min(1) @Max(100000000) long unitPriceCents) {
}
