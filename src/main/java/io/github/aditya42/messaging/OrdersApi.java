package io.github.aditya42.messaging;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Pattern;
import java.net.URI;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api")
public class OrdersApi {
    private final OrderStore orders;
    private final QualityReport quality;

    public OrdersApi(OrderStore orders, QualityReport quality) {
        this.orders = orders;
        this.quality = quality;
    }

    @PostMapping("/orders")
    ResponseEntity<OrderEvent> place(@RequestBody @Valid PlaceOrder request,
            @RequestHeader(value = "X-Correlation-Id", required = false)
            @Pattern(regexp = OrderEvent.CORRELATION) String correlation) {
        var receipt = orders.submit(request, correlation == null ? UUID.randomUUID().toString() : correlation);
        var event = receipt.event();
        return ResponseEntity.status(receipt.created() ? HttpStatus.ACCEPTED : HttpStatus.OK)
                .location(URI.create("/api/orders/" + event.orderId()))
                .header("X-Correlation-Id", event.correlationId()).body(event);
    }

    @GetMapping("/orders/{id}")
    QualityReport.Result inspect(@PathVariable UUID id) {
        return quality.one(id);
    }

    @GetMapping("/quality")
    QualityReport.Summary summary() {
        return quality.summary();
    }

    @ExceptionHandler({com.mongodb.MongoTimeoutException.class,
            org.springframework.dao.DataAccessResourceFailureException.class,
            org.springframework.transaction.CannotCreateTransactionException.class})
    ProblemDetail unavailable() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
                "Ledger unavailable. Retry with the same order ID.");
    }

    @ExceptionHandler(OrderStore.OrderConflict.class)
    ProblemDetail conflict() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, "Order ID is already bound to different data");
    }

    @ExceptionHandler(QualityReport.MissingOrder.class)
    ProblemDetail missing() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, "Unknown order ID");
    }
}
