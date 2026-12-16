package io.github.aditya42.messaging;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import jakarta.jms.Session;
import jakarta.jms.TextMessage;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ConsumerTest {
    private final EventCodec codec = new EventCodec();
    private final DeliveryStore ledger = mock(DeliveryStore.class);
    private final Consumers consumer = new Consumers(codec, ledger);
    private final PlaceOrder request = new PlaceOrder(UUID.randomUUID(), "CAM-2", 4, 125);
    private final OrderEvent event = OrderEvent.create(request, "trace", UUID.randomUUID(), 1234567);
    private final String body = codec.encode(event);

    private OrderEvent read(String content) {
        return codec.decode(content, request.orderId().toString(), "trace");
    }

    @Test void roundTripWithExtraField() {
        assertThat(read(body.replace("{", "{\"region\":\"west\","))).isEqualTo(event);
    }

    @ParameterizedTest
    @ValueSource(strings = {"null", "{}", "[]", "invalid", "{\"schemaVersion\":2}"})
    void rejectsMalformedPayloads(String value) {
        assertThatThrownBy(() -> read(value)).isInstanceOf(InvalidEvent.class);
    }

    @Test void rejectsUnknownVersion() {
        assertThatThrownBy(() -> read(body.replace("\"schemaVersion\":1", "\"schemaVersion\":2")))
                .isInstanceOf(InvalidEvent.class);
    }

    @Test void rejectsDuplicateJsonKeysAndTrailingValues() {
        assertThatThrownBy(() -> read(body.replace("{", "{\"quantity\":4,"))).isInstanceOf(InvalidEvent.class);
        assertThatThrownBy(() -> read(body + " {}")).isInstanceOf(InvalidEvent.class);
    }

    @Test void rejectsInconsistentTotalAndFractionalQuantities() {
        assertThatThrownBy(() -> read(body.replace("\"totalCents\":500", "\"totalCents\":501")))
                .isInstanceOf(InvalidEvent.class);
        assertThatThrownBy(() -> read(body.replace("\"quantity\":4", "\"quantity\":4.5")))
                .isInstanceOf(InvalidEvent.class);
    }

    private ConsumerRecord<String,String> record(String key, String trace) {
        var record = new ConsumerRecord<>(BrokerConfig.INVENTORY, 2, 41L, key, body);
        record.headers().add(BrokerConfig.CORRELATION, trace.getBytes(StandardCharsets.UTF_8));
        return record;
    }

    @Test void preservesPartitionAndOffset() {
        consumer.inventory(record(request.orderId().toString(), "trace"));
        verify(ledger).reserve(event, 2, 41);
    }

    @Test void rejectsKeyOrCorrelationMismatchBeforeWriting() {
        assertThatThrownBy(() -> consumer.inventory(record("other", "trace"))).isInstanceOf(InvalidEvent.class);
        assertThatThrownBy(() -> consumer.inventory(record(request.orderId().toString(), "wrong")))
                .isInstanceOf(InvalidEvent.class);
        verifyNoInteractions(ledger);
    }

    @Test void firstPaymentFailurePropagatesForBrokerRollback() throws Exception {
        var message = mock(TextMessage.class);
        var session = mock(Session.class);
        when(message.getText()).thenReturn(body);
        when(message.getJMSCorrelationID()).thenReturn("trace");
        when(message.getStringProperty("orderId")).thenReturn(request.orderId().toString());
        when(message.getIntProperty("JMSXDeliveryCount")).thenReturn(1);
        doThrow(new IllegalStateException("temporarily unavailable")).when(ledger).authorize(event, 1);
        assertThatThrownBy(() -> consumer.payment(message, session)).isInstanceOf(IllegalStateException.class);
        verifyNoInteractions(session);
    }
}
