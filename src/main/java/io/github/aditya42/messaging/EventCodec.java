package io.github.aditya42.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.springframework.stereotype.Component;

@Component
public class EventCodec {
    // Consumer v1 permits additive metadata but requires exact scalar types for known fields.
    private final JsonMapper mapper = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .build();

    public String encode(OrderEvent event) {
        try {
            return mapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot encode order", e);
        }
    }

    public OrderEvent decode(String body, String key, String correlationId) {
        if (body == null) throw new InvalidEvent("Empty message");
        try {
            var event = mapper.readValue(body, OrderEvent.class);
            if (event == null) throw new InvalidEvent("Missing event");
            event.validate(key, correlationId);
            return event;
        } catch (JsonProcessingException e) {
            throw new InvalidEvent("Malformed event");
        }
    }
}
