package io.github.aditya42.messaging;

import static io.github.aditya42.messaging.BrokerConfig.*;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.jms.core.JmsTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class OrderPublisher {
    private final KafkaTemplate<String, String> kafka;
    private final JmsTemplate jms;

    public OrderPublisher(KafkaTemplate<String, String> kafka, JmsTemplate jms) {
        this.kafka = kafka;
        this.jms = jms;
    }

    public void publish(String lane, String id, String correlationId, String body) throws Exception {
        switch (lane) {
            case "KAFKA" -> {
                var record = new ProducerRecord<>(INVENTORY, id, body);
                record.headers().add(CORRELATION, correlationId.getBytes(StandardCharsets.UTF_8));
                kafka.send(record).get(15, TimeUnit.SECONDS);
            }
            case "ARTEMIS" -> jms.send(PAYMENTS, session -> {
                var message = session.createTextMessage(body);
                message.setJMSCorrelationID(correlationId);
                message.setStringProperty("orderId", id);
                return message;
            });
            default -> throw new IllegalArgumentException("Unknown lane");
        }
    }
}
