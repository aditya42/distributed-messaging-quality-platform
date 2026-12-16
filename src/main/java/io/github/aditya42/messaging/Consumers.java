package io.github.aditya42.messaging;

import static io.github.aditya42.messaging.BrokerConfig.*;

import jakarta.jms.*;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jms.annotation.JmsListener;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class Consumers {
    private final EventCodec codec;
    private final DeliveryStore ledger;

    public Consumers(EventCodec codec, DeliveryStore ledger) {
        this.codec = codec;
        this.ledger = ledger;
    }

    @KafkaListener(id = "inventoryListener", idIsGroup = false, topics = INVENTORY)
    public void inventory(ConsumerRecord<String, String> record) {
        var header = record.headers().lastHeader(CORRELATION);
        String trace = header == null || header.value() == null ? null :
                new String(header.value(), StandardCharsets.UTF_8);
        OrderEvent event = codec.decode(record.value(), record.key(), trace);
        ledger.reserve(event, record.partition(), record.offset());
    }

    @JmsListener(id = "paymentsListener", destination = PAYMENTS, containerFactory = "paymentsFactory")
    public void payment(Message message, Session session) throws JMSException {
        int attempt = message.getIntProperty("JMSXDeliveryCount");
        String body = message instanceof TextMessage text ? text.getText() : null;
        try {
            var event = codec.decode(body, message.getStringProperty("orderId"), message.getJMSCorrelationID());
            ledger.authorize(event, attempt);
        } catch (RuntimeException failed) {
            // Roll back twice. On attempt three, consume and enqueue the failure in one JMS transaction.
            if (attempt < 3) throw failed;
            var dead = session.createTextMessage(body);
            dead.setJMSCorrelationID(message.getJMSCorrelationID());
            dead.setStringProperty("failureType", failed.getClass().getSimpleName());
            dead.setStringProperty("sourceMessageId", message.getJMSMessageID());
            dead.setIntProperty("attempts", attempt);
            try (var producer = session.createProducer(session.createQueue(DLQ))) {
                producer.send(dead, DeliveryMode.PERSISTENT, Message.DEFAULT_PRIORITY, 0);
            }
        }
    }
}
