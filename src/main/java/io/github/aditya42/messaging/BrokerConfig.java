package io.github.aditya42.messaging;

import jakarta.jms.ConnectionFactory;
import java.time.Duration;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.autoconfigure.jms.DefaultJmsListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jms.config.DefaultJmsListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class BrokerConfig {
    public static final String INVENTORY = "inventory.orders.v1";
    public static final String DLT = INVENTORY + ".DLT";
    public static final String PAYMENTS = "payments.orders.v1";
    public static final String DLQ = PAYMENTS + ".DLQ";
    public static final String CORRELATION = "correlationId";

    @Bean
    KafkaAdmin.NewTopics topics() {
        return new KafkaAdmin.NewTopics(
                TopicBuilder.name(INVENTORY).partitions(3).replicas(1).build(),
                TopicBuilder.name(DLT).partitions(3).replicas(1).build());
    }

    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template) {
        var publisher = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(DLT, record.partition()));
        publisher.setFailIfSendResultIsError(true);
        publisher.setWaitForSendResultTimeout(Duration.ofSeconds(15));
        var handler = new DefaultErrorHandler(publisher, new FixedBackOff(300, 2));
        handler.addNotRetryableExceptions(InvalidEvent.class);
        return handler;
    }

    @Bean
    DefaultJmsListenerContainerFactory paymentsFactory(ConnectionFactory connection,
            DefaultJmsListenerContainerFactoryConfigurer configurer) {
        var factory = new DefaultJmsListenerContainerFactory();
        configurer.configure(factory, connection);
        factory.setSessionTransacted(true);
        factory.setConcurrency("1");
        return factory;
    }
}
