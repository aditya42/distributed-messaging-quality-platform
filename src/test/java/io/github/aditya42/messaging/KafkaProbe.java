package io.github.aditya42.messaging;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

// Manually assigned, read-only observer. Never joins the application's consumer group.
final class KafkaProbe implements AutoCloseable {
    private final KafkaConsumer<String, String> reader;

    KafkaProbe(String servers, String topic) {
        reader = new KafkaConsumer<>(Map.of("bootstrap.servers", servers, "enable.auto.commit", "false",
                "auto.offset.reset", "latest"), new StringDeserializer(), new StringDeserializer());
        var partitions = reader.partitionsFor(topic).stream()
                .map(p -> new TopicPartition(topic, p.partition())).toList();
        reader.assign(partitions);
        reader.seekToEnd(partitions);
        partitions.forEach(reader::position);
    }

    List<ConsumerRecord<String, String>> next(String key, int count) {
        var collected = new ArrayList<ConsumerRecord<String, String>>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(25);
        while (collected.size() < count && System.nanoTime() < deadline) {
            reader.poll(Duration.ofMillis(200)).forEach(record -> {
                if (key.equals(record.key())) collected.add(record);
            });
        }
        return collected;
    }

    public void close() {
        reader.close(Duration.ofSeconds(2));
    }
}
