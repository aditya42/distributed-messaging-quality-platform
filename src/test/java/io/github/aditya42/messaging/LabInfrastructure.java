package io.github.aditya42.messaging;

import java.time.Duration;
import java.util.stream.Stream;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;

abstract class LabInfrastructure {
    @DynamicPropertySource
    static void provision(DynamicPropertyRegistry properties) {
        if (Boolean.getBoolean("lab.external")) return;
        // Singleton containers live for this test JVM. Testcontainers cleans them up on exit.
        var sql = new PostgreSQLContainer<>("postgres:16-alpine");
        var mongo = new MongoDBContainer(DockerImageName.parse("mongo:7.0.14"));
        // A cold broker startup can take over a minute under CPU emulation.
        // Bound the readiness checks separately from the per-order latency assertions.
        var brokerStartup = Duration.ofMinutes(3);
        var kafka = new KafkaContainer("apache/kafka:3.9.1").withStartupTimeout(brokerStartup);
        var mq = new GenericContainer<>("apache/activemq-artemis:2.40.0-alpine")
                .withEnv("ARTEMIS_USER", "lab")
                .withEnv("ARTEMIS_PASSWORD", "labpass")
                .withExposedPorts(61616).withStartupTimeout(brokerStartup);
        Startables.deepStart(Stream.of(sql, mongo, kafka, mq)).join();
        properties.add("spring.datasource.url", sql::getJdbcUrl);
        properties.add("spring.datasource.username", sql::getUsername);
        properties.add("spring.datasource.password", sql::getPassword);
        properties.add("spring.data.mongodb.uri", () -> mongo.getReplicaSetUrl("lab"));
        properties.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        properties.add("spring.artemis.broker-url",
                () -> "tcp://" + mq.getHost() + ":" + mq.getMappedPort(61616));
        properties.add("spring.artemis.user", () -> "lab");
        properties.add("spring.artemis.password", () -> "labpass");
    }
}
