package com.clickhouse.kafka.connect.source.convert;

import java.time.Duration;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

/** One scratch broker and Schema Registry for the converter tests, started on first use. */
final class SchemaRegistry {

    private static final String KAFKA_IMAGE = "confluentinc/cp-server:7.9.11";
    private static final String REGISTRY_IMAGE = "confluentinc/cp-schema-registry:7.9.11";
    private static final int REGISTRY_PORT = 8081;

    private static final String URL = start();

    private SchemaRegistry() {}

    static String url() {
        return URL;
    }

    private static String start() {
        Network network = Network.newNetwork();
        ConfluentKafkaContainer kafka =
                new ConfluentKafkaContainer(
                                DockerImageName.parse(KAFKA_IMAGE)
                                        .asCompatibleSubstituteFor("confluentinc/cp-kafka"))
                        .withNetwork(network)
                        .withListener("kafka:19092")
                        .withEnv("KAFKA_CONFLUENT_LICENSE_TOPIC_REPLICATION_FACTOR", "1")
                        .withEnv("KAFKA_CONFLUENT_BALANCER_TOPIC_REPLICATION_FACTOR", "1")
                        .withEnv("KAFKA_CONFLUENT_METRICS_REPORTER_TOPIC_REPLICAS", "1")
                        .withEnv("KAFKA_METRIC_REPORTERS", "")
                        .withEnv("KAFKA_CONFLUENT_METRICS_ENABLE", "false");
        GenericContainer<?> registry =
                new GenericContainer<>(REGISTRY_IMAGE)
                        .withNetwork(network)
                        .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                        .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:" + REGISTRY_PORT)
                        .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "kafka:19092")
                        .withExposedPorts(REGISTRY_PORT)
                        .waitingFor(
                                Wait.forHttp("/subjects")
                                        .forPort(REGISTRY_PORT)
                                        .withStartupTimeout(Duration.ofMinutes(2)));
        kafka.start();
        registry.start();
        return "http://" + registry.getHost() + ":" + registry.getMappedPort(REGISTRY_PORT);
    }
}
