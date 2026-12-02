package fr.philo.it;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Tag("docker")
@Testcontainers
class ContainersIT {
    @Container
    static final GenericContainer<?> ZOOKEEPER = new GenericContainer<>(DockerImageName.parse("zookeeper:3.9.3"))
            .withExposedPorts(2181);

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:4.1.0"));

    @Test
    @DisplayName("Philosophes ZooKeeper + événements Kafka sur infrastructure réelle")
    void infrastructureReelle() throws Exception {
        String zk = ZOOKEEPER.getHost() + ":" + ZOOKEEPER.getMappedPort(2181);
        try (Cluster c = new Cluster(5)) {
            c.monitor(Map.of("monitor.kafka.enabled", true, "spring.kafka.bootstrap-servers", KAFKA.getBootstrapServers()));
            c.philosophers(5, "ZOOKEEPER", Map.of("philo.meals", 5, "philo.zookeeper", zk, "philo.events", "kafka",
                    "spring.kafka.bootstrap-servers", KAFKA.getBootstrapServers()));
            c.startAll(5);
            await().atMost(Duration.ofSeconds(120)).pollInterval(Duration.ofMillis(500))
                    .until(() -> ((Number) c.monitorStats().get("totalMeals")).intValue() == 25);
            assertThat(c.monitorStats().get("violations")).isEqualTo(0);
        }
    }
}
