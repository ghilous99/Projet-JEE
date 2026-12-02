package fr.philo.it;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class KafkaEventsIT {
    @Test
    @DisplayName("Les événements publiés dans Kafka sont consommés par le moniteur")
    void evenementsViaKafka() throws Exception {
        EmbeddedKafkaKraftBroker kafka = new EmbeddedKafkaKraftBroker(1, 3, "philo-events");
        kafka.afterPropertiesSet();
        try (Cluster c = new Cluster(3)) {
            String bootstrap = kafka.getBrokersAsString();
            c.monitor(Map.of("monitor.kafka.enabled", true, "spring.kafka.bootstrap-servers", bootstrap));
            c.philosophers(3, "TOKEN", Map.of("philo.meals", 4, "philo.events", "kafka",
                    "spring.kafka.bootstrap-servers", bootstrap));
            c.startAll(3);
            await().atMost(Duration.ofSeconds(90)).pollInterval(Duration.ofMillis(500))
                    .until(() -> ((Number) c.monitorStats().get("totalMeals")).intValue() == 12);
            assertThat(c.monitorStats().get("violations")).isEqualTo(0);
        } finally {
            kafka.destroy();
        }
    }
}
