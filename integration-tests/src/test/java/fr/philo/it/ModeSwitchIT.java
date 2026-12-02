package fr.philo.it;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class ModeSwitchIT {
    private static final int N = 5;

    @Test
    @DisplayName("GATE → TOKEN → PAIR_LOCK → GATE sans redémarrer les microservices, sans violation")
    @SuppressWarnings("unchecked")
    void basculesSuccessives() throws Exception {
        try (Cluster c = new Cluster(N)) {
            c.monitor(Map.of());
            c.supervisor(Map.of());
            c.philosophers(N, "GATE", Map.of());
            c.startAll(N);

            for (String mode : List.of("TOKEN", "PAIR_LOCK", "GATE")) {
                Map<String, Object> r = c.http.post().uri(c.monitorUrl() + "/api/mode?mode=" + mode + "&scenario=defavorable")
                        .retrieve().body(Map.class);
                assertThat(r.get("mode")).isEqualTo(mode);
                for (int i = 0; i < N; i++) assertThat(c.philosopher(i).get("mode")).isEqualTo(mode);
                await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(300))
                        .until(() -> ((Number) c.monitorStats().get("totalMeals")).intValue() >= 30);
                assertThat(((Number) c.monitorStats().get("violations")).intValue()).as("mode %s", mode).isZero();
            }
        }
    }

    @Test
    @DisplayName("Bascule impossible (ZooKeeper injoignable) : tout le monde revient au mode précédent")
    @SuppressWarnings("unchecked")
    void basculeRefuseeRetourArriere() throws Exception {
        try (Cluster c = new Cluster(N)) {
            c.monitor(Map.of());
            c.philosophers(N, "GATE", Map.of("philo.zookeeper", "localhost:1"));
            c.startAll(N);
            int status = c.http.post().uri(c.monitorUrl() + "/api/mode?mode=ZOOKEEPER")
                    .exchange((req, res) -> res.getStatusCode().value());
            assertThat(status).isEqualTo(503);
            for (int i = 0; i < N; i++) {
                assertThat(c.philosopher(i).get("mode")).isEqualTo("GATE");
                assertThat(c.philosopher(i).get("running")).isEqualTo(true);
            }
        }
    }
}
