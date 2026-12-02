package fr.philo.it;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class TokenClusterIT {
    private static final int N = 5;
    private static final int MEALS = 8;

    @Test
    @DisplayName("5 philosophes affamés en même temps : tous mangent, aucune fourchette partagée simultanément")
    void protocoleNominal() throws Exception {
        try (Cluster c = new Cluster(N)) {
            c.monitor(Map.of());
            c.philosophers(N, "TOKEN", Map.of("philo.meals", MEALS, "philo.think-min-ms", 0, "philo.think-max-ms", 5));
            c.startAll(N);
            await().atMost(Duration.ofSeconds(90)).pollInterval(Duration.ofMillis(300)).until(() -> c.allStopped(N));
            await().atMost(Duration.ofSeconds(10)).until(() -> ((Number) c.monitorStats().get("totalMeals")).intValue() == N * MEALS);

            Map<String, Object> s = c.monitorStats();
            assertThat(s.get("violations")).isEqualTo(0);
            assertThat(((Number) s.get("fairnessJain")).doubleValue()).isEqualTo(1.0);
            for (int i = 0; i < N; i++) assertThat(c.philosopher(i).get("meals")).isEqualTo(MEALS);
        }
    }

    @Test
    @DisplayName("Résilience : 30 % de messages perdus, délais, et un philosophe injoignable pendant 3 s")
    void protocoleSousPannes() throws Exception {
        try (Cluster c = new Cluster(N)) {
            c.monitor(Map.of());
            c.philosophers(N, "TOKEN", Map.of("philo.meals", MEALS, "philo.chaos.drop-rate", 0.3, "philo.chaos.delay-ms", 15));
            c.startAll(N);
            Thread.sleep(1_500);
            c.chaos(2, "down=true");
            Thread.sleep(3_000);
            c.chaos(2, "down=false");
            await().atMost(Duration.ofSeconds(150)).pollInterval(Duration.ofMillis(500)).until(() -> c.allStopped(N));
            await().atMost(Duration.ofSeconds(10)).until(() -> ((Number) c.monitorStats().get("totalMeals")).intValue() == N * MEALS);
            assertThat(c.monitorStats().get("violations")).isEqualTo(0);
            Map<?, ?> chaos = c.http.get().uri(c.philosopherUrl(0) + "/chaos").retrieve().body(Map.class);
            assertThat(((Number) chaos.get("dropped")).intValue()).isPositive();
        }
    }

    @Test
    @DisplayName("Crash puis reprise : P2 est arrêté brutalement puis relancé sur son stockage stable, aucun jeton dupliqué ni perdu")
    @SuppressWarnings("unchecked")
    void crashEtReprise(@org.junit.jupiter.api.io.TempDir java.nio.file.Path state) throws Exception {
        Map<String, Object> props = Map.of("philo.meals", 12, "philo.state-dir", state.toString());
        try (Cluster c = new Cluster(N)) {
            c.monitor(Map.of());
            c.philosophers(N, "TOKEN", props);
            c.startAll(N);
            Thread.sleep(1_500);
            c.crash(2);
            Thread.sleep(2_000);
            c.startPhilosopher(2, N, "TOKEN", props);
            c.http.post().uri(c.philosopherUrl(2) + "/philosopher/start").retrieve().toBodilessEntity();
            await().atMost(Duration.ofSeconds(150)).pollInterval(Duration.ofMillis(500)).until(() -> c.allStopped(N));
            Map<String, Object> token = c.http.get().uri(c.philosopherUrl(2) + "/token/state").retrieve().body(Map.class);
            assertThat(token.get("recoveredFromCrash")).isEqualTo(true);
            assertThat(c.monitorStats().get("violations")).isEqualTo(0);
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                java.util.List<Integer> all = new java.util.ArrayList<>();
                for (int i = 0; i < N; i++) {
                    Map<String, Object> s = c.http.get().uri(c.philosopherUrl(i) + "/token/state").retrieve().body(Map.class);
                    ((java.util.List<Map<String, Object>>) s.get("tokens")).forEach(t -> all.add((Integer) t.get("fork")));
                }
                assertThat(all).containsExactlyInAnyOrder(0, 1, 2, 3, 4);
            });
        }
    }
}
