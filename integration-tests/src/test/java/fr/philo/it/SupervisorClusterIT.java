package fr.philo.it;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class SupervisorClusterIT {
    private static final int N = 5;

    @Test
    @DisplayName("§3.2 avec verrou : tous les repas faits, aucune violation (superviseur et moniteur)")
    void avecVerrou() throws Exception {
        try (Cluster c = new Cluster(N)) {
            c.monitor(Map.of());
            c.supervisor(Map.of("supervisor.critical-latency-ms", 20));
            c.philosophers(N, "PAIR_LOCK", Map.of("philo.meals", 10, "philo.think-min-ms", 0, "philo.think-max-ms", 5, "philo.poll-ms", 10));
            c.startAll(N);
            await().atMost(Duration.ofSeconds(120)).pollInterval(Duration.ofMillis(300)).until(() -> c.allStopped(N));
            await().atMost(Duration.ofSeconds(10)).until(() -> ((Number) c.monitorStats().get("totalMeals")).intValue() == N * 10);
            assertThat(c.monitorStats().get("violations")).isEqualTo(0);
            assertThat(c.supervisorState().get("violations")).isEqualTo(0);
            assertThat(c.supervisorState().get("illegalReleases")).isEqualTo(0);
        }
    }

    @Test
    @DisplayName("§3.1 sans verrou : requêtes simultanées → une fourchette attribuée à deux philosophes")
    void sansVerrouViolations() throws Exception {
        try (Cluster c = new Cluster(N)) {
            c.monitor(Map.of());
            c.supervisor(Map.of("supervisor.critical-latency-ms", 20));
            c.philosophers(N, "PAIR_NOLOCK", Map.of("philo.meals", 15, "philo.think-min-ms", 0, "philo.think-max-ms", 5, "philo.poll-ms", 10));
            c.startAll(N);
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(300))
                    .until(() -> ((Number) c.supervisorState().get("violations")).intValue() > 0);
        }
    }

    @Test
    @DisplayName("§2 naïf : tous prennent leur fourchette gauche → interblocage détecté par le moniteur")
    void naifInterblocage() throws Exception {
        try (Cluster c = new Cluster(N)) {
            c.monitor(Map.of());
            c.supervisor(Map.of("supervisor.critical-latency-ms", 0));
            c.philosophers(N, "NAIVE", Map.of("philo.think-min-ms", 0, "philo.think-max-ms", 0,
                    "philo.eat-min-ms", 200, "philo.eat-max-ms", 200, "philo.poll-ms", 20));
            c.startAll(N);
            await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(300))
                    .until(() -> Boolean.TRUE.equals(c.monitorStats().get("deadlockSuspected")));
            Map<String, Object> st = c.supervisorState();
            int[] owners = c.http.get().uri(c.supervisorUrl() + "/forks").retrieve().body(Owners.class).owners();
            assertThat(owners).doesNotContain(-1);
            System.out.println("Naïf : doubles attributions avant l'interblocage = " + st.get("violations"));
        }
    }

    record Owners(int[] owners) { }
}
