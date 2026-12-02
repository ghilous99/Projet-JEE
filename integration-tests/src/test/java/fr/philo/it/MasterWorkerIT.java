package fr.philo.it;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class MasterWorkerIT {
    @Test
    @DisplayName("Degrés et accessibilité distribués, puis worker lent et worker en panne")
    @SuppressWarnings("unchecked")
    void masterWorker() throws Exception {
        try (Cluster c = new Cluster(4)) {
            c.philosophers(4, "GATE", Map.of("philo.events", "none", "philo.task-timeout-ms", 800));
            String master = c.philosopherUrl(0);

            Map<String, Object> deg = c.http.post().uri(master + "/master/degree?nodes=20000&edges=200000&tasks=12")
                    .retrieve().body(Map.class);
            assertThat(deg.get("correct")).isEqualTo(true);
            assertThat((Map<String, Integer>) deg.get("tasksPerWorker")).hasSize(3);

            Map<String, Object> reach = c.http.post().uri(master + "/master/reach?nodes=20000&edges=60000&source=0&target=19999")
                    .retrieve().body(Map.class);
            assertThat(reach.get("correct")).isEqualTo(true);

            c.chaos(1, "delayMs=3000");
            c.chaos(2, "down=true");
            Map<String, Object> deg2 = c.http.post().uri(master + "/master/degree?nodes=20000&edges=200000&tasks=12")
                    .retrieve().body(Map.class);
            assertThat(deg2.get("correct")).isEqualTo(true);
            assertThat((java.util.List<String>) deg2.get("excludedWorkers")).anyMatch(w -> w.endsWith(String.valueOf(c.base + 2)));
            assertThat(((Number) deg2.get("speculativeLaunches")).intValue()).isPositive();

            Map<String, Object> reach2 = c.http.post().uri(master + "/master/reach?nodes=20000&edges=60000&source=0&target=19999")
                    .retrieve().body(Map.class);
            assertThat(reach2.get("correct")).isEqualTo(true);
            assertThat(((Number) reach2.get("reassignments")).intValue()).isPositive();
        }
    }
}
