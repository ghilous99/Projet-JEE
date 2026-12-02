package fr.philo.philosopher;

import fr.philo.common.Mode;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties(prefix = "philo")
public record PhilosopherProperties(
        @DefaultValue("-1") int id,
        @DefaultValue("5") int count,
        @DefaultValue("GATE") Mode mode,
        @DefaultValue("0") int meals,
        @DefaultValue("true") boolean autostart,
        @DefaultValue("300") int thinkMinMs,
        @DefaultValue("1200") int thinkMaxMs,
        @DefaultValue("300") int eatMinMs,
        @DefaultValue("1000") int eatMaxMs,
        @DefaultValue("http://localhost:8080") String monitorUrl,
        @DefaultValue("http") String events,
        @DefaultValue("http://localhost:8090") String supervisorUrl,
        @DefaultValue("http://localhost:{port}") String peerUrl,
        @DefaultValue("8100") int peerBasePort,
        @DefaultValue("1000") long retransmitMs,
        @DefaultValue("localhost:2181") String zookeeper,
        @DefaultValue("100") int pollMs,
        @DefaultValue("") String workers,
        @DefaultValue("3000") long taskTimeoutMs,
        @DefaultValue("") String stateDir) {
    public java.util.List<String> workerUrls() {
        if (workers != null && !workers.isBlank()) {
            return java.util.Arrays.stream(workers.split(",")).map(String::trim).filter(s -> !s.isEmpty()).toList();
        }
        int self = resolvedId();
        return java.util.stream.IntStream.range(0, count).filter(i -> i != self).mapToObj(this::peer).toList();
    }

    public String peer(int other) {
        return peerUrl.replace("{id}", String.valueOf(other))
                      .replace("{port}", String.valueOf(peerBasePort + other));
    }

    public int resolvedId() {
        if (id >= 0) return id;
        String host = System.getenv().getOrDefault("HOSTNAME", "");
        int dash = host.lastIndexOf('-');
        if (dash >= 0) {
            try {
                return Integer.parseInt(host.substring(dash + 1));
            } catch (NumberFormatException ignored) {
            }
        }
        return 0;
    }
}
