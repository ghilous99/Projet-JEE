package fr.philo.monitor;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class SupervisorProbe {
    private final RestClient rest;
    private final AtomicLong violations = new AtomicLong(-1);

    public SupervisorProbe(RestClient.Builder builder, @Value("${monitor.supervisor-url:http://localhost:8090}") String url) {
        SimpleClientHttpRequestFactory f = new SimpleClientHttpRequestFactory();
        f.setConnectTimeout(Duration.ofMillis(500));
        f.setReadTimeout(Duration.ofMillis(800));
        this.rest = builder.baseUrl(url).requestFactory(f).build();
    }

    @Scheduled(fixedDelay = 1000)
    void poll() {
        try {
            Map<?, ?> state = rest.get().uri("/forks").retrieve().body(Map.class);
            violations.set(state == null ? -1 : ((Number) state.get("violations")).longValue());
        } catch (Exception e) {
            violations.set(-1);
        }
    }

    public long violations() {
        return violations.get();
    }
}
