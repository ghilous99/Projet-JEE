package fr.philo.philosopher.strategy;

import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.List;
import java.util.function.Supplier;

public class SupervisorClient {
    private final RestClient rest;
    private final Retry retry = Retry.of("supervisor", RetryConfig.custom()
            .maxAttempts(Integer.MAX_VALUE)
            .intervalFunction(io.github.resilience4j.core.IntervalFunction.ofExponentialBackoff(200, 2.0, 3000))
            .build());

    public SupervisorClient(RestClient.Builder builder, String baseUrl) {
        SimpleClientHttpRequestFactory f = new SimpleClientHttpRequestFactory();
        f.setConnectTimeout(Duration.ofSeconds(1));
        f.setReadTimeout(Duration.ofSeconds(2));
        this.rest = builder.baseUrl(baseUrl).requestFactory(f).build();
    }

    private <T> T call(Supplier<T> s) {
        return Retry.decorateSupplier(retry, s).get();
    }

    public boolean available(int fork) {
        return Boolean.TRUE.equals(call(() -> rest.get().uri("/forks/{f}/available", fork).retrieve().body(Boolean.class)));
    }

    public boolean take(int fork, int philosopher) {
        return Boolean.TRUE.equals(call(() -> rest.post().uri("/forks/{f}/take?philosopher={p}", fork, philosopher)
                .retrieve().body(Boolean.class)));
    }

    public void release(int fork, int philosopher) {
        call(() -> rest.post().uri("/forks/{f}/release?philosopher={p}", fork, philosopher).retrieve().toBodilessEntity());
    }

    public boolean acquirePair(String path, int philosopher, List<Integer> forks) {
        return Boolean.TRUE.equals(call(() -> rest.post()
                .uri("/forks/{path}/acquire?philosopher={p}&forks={a}&forks={b}", path, philosopher, forks.get(0), forks.get(1))
                .retrieve().body(Boolean.class)));
    }

    public void releasePair(String path, int philosopher, List<Integer> forks) {
        call(() -> rest.post()
                .uri("/forks/{path}/release?philosopher={p}&forks={a}&forks={b}", path, philosopher, forks.get(0), forks.get(1))
                .retrieve().toBodilessEntity());
    }
}
