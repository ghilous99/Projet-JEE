package fr.philo.philosopher.token;

import fr.philo.philosopher.token.TokenMessages.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.function.BiConsumer;
import java.util.function.IntFunction;

public class TokenTransport {
    private static final Logger log = LoggerFactory.getLogger(TokenTransport.class);

    private final int self;
    private final int n;
    private final IntFunction<String> peerUrl;
    private final RestClient rest;
    private final Map<Integer, ExecutorService> channels = new ConcurrentHashMap<>();
    private volatile boolean running = true;
    private volatile BiConsumer<Integer, Long> onAck = (fork, seq) -> { };

    public void onAck(BiConsumer<Integer, Long> callback) {
        this.onAck = callback;
    }

    private final long epoch;

    public TokenTransport(int self, int n, IntFunction<String> peerUrl, RestClient.Builder builder) {
        this(self, n, peerUrl, builder, 0);
    }

    public TokenTransport(int self, int n, IntFunction<String> peerUrl, RestClient.Builder builder, long epoch) {
        this.epoch = epoch;
        this.self = self;
        this.n = n;
        this.peerUrl = peerUrl;
        SimpleClientHttpRequestFactory f = new SimpleClientHttpRequestFactory();
        f.setConnectTimeout(Duration.ofMillis(800));
        f.setReadTimeout(Duration.ofSeconds(3));
        this.rest = builder.requestFactory(f).build();
    }

    public void send(List<Outgoing> out) {
        for (Outgoing o : out) {
            if (o instanceof Broadcast b) {
                for (int p = 0; p < n; p++) if (p != self) enqueue(p, b.message());
            } else if (o instanceof Send s) {
                enqueue(s.to(), s.message());
            }
        }
    }

    private void enqueue(int to, Object msg) {
        channels.computeIfAbsent(to, k -> Executors.newSingleThreadExecutor(r -> new Thread(r, "token->P" + k)))
                .submit(() -> deliver(to, msg));
    }

    private void deliver(int to, Object msg) {
        String path = switch (msg) {
            case Request r -> "/token/request";
            case Release r -> "/token/release";
            case Transfer t -> "/token/transfer";
            default -> throw new IllegalArgumentException(String.valueOf(msg));
        };
        boolean reliable = msg instanceof Transfer;
        long backoff = 100;
        for (int attempt = 1; running; attempt++) {
            try {
                rest.post().uri(peerUrl.apply(to) + path + "?epoch=" + epoch).body(msg).retrieve().toBodilessEntity();
                if (msg instanceof Transfer t) onAck.accept(t.fork(), t.seq());
                return;
            } catch (Exception e) {
                if (!reliable && attempt >= 3) {
                    log.debug("{} vers P{} abandonné après {} essais", msg.getClass().getSimpleName(), to, attempt);
                    return;
                }
                if (reliable && attempt % 5 == 0) {
                    log.warn("jeton {} toujours pas remis à P{} ({} essais) : {}", msg, to, attempt, e.getMessage());
                }
                try {
                    Thread.sleep(backoff);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
                backoff = Math.min(2000, backoff * 2);
            }
        }
    }

    public void close() {
        running = false;
        channels.values().forEach(ExecutorService::shutdown);
        channels.values().forEach(ex -> {
            try {
                ex.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }
}
