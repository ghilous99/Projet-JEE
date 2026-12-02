package fr.philo.monitor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

@RestController
@RequestMapping("/api/mode")
public class ModeController {
    private static final Logger log = LoggerFactory.getLogger(ModeController.class);
    private static final List<String> MODES = List.of("GATE", "NAIVE", "PAIR_NOLOCK", "PAIR_LOCK", "TOKEN", "ZOOKEEPER");

    private final int count;
    private final String urlTemplate;
    private final int basePort;
    private final RestClient rest;
    private final RestClient supervisor;
    private final EventStore store;
    private final ExecutorService pool = Executors.newCachedThreadPool();

    public ModeController(@Value("${monitor.philosophers:5}") int count,
                          @Value("${monitor.philosopher-url:http://localhost:{port}}") String urlTemplate,
                          @Value("${monitor.philosopher-base-port:8100}") int basePort,
                          @Value("${monitor.supervisor-url:http://localhost:8090}") String supervisorUrl,
                          RestClient.Builder builder, EventStore store) {
        this.count = count;
        this.urlTemplate = urlTemplate;
        this.basePort = basePort;
        SimpleClientHttpRequestFactory f = new SimpleClientHttpRequestFactory();
        f.setConnectTimeout(Duration.ofSeconds(2));
        f.setReadTimeout(Duration.ofSeconds(30));
        this.rest = builder.clone().requestFactory(f).build();
        this.supervisor = builder.clone().baseUrl(supervisorUrl).requestFactory(f).build();
        this.store = store;
    }

    private String url(int id) {
        return urlTemplate.replace("{id}", String.valueOf(id)).replace("{port}", String.valueOf(basePort + id));
    }

    @GetMapping
    public Map<String, Object> current() {
        List<Map<String, Object>> statuses = forAll(id -> rest.get().uri(url(id) + "/philosopher").retrieve().body(Map.class));
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("modes", MODES);
        m.put("philosophers", statuses);
        statuses.stream().filter(s -> s.get("mode") != null).findFirst().ifPresent(s -> {
            m.put("mode", s.get("mode"));
            m.put("scenario", s.get("scenario"));
        });
        return m;
    }

    @PostMapping
    public synchronized ResponseEntity<Map<String, Object>> change(@RequestParam String mode,
                                                                   @RequestParam(defaultValue = "normal") String scenario) {
        if (!MODES.contains(mode)) return ResponseEntity.badRequest().body(Map.of("error", "mode inconnu : " + mode));
        if (!scenario.equals("normal") && !scenario.equals("defavorable")) scenario = "normal";
        Object previous = current().getOrDefault("mode", "GATE");
        Object previousScenario = current().getOrDefault("scenario", "normal");
        long t0 = System.currentTimeMillis();

        List<Map<String, Object>> switched = switchAll(mode, scenario, System.currentTimeMillis());
        List<Object> errors = switched.stream().filter(s -> s.containsKey("error")).map(s -> s.get("error")).toList();
        if (!errors.isEmpty()) {
            log.warn("bascule vers {} refusée : {} ; retour à {}", mode, errors, previous);
            switchAll(String.valueOf(previous), String.valueOf(previousScenario), System.currentTimeMillis());
            startAll();
            return ResponseEntity.status(503).body(Map.of("error", "bascule vers " + mode + " impossible : " + errors.get(0),
                    "mode", previous));
        }
        try {
            supervisor.post().uri("/forks/reset").retrieve().toBodilessEntity();
            supervisor.post().uri("/forks/config?latencyMs={ms}", criticalLatency(mode, scenario))
                    .retrieve().toBodilessEntity();
        } catch (Exception e) {
            log.info("superviseur injoignable ({}) : ignoré hors modes supervisés", e.getMessage());
        }
        store.reset(fr.philo.common.Mode.valueOf(mode));
        startAll();
        log.info("mode {} (scénario {}) appliqué en {} ms", mode, scenario, System.currentTimeMillis() - t0);
        return ResponseEntity.ok(Map.of("mode", mode, "scenario", scenario, "philosophers", switched.size(),
                "millis", System.currentTimeMillis() - t0));
    }

    static long criticalLatency(String mode, String scenario) {
        if (!scenario.equals("defavorable")) return 2;
        return mode.equals("NAIVE") ? 0 : 20;
    }

    private List<Map<String, Object>> switchAll(String mode, String scenario, long epoch) {
        return forAll(id -> rest.post()
                .uri(url(id) + "/philosopher/mode?mode={m}&epoch={e}&scenario={s}&restart=false", mode, epoch, scenario)
                .retrieve().onStatus(s -> s.value() == 503, (req, res) -> { })
                .body(Map.class));
    }

    private void startAll() {
        forAll(id -> rest.post().uri(url(id) + "/philosopher/start").retrieve().body(Map.class));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private List<Map<String, Object>> forAll(java.util.function.IntFunction<Map> call) {
        List<Future<Map>> fs = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            int id = i;
            fs.add(pool.submit(() -> call.apply(id)));
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            try {
                Map m = fs.get(i).get(40, TimeUnit.SECONDS);
                out.add(m == null ? Map.of("id", i, "error", "réponse vide") : m);
            } catch (Exception e) {
                out.add(Map.of("id", i, "error", "P" + i + " injoignable"));
            }
        }
        return out;
    }
}
