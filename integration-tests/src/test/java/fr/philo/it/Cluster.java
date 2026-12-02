package fr.philo.it;

import fr.philo.monitor.MonitorApplication;
import fr.philo.philosopher.PhilosopherApplication;
import fr.philo.supervisor.SupervisorApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.web.client.RestClient;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.*;
import java.util.concurrent.*;

public final class Cluster implements AutoCloseable {
    private final List<ConfigurableApplicationContext> contexts = new CopyOnWriteArrayList<>();
    public final int monitorPort;
    public final int supervisorPort;
    public final int base;
    public final RestClient http = RestClient.create();

    public Cluster(int philosophers) {
        this.monitorPort = freePort();
        this.supervisorPort = freePort();
        this.base = freeRange(philosophers);
    }

    public String monitorUrl() {
        return "http://localhost:" + monitorPort;
    }

    public String supervisorUrl() {
        return "http://localhost:" + supervisorPort;
    }

    public String philosopherUrl(int id) {
        return "http://localhost:" + (base + id);
    }

    private static Map<String, Object> common() {
        Map<String, Object> p = new HashMap<>();
        p.put("spring.config.name", "it");
        p.put("spring.jmx.enabled", "false");
        return p;
    }

    public ConfigurableApplicationContext monitor(Map<String, Object> extra) {
        Map<String, Object> p = common();
        p.put("server.port", monitorPort);
        p.put("monitor.deadlock-ms", 2000);
        p.put("monitor.supervisor-url", supervisorUrl());
        p.put("monitor.philosopher-url", "http://localhost:{port}");
        p.put("monitor.philosopher-base-port", base);
        p.putAll(extra);
        return start(MonitorApplication.class, p);
    }

    public ConfigurableApplicationContext supervisor(Map<String, Object> extra) {
        Map<String, Object> p = common();
        p.put("server.port", supervisorPort);
        p.putAll(extra);
        return start(SupervisorApplication.class, p);
    }

    private final Map<Integer, ConfigurableApplicationContext> philos = new ConcurrentHashMap<>();

    public ConfigurableApplicationContext startPhilosopher(int id, int n, String mode, Map<String, Object> extra) {
        Map<String, Object> p = common();
        p.put("server.port", base + id);
        p.put("philo.id", id);
        p.put("philo.count", n);
        p.put("philo.mode", mode);
        p.put("philo.autostart", false);
        p.put("philo.monitor-url", monitorUrl());
        p.put("philo.supervisor-url", supervisorUrl());
        p.put("philo.peer-url", "http://localhost:{port}");
        p.put("philo.peer-base-port", base);
        p.put("philo.think-min-ms", 10);
        p.put("philo.think-max-ms", 60);
        p.put("philo.eat-min-ms", 10);
        p.put("philo.eat-max-ms", 40);
        p.put("philo.retransmit-ms", 300);
        p.putAll(extra);
        ConfigurableApplicationContext ctx = start(PhilosopherApplication.class, p);
        philos.put(id, ctx);
        return ctx;
    }

    public void crash(int id) {
        ConfigurableApplicationContext ctx = philos.remove(id);
        contexts.remove(ctx);
        ctx.close();
    }

    public List<ConfigurableApplicationContext> philosophers(int n, String mode, Map<String, Object> extra) throws Exception {
        List<ConfigurableApplicationContext> out = new ArrayList<>();
        out.add(startPhilosopher(0, n, mode, extra));
        ExecutorService ex = Executors.newFixedThreadPool(Math.max(1, n - 1));
        List<Future<ConfigurableApplicationContext>> fs = new ArrayList<>();
        for (int i = 1; i < n; i++) {
            int id = i;
            fs.add(ex.submit(() -> startPhilosopher(id, n, mode, extra)));
        }
        for (Future<ConfigurableApplicationContext> f : fs) out.add(f.get(120, TimeUnit.SECONDS));
        ex.shutdown();
        return out;
    }

    public void startAll(int n) {
        for (int i = 0; i < n; i++) http.post().uri(philosopherUrl(i) + "/philosopher/start").retrieve().toBodilessEntity();
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> philosopher(int id) {
        return http.get().uri(philosopherUrl(id) + "/philosopher").retrieve().body(Map.class);
    }

    public boolean allStopped(int n) {
        for (int i = 0; i < n; i++) if (Boolean.TRUE.equals(philosopher(i).get("running"))) return false;
        return true;
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> monitorStats() {
        Map<String, Object> s = http.get().uri(monitorUrl() + "/api/state").retrieve().body(Map.class);
        return (Map<String, Object>) s.get("stats");
    }

    @SuppressWarnings("unchecked")
    public Map<String, Object> supervisorState() {
        return http.get().uri(supervisorUrl() + "/forks").retrieve().body(Map.class);
    }

    public void chaos(int id, String query) {
        http.post().uri(philosopherUrl(id) + "/chaos?" + query).retrieve().toBodilessEntity();
    }

    private ConfigurableApplicationContext start(Class<?> app, Map<String, Object> props) {
        ConfigurableApplicationContext ctx = new SpringApplicationBuilder(app).properties(props).run();
        contexts.add(ctx);
        return ctx;
    }

    @Override
    public void close() {
        List<ConfigurableApplicationContext> rev = new ArrayList<>(contexts);
        Collections.reverse(rev);
        rev.forEach(c -> {
            try {
                c.close();
            } catch (Exception ignored) {
            }
        });
    }

    static int freePort() {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    static int freeRange(int count) {
        Random r = new Random();
        for (int attempt = 0; attempt < 200; attempt++) {
            int b = 20000 + r.nextInt(30000);
            boolean ok = true;
            for (int i = 0; i < count && ok; i++) {
                try (ServerSocket s = new ServerSocket(b + i)) {
                    s.setReuseAddress(true);
                } catch (IOException e) {
                    ok = false;
                }
            }
            if (ok) return b;
        }
        throw new IllegalStateException("aucune plage de ports libre");
    }
}
