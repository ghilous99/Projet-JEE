package fr.philo.philosopher;

import com.fasterxml.jackson.databind.ObjectMapper;
import fr.philo.common.LamportClock;
import fr.philo.common.Mode;
import fr.philo.philosopher.events.EventPublisher;
import fr.philo.philosopher.strategy.*;
import fr.philo.philosopher.token.TokenProtocol;
import fr.philo.philosopher.token.TokenStateStore;
import fr.philo.philosopher.token.TokenStrategy;
import fr.philo.philosopher.token.TokenTransport;
import jakarta.annotation.PreDestroy;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

@Component
public class ModeManager {
    private static final Logger log = LoggerFactory.getLogger(ModeManager.class);

    record Saved(Mode mode, long epoch, String scenario, Mode configMode) { }

    private final PhilosopherProperties props;
    private final RestClient.Builder builder;
    private final EventPublisher events;
    private final LamportClock clock;
    private final ObjectMapper json;
    private final int id;

    private volatile Mode mode;
    private volatile long epoch;
    private volatile String scenario = "normal";
    private volatile ForkStrategy strategy;
    private volatile TokenProtocol token;
    private volatile TokenTransport transport;
    private CuratorFramework curator;

    public ModeManager(PhilosopherProperties props, RestClient.Builder builder, EventPublisher events,
                       LamportClock clock, ObjectMapper json) {
        this.props = props;
        this.builder = builder;
        this.events = events;
        this.clock = clock;
        this.json = json;
        this.id = props.resolvedId();
        Saved saved = loadSaved();
        if (saved != null && saved.configMode() == props.mode()) {
            log.info("P{} reprend le mode {} (époque {}) choisi depuis le tableau de bord", id, saved.mode(), saved.epoch());
            this.scenario = saved.scenario();
            install(saved.mode(), saved.epoch(), false);
        } else {
            install(props.mode(), 0, false);
        }
    }

    public synchronized void switchTo(Mode newMode, long newEpoch, String newScenario) {
        if (newMode == Mode.ZOOKEEPER) requireZooKeeper();
        closeCurrent();
        this.scenario = newScenario;
        deleteTokenState();
        install(newMode, newEpoch, true);
        save(new Saved(newMode, newEpoch, newScenario, props.mode()));
        log.info("P{} passe en mode {} (époque {}, scénario {})", id, newMode, newEpoch, newScenario);
    }

    private void install(Mode m, long ep, boolean fresh) {
        int pollMs = "defavorable".equals(scenario) ? 10 : props.pollMs();
        this.epoch = ep;
        this.token = null;
        this.transport = null;
        this.strategy = switch (m) {
            case GATE -> new GateStrategy();
            case NAIVE -> new NaiveStrategy(new SupervisorClient(builder.clone(), props.supervisorUrl()), events, id, props.count(), pollMs);
            case PAIR_NOLOCK -> new PairStrategy(new SupervisorClient(builder.clone(), props.supervisorUrl()), false, id, props.count(), pollMs);
            case PAIR_LOCK -> new PairStrategy(new SupervisorClient(builder.clone(), props.supervisorUrl()), true, id, props.count(), pollMs);
            case ZOOKEEPER -> new ZooKeeperStrategy(zookeeper(), id, props.count());
            case TOKEN -> {
                TokenProtocol p = new TokenProtocol(id, props.count(), clock, tokenStore());
                TokenTransport t = new TokenTransport(id, props.count(), props::peer, builder.clone(), ep);
                t.onAck(p::acked);
                if (!fresh) t.send(p.recoveryMessages());
                this.token = p;
                this.transport = t;
                yield new TokenStrategy(p, t, props.retransmitMs());
            }
        };
        this.mode = m;
        events.setMode(m);
    }

    private synchronized CuratorFramework zookeeper() {
        if (curator == null) {
            CuratorFramework c = CuratorFrameworkFactory.builder()
                    .connectString(props.zookeeper())
                    .sessionTimeoutMs(10_000)
                    .connectionTimeoutMs(5_000)
                    .retryPolicy(new ExponentialBackoffRetry(200, 10))
                    .build();
            c.start();
            curator = c;
        }
        return curator;
    }

    private void requireZooKeeper() {
        try {
            if (!zookeeper().blockUntilConnected(8, TimeUnit.SECONDS)) {
                throw new IllegalStateException("ZooKeeper injoignable (" + props.zookeeper() + ")");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrompu en attendant ZooKeeper", e);
        }
    }

    private void closeCurrent() {
        if (token != null) token.retire();
        if (strategy != null) {
            try {
                strategy.close();
            } catch (Exception e) {
                log.debug("fermeture de la stratégie : {}", e.getMessage());
            }
        }
    }

    private TokenStateStore tokenStore() {
        return props.stateDir().isBlank() ? TokenStateStore.NONE
                : new TokenStateStore.FileStore(Path.of(props.stateDir(), "token-state-P" + id + ".json"), json);
    }

    private void deleteTokenState() {
        if (props.stateDir().isBlank()) return;
        try {
            Files.deleteIfExists(Path.of(props.stateDir(), "token-state-P" + id + ".json"));
        } catch (IOException e) {
            log.warn("état du protocole non supprimé : {}", e.getMessage());
        }
    }

    private Path savedFile() {
        return Path.of(props.stateDir(), "mode-P" + id + ".json");
    }

    private Saved loadSaved() {
        if (props.stateDir().isBlank() || !Files.exists(savedFile())) return null;
        try {
            return json.readValue(savedFile().toFile(), Saved.class);
        } catch (IOException e) {
            log.warn("mode mémorisé illisible : {}", e.getMessage());
            return null;
        }
    }

    private void save(Saved s) {
        if (props.stateDir().isBlank()) return;
        try {
            Files.createDirectories(savedFile().getParent());
            json.writeValue(savedFile().toFile(), s);
        } catch (IOException e) {
            log.warn("mode non mémorisé : {}", e.getMessage());
        }
    }

    @PreDestroy
    void shutdown() {
        closeCurrent();
        if (curator != null) curator.close();
    }

    public Mode mode() {
        return mode;
    }

    public long epoch() {
        return epoch;
    }

    public String scenario() {
        return scenario;
    }

    public ForkStrategy strategy() {
        return strategy;
    }

    public TokenProtocol token() {
        return token;
    }

    public TokenTransport transport() {
        return transport;
    }
}
