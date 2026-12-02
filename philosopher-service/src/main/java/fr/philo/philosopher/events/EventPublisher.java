package fr.philo.philosopher.events;

import com.fasterxml.jackson.databind.ObjectMapper;
import fr.philo.common.EventType;
import fr.philo.common.LamportClock;
import fr.philo.common.Mode;
import fr.philo.common.PhilosopherEvent;
import fr.philo.philosopher.PhilosopherProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Component
public class EventPublisher {
    private static final Logger log = LoggerFactory.getLogger(EventPublisher.class);

    private final int id;
    private volatile Mode mode;
    private final String transport;
    private final LamportClock clock;
    private final RestClient http;
    private final ObjectProvider<KafkaTemplate<String, String>> kafka;
    private final ObjectMapper json;
    private final ExecutorService sender = Executors.newSingleThreadExecutor(r -> new Thread(r, "events"));

    public EventPublisher(PhilosopherProperties props, LamportClock clock, RestClient.Builder builder,
                          ObjectProvider<KafkaTemplate<String, String>> kafka, ObjectMapper json) {
        this.id = props.resolvedId();
        this.mode = props.mode();
        this.transport = props.events();
        this.clock = clock;
        this.http = builder.baseUrl(props.monitorUrl()).build();
        this.kafka = kafka;
        this.json = json;
    }

    public void setMode(Mode mode) {
        this.mode = mode;
    }

    public PhilosopherEvent publish(EventType type, int meal, List<Integer> forks, String detail) {
        return publish(type, meal, forks, List.of(), detail);
    }

    public PhilosopherEvent publish(EventType type, int meal, List<Integer> forks, List<Long> forkUses, String detail) {
        PhilosopherEvent e = new PhilosopherEvent(id, type, clock.tick(), System.currentTimeMillis(), meal, forks, mode,
                detail, forkUses);
        log.info("P{} {} repas={} fourchettes={} H={} {}", id, type, meal, forks, e.lamport(), detail == null ? "" : detail);
        if (!"none".equals(transport)) sender.submit(() -> send(e));
        return e;
    }

    private void send(PhilosopherEvent e) {
        try {
            if ("kafka".equals(transport)) {
                kafka.getObject().send("philo-events", String.valueOf(id), json.writeValueAsString(e));
            } else {
                http.post().uri("/api/events").body(e).retrieve().toBodilessEntity();
            }
        } catch (Exception ex) {
            log.debug("événement non transmis au moniteur : {}", ex.getMessage());
        }
    }
}
