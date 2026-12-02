package fr.philo.monitor;

import com.fasterxml.jackson.databind.ObjectMapper;
import fr.philo.common.PhilosopherEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

@Component
@ConditionalOnProperty(name = "monitor.kafka.enabled", havingValue = "true")
public class KafkaEventListener implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(KafkaEventListener.class);
    private static final long REFRESH_MS = 10_000;

    private final EventStore store;
    private final ObjectMapper json;
    private final String bootstrap;
    private final String topic;
    private volatile boolean running;
    private volatile long startedAt;
    private volatile KafkaConsumer<String, String> consumer;
    private Thread thread;

    public KafkaEventListener(EventStore store, ObjectMapper json,
                              @Value("${spring.kafka.bootstrap-servers:localhost:9092}") String bootstrap,
                              @Value("${monitor.kafka.topic:philo-events}") String topic) {
        this.store = store;
        this.json = json;
        this.bootstrap = bootstrap;
        this.topic = topic;
    }

    @Override
    public void start() {
        running = true;
        startedAt = System.currentTimeMillis() - 2000;
        thread = new Thread(this::loop, "kafka-events");
        thread.setDaemon(true);
        thread.start();
    }

    @Override
    public void stop() {
        running = false;
        KafkaConsumer<String, String> c = consumer;
        if (c != null) c.wakeup();
        if (thread != null) {
            try { thread.join(5000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private void loop() {
        while (running) {
            try (KafkaConsumer<String, String> c = new KafkaConsumer<>(Map.of(
                    ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
                    ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                    ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                    ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                    ConsumerConfig.CLIENT_ID_CONFIG, "monitor"))) {
                consumer = c;
                consume(c);
            } catch (WakeupException e) {
            } catch (Exception e) {
                log.warn("lecture Kafka interrompue, nouvelle tentative dans 1 s : {}", e.toString());
                pause(1000);
            } finally {
                consumer = null;
            }
        }
    }

    private void consume(KafkaConsumer<String, String> c) {
        Set<TopicPartition> assigned = new HashSet<>();
        boolean first = true;
        long nextRefresh = 0;
        while (running) {
            long now = System.nanoTime() / 1_000_000;
            if (now >= nextRefresh || assigned.isEmpty()) {
                List<TopicPartition> found = partitions(c);
                if (!found.isEmpty() && !assigned.containsAll(found)) {
                    List<TopicPartition> added = new ArrayList<>(found);
                    added.removeAll(assigned);
                    assigned.addAll(found);
                    c.assign(assigned);
                    if (first) seekToStart(c, added); else c.seekToBeginning(added);
                    log.info("partitions lues : {}", assigned);
                    first = false;
                }
                nextRefresh = now + REFRESH_MS;
            }
            if (assigned.isEmpty()) {
                pause(1000);
                continue;
            }
            for (ConsumerRecord<String, String> r : c.poll(Duration.ofMillis(500))) {
                try {
                    store.add(json.readValue(r.value(), PhilosopherEvent.class));
                } catch (Exception e) {
                    log.warn("événement illisible ignoré ({}-{}@{}) : {}", r.topic(), r.partition(), r.offset(), e.toString());
                }
            }
        }
    }

    private void seekToStart(KafkaConsumer<String, String> c, List<TopicPartition> parts) {
        Map<TopicPartition, Long> times = new java.util.HashMap<>();
        parts.forEach(tp -> times.put(tp, startedAt));
        var offsets = c.offsetsForTimes(times, Duration.ofSeconds(5));
        List<TopicPartition> toEnd = new ArrayList<>();
        for (TopicPartition tp : parts) {
            var o = offsets.get(tp);
            if (o == null) toEnd.add(tp); else c.seek(tp, o.offset());
        }
        if (!toEnd.isEmpty()) c.seekToEnd(toEnd);
    }

    private List<TopicPartition> partitions(KafkaConsumer<String, String> c) {
        List<PartitionInfo> infos = c.partitionsFor(topic, Duration.ofSeconds(5));
        List<TopicPartition> out = new ArrayList<>();
        if (infos != null) for (PartitionInfo p : infos) out.add(new TopicPartition(p.topic(), p.partition()));
        return out;
    }

    private static void pause(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
