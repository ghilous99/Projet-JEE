package fr.philo.philosopher;

import fr.philo.common.EventType;
import fr.philo.common.Mode;
import fr.philo.philosopher.events.EventPublisher;
import fr.philo.philosopher.strategy.ForkStrategy;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.bind.annotation.*;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

@Component
@RestController
@RequestMapping("/philosopher")
public class PhilosopherLoop {
    private static final Logger log = LoggerFactory.getLogger(PhilosopherLoop.class);

    private final PhilosopherProperties props;
    private final ModeManager modes;
    private final EventPublisher events;
    private final Counter mealsCounter;
    private final Timer waitTimer;
    private volatile Thread thread;
    private volatile String state = "IDLE";
    private volatile int meals;

    public PhilosopherLoop(PhilosopherProperties props, ModeManager modes, EventPublisher events, MeterRegistry metrics) {
        this.props = props;
        this.modes = modes;
        this.events = events;
        this.mealsCounter = metrics.counter("philo.meals");
        this.waitTimer = metrics.timer("philo.wait");
    }

    @EventListener(ApplicationReadyEvent.class)
    public void autostart() {
        if (props.autostart()) start();
    }

    @PostMapping("/start")
    public synchronized Map<String, Object> start() {
        if (thread == null || !thread.isAlive()) {
            thread = new Thread(this::live, "philosopher-" + props.resolvedId());
            thread.start();
        }
        return status();
    }

    @PostMapping("/stop")
    public synchronized Map<String, Object> stop() throws InterruptedException {
        Thread t = thread;
        if (t != null) {
            t.interrupt();
            t.join(10_000);
        }
        return status();
    }

    @PostMapping("/mode")
    public synchronized ResponseEntity<Map<String, Object>> changeMode(@RequestParam Mode mode,
                                                                        @RequestParam long epoch,
                                                                        @RequestParam(defaultValue = "normal") String scenario,
                                                                        @RequestParam(defaultValue = "false") boolean restart)
            throws InterruptedException {
        boolean wasRunning = thread != null && thread.isAlive();
        stop();
        try {
            modes.switchTo(mode, epoch, scenario);
        } catch (RuntimeException e) {
            log.warn("bascule vers {} impossible : {}", mode, e.getMessage());
            if (wasRunning) start();
            return ResponseEntity.status(503).body(Map.of("error", e.getMessage(), "mode", modes.mode()));
        }
        meals = 0;
        if (restart) start();
        return ResponseEntity.ok(status());
    }

    @GetMapping
    public Map<String, Object> status() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", props.resolvedId());
        m.put("mode", modes.mode());
        m.put("scenario", modes.scenario());
        m.put("epoch", modes.epoch());
        m.put("state", state);
        m.put("meals", meals);
        m.put("running", thread != null && thread.isAlive());
        return m;
    }

    private void live() {
        int id = props.resolvedId();
        ForkStrategy strategy = modes.strategy();
        boolean hard = "defavorable".equals(modes.scenario());
        int thinkMin = hard ? 0 : props.thinkMinMs(), thinkMax = hard ? 20 : props.thinkMaxMs();
        int eatMin = hard ? 50 : props.eatMinMs(), eatMax = hard ? 100 : props.eatMaxMs();
        log.info("Philosophe P{} démarre en mode {} ({} philosophes, scénario {})", id, modes.mode(), props.count(), modes.scenario());
        List<Integer> held = null;
        int meal = meals + 1;
        try {
            for (; props.meals() == 0 || meal <= props.meals(); meal++) {
                state = "THINKING";
                events.publish(EventType.THINKING, meal, List.of(), null);
                pause(thinkMin, thinkMax);

                state = "HUNGRY";
                events.publish(EventType.HUNGRY, meal, List.of(), null);
                long t0 = System.nanoTime();
                held = strategy.acquire(meal);
                waitTimer.record(System.nanoTime() - t0, TimeUnit.NANOSECONDS);

                state = "EATING";
                events.publish(EventType.EATING, meal, held, strategy.useNumbers(held), null);
                pause(eatMin, eatMax);
                events.publish(EventType.DONE, meal, held, null);
                List<Integer> toRelease = held;
                held = null;
                strategy.release(toRelease);
                meals = meal;
                mealsCounter.increment();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            log.error("Philosophe P{} arrêté sur erreur", id, e);
        } finally {
            if (held != null) {
                try {
                    events.publish(EventType.DONE, meal, held, "repas interrompu");
                    strategy.release(held);
                } catch (RuntimeException e) {
                    log.debug("fourchettes non rendues : {}", e.getMessage());
                }
            }
        }
        state = "STOPPED";
        events.publish(EventType.STOPPED, meals, List.of(), "fin du cycle");
    }

    private static void pause(int min, int max) throws InterruptedException {
        Thread.sleep(min >= max ? min : ThreadLocalRandom.current().nextInt(min, max + 1));
    }
}
