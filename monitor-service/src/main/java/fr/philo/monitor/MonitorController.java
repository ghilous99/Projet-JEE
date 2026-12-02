package fr.philo.monitor;

import fr.philo.common.PhilosopherEvent;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class MonitorController {
    private final EventStore store;

    public MonitorController(EventStore store) {
        this.store = store;
    }

    @PostMapping("/events")
    public void receive(@RequestBody PhilosopherEvent event) {
        store.add(event);
    }

    @PostMapping("/events/batch")
    public void receiveBatch(@RequestBody List<PhilosopherEvent> events) {
        events.forEach(store::add);
    }

    @GetMapping("/state")
    public Map<String, Object> state() {
        return store.state();
    }

    @GetMapping("/events")
    public List<PhilosopherEvent> arrivals(@RequestParam(defaultValue = "100") int limit) {
        return store.lastArrivals(limit);
    }

    @GetMapping("/history")
    public List<PhilosopherEvent> history(@RequestParam(required = false) Integer philosopher,
                                          @RequestParam(defaultValue = "200") int limit) {
        return philosopher == null ? store.globalHistory(limit) : store.history(philosopher);
    }

    @GetMapping("/meals")
    public List<EventStore.Meal> meals(@RequestParam(defaultValue = "0") long since) {
        return store.meals(since);
    }

    @GetMapping("/violations")
    public List<EventStore.Violation> violations() {
        return store.violations();
    }

    @PostMapping("/reset")
    public void reset() {
        store.reset();
    }
}
