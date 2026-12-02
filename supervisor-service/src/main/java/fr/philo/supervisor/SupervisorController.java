package fr.philo.supervisor;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/forks")
public class SupervisorController {
    private final ForkTable table;

    public SupervisorController(ForkTable table, MeterRegistry metrics) {
        this.table = table;
        metrics.gauge("philo.supervisor.violations", table, t -> t.violations().size());
    }

    @GetMapping("/{fork}/available")
    public boolean available(@PathVariable int fork) {
        return table.isAvailable(fork);
    }

    @PostMapping("/{fork}/take")
    public boolean take(@PathVariable int fork, @RequestParam int philosopher) {
        return table.take(fork, philosopher);
    }

    @PostMapping("/{fork}/release")
    public void release(@PathVariable int fork, @RequestParam int philosopher) {
        table.release(fork, philosopher);
    }

    @PostMapping("/pair-nolock/acquire")
    public boolean acquireNoLock(@RequestParam int philosopher, @RequestParam List<Integer> forks) {
        return table.acquirePairNoLock(philosopher, forks.get(0), forks.get(1));
    }

    @PostMapping("/pair-nolock/release")
    public void releaseNoLock(@RequestParam int philosopher, @RequestParam List<Integer> forks) {
        table.releasePairNoLock(philosopher, forks.get(0), forks.get(1));
    }

    @PostMapping("/pair/acquire")
    public boolean acquire(@RequestParam int philosopher, @RequestParam List<Integer> forks) {
        return table.acquirePairLocked(philosopher, forks.get(0), forks.get(1));
    }

    @PostMapping("/pair/release")
    public void releasePair(@RequestParam int philosopher, @RequestParam List<Integer> forks) {
        table.releasePair(philosopher, forks.get(0), forks.get(1));
    }

    @GetMapping
    public Map<String, Object> state() {
        return table.snapshot();
    }

    @GetMapping("/violations")
    public List<ForkTable.Violation> violations() {
        return table.violations();
    }

    @PostMapping("/config")
    public Map<String, Object> config(@RequestParam long latencyMs) {
        table.setCriticalLatencyMs(latencyMs);
        return Map.of("criticalLatencyMs", table.criticalLatencyMs());
    }

    @PostMapping("/reset")
    public void reset() {
        table.reset();
    }
}
