package fr.philo.monitor;

import fr.philo.common.EventType;
import fr.philo.common.Mode;
import fr.philo.common.PhilosopherEvent;

import java.util.*;
import java.util.function.LongSupplier;

public class EventStore {
    public record Meal(int philosopher, int meal, long start, long end, List<Integer> forks, List<Long> forkUses,
                       long waitMs) { }

    public record Violation(Meal a, Meal b, int fork, String kind) { }

    static final class Philo {
        final int id;
        final TreeMap<Long, PhilosopherEvent> history = new TreeMap<>();
        PhilosopherEvent last;
        long hungrySince = -1;
        PhilosopherEvent eating;
        int meals;
        long totalWait, maxWait;
        long outOfOrder, maxLamportSeen, timestampAtMaxLamport, clockRegressions;

        Philo(int id) {
            this.id = id;
        }
    }

    private final int maxEvents;
    private final long deadlockMs;
    private final long starvationMs;
    private final LongSupplier clock;

    private final Map<Integer, Philo> philos = new TreeMap<>();
    private final Deque<PhilosopherEvent> arrival = new ArrayDeque<>();
    private final List<Meal> meals = new ArrayList<>();
    private final List<Violation> violations = new ArrayList<>();
    private final Map<String, Meal> usesSeen = new HashMap<>();
    private long lastEatingStart = -1;
    private long received;
    private LongSupplier supervisorViolations = () -> -1;

    public void setSupervisorViolations(LongSupplier source) {
        this.supervisorViolations = source;
    }

    private fr.philo.common.Mode currentMode;
    private long staleIgnored;

    synchronized long staleIgnored() {
        return staleIgnored;
    }

    public EventStore(int maxEvents, long deadlockMs, long starvationMs, LongSupplier clock) {
        this.maxEvents = maxEvents;
        this.deadlockMs = deadlockMs;
        this.starvationMs = starvationMs;
        this.clock = clock;
    }

    public synchronized void add(PhilosopherEvent e) {
        if (currentMode != null && e.mode() != null && e.mode() != currentMode) {
            staleIgnored++;
            return;
        }
        received++;
        arrival.addLast(e);
        if (arrival.size() > maxEvents) arrival.removeFirst();

        Philo p = philos.computeIfAbsent(e.philosopherId(), Philo::new);
        if (e.lamport() < p.maxLamportSeen) {
            p.outOfOrder++;
        } else {
            if (p.maxLamportSeen > 0 && e.timestamp() < p.timestampAtMaxLamport) p.clockRegressions++;
            p.maxLamportSeen = e.lamport();
            p.timestampAtMaxLamport = e.timestamp();
        }
        p.history.put(e.lamport(), e);
        if (p.history.size() > 2000) p.history.pollFirstEntry();
        if (p.last == null || e.lamport() >= p.last.lamport()) p.last = e;

        switch (e.type()) {
            case HUNGRY -> p.hungrySince = e.timestamp();
            case EATING -> {
                p.eating = e;
                lastEatingStart = Math.max(lastEatingStart, e.timestamp());
            }
            case DONE -> closeMeal(p, e);
            default -> { }
        }
    }

    private void closeMeal(Philo p, PhilosopherEvent done) {
        PhilosopherEvent start = p.eating;
        if (start == null) return;
        long wait = p.hungrySince >= 0 ? Math.max(0, start.timestamp() - p.hungrySince) : 0;
        Meal m = new Meal(p.id, start.meal(), start.timestamp(), done.timestamp(), start.forks(), start.forkUses(), wait);
        p.meals++;
        p.totalWait += wait;
        p.maxWait = Math.max(p.maxWait, wait);
        p.eating = null;
        p.hungrySince = -1;
        if (!m.forkUses().isEmpty() && m.forkUses().size() == m.forks().size()) {
            for (int k = 0; k < m.forks().size(); k++) {
                String key = m.forks().get(k) + "#" + m.forkUses().get(k);
                Meal prev = usesSeen.putIfAbsent(key, m);
                if (prev != null) violations.add(new Violation(prev, m, m.forks().get(k), "JETON"));
            }
        } else {
            for (Meal other : meals) {
                if (other.philosopher() == m.philosopher() || !other.forkUses().isEmpty()) continue;
                if (other.start() < m.end() && m.start() < other.end()) {
                    for (int f : m.forks()) {
                        if (other.forks().contains(f)) {
                            violations.add(new Violation(other, m, f, "HORLOGE"));
                            break;
                        }
                    }
                }
            }
        }
        meals.add(m);
        if (meals.size() > maxEvents) meals.remove(0);
    }

    public synchronized Map<String, Object> state() {
        long now = clock.getAsLong();
        List<Map<String, Object>> list = new ArrayList<>();
        List<Integer> starving = new ArrayList<>();
        int hungry = 0, eating = 0;
        for (Philo p : philos.values()) {
            String st = p.last == null ? "?" : p.last.type().name();
            boolean waiting = p.last != null
                    && (p.last.type() == EventType.HUNGRY || p.last.type() == EventType.FORK_ACQUIRED);
            if (waiting) {
                hungry++;
                if (p.hungrySince >= 0 && now - p.hungrySince > starvationMs) starving.add(p.id);
            }
            if (p.last != null && p.last.type() == EventType.EATING) eating++;
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", p.id);
            m.put("state", st);
            m.put("mode", p.last == null ? null : p.last.mode());
            m.put("forks", p.last == null ? List.of() : p.last.forks());
            m.put("lamport", p.maxLamportSeen);
            m.put("meals", p.meals);
            m.put("waitingMs", p.hungrySince >= 0 ? now - p.hungrySince : 0);
            m.put("avgWaitMs", p.meals == 0 ? 0 : p.totalWait / p.meals);
            m.put("maxWaitMs", p.maxWait);
            m.put("outOfOrderArrivals", p.outOfOrder);
            m.put("clockRegressions", p.clockRegressions);
            list.add(m);
        }
        boolean deadlock = hungry > 0 && eating == 0
                && oldestHunger(now) > deadlockMs
                && (lastEatingStart < 0 || now - lastEatingStart > deadlockMs);

        Map<String, Object> stats = new LinkedHashMap<>();
        stats.put("eventsReceived", received);
        stats.put("totalMeals", meals.size());
        Map.Entry<Long, String> eff = effectiveViolations();
        stats.put("violations", eff.getKey());
        stats.put("violationSource", eff.getValue());
        stats.put("apparentOverlaps", violations.stream().filter(v -> v.kind().equals("HORLOGE")).count());
        stats.put("clockRegressions", philos.values().stream().mapToLong(p -> p.clockRegressions).sum());
        stats.put("fairnessJain", jain());
        stats.put("deadlockSuspected", deadlock);
        stats.put("starving", starving);
        stats.put("hungry", hungry);
        stats.put("eating", eating);
        return Map.of("philosophers", list, "stats", stats);
    }

    public synchronized Map.Entry<Long, String> effectiveViolations() {
        Mode mode = philos.values().stream().map(p -> p.last).filter(Objects::nonNull)
                .max(Comparator.comparingLong(PhilosopherEvent::timestamp)).map(PhilosopherEvent::mode).orElse(null);
        long jeton = violations.stream().filter(v -> v.kind().equals("JETON")).count();
        long horloge = violations.size() - jeton;
        if (mode == Mode.TOKEN) return Map.entry(jeton, "JETONS");
        if (mode == Mode.ZOOKEEPER) return Map.entry(jeton, "ZOOKEEPER");
        long sup = mode != null && mode.usesSupervisor() ? supervisorViolations.getAsLong() : -1;
        if (sup >= 0) return Map.entry(sup, "SUPERVISEUR");
        return Map.entry(horloge + jeton, "HORLOGE");
    }

    private long oldestHunger(long now) {
        return philos.values().stream().filter(p -> p.hungrySince >= 0)
                .mapToLong(p -> now - p.hungrySince).max().orElse(0);
    }

    synchronized double jain() {
        if (philos.isEmpty()) return 1.0;
        double s = 0, s2 = 0;
        for (Philo p : philos.values()) {
            s += p.meals;
            s2 += (double) p.meals * p.meals;
        }
        return s2 == 0 ? 1.0 : Math.round(s * s / (philos.size() * s2) * 1000) / 1000.0;
    }

    public synchronized List<PhilosopherEvent> history(int philosopher) {
        Philo p = philos.get(philosopher);
        return p == null ? List.of() : List.copyOf(p.history.values());
    }

    public synchronized List<PhilosopherEvent> globalHistory(int limit) {
        return philos.values().stream().flatMap(p -> p.history.values().stream())
                .sorted(Comparator.comparingLong(PhilosopherEvent::lamport).thenComparingInt(PhilosopherEvent::philosopherId))
                .skip(Math.max(0, philos.values().stream().mapToInt(p -> p.history.size()).sum() - limit))
                .toList();
    }

    public synchronized List<PhilosopherEvent> lastArrivals(int limit) {
        return arrival.stream().skip(Math.max(0, arrival.size() - limit)).toList();
    }

    public synchronized List<Meal> meals(long sinceMs) {
        return meals.stream().filter(m -> m.end() >= sinceMs).toList();
    }

    public synchronized List<Violation> violations() {
        return List.copyOf(violations);
    }

    public synchronized long totalMeals() {
        return meals.size();
    }

    public synchronized void reset() {
        reset(null);
    }

    public synchronized void reset(fr.philo.common.Mode mode) {
        currentMode = mode;
        staleIgnored = 0;
        philos.clear();
        arrival.clear();
        meals.clear();
        violations.clear();
        usesSeen.clear();
        lastEatingStart = -1;
        received = 0;
    }
}
