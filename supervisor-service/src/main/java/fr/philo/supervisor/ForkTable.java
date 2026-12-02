package fr.philo.supervisor;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

public class ForkTable {
    public record Violation(long at, int fork, Set<Integer> holders, String cause) { }

    private final int n;
    private volatile long criticalLatencyMs;
    private final int[] owner;
    private final List<Set<Integer>> holders = new ArrayList<>();
    private final List<Violation> violations = new CopyOnWriteArrayList<>();
    private final AtomicLong grants = new AtomicLong();
    private final AtomicLong refusals = new AtomicLong();
    private final AtomicLong illegalReleases = new AtomicLong();

    private final ReentrantLock lock = new ReentrantLock(true);
    private final Map<Integer, long[]> waiting = new HashMap<>();
    private long nextTicket = 1;

    public ForkTable(int n, long criticalLatencyMs) {
        this.n = n;
        this.criticalLatencyMs = criticalLatencyMs;
        this.owner = new int[n];
        Arrays.fill(owner, -1);
        for (int i = 0; i < n; i++) holders.add(ConcurrentHashMap.newKeySet());
    }

    public boolean isAvailable(int fork) {
        return owner[fork] == -1;
    }

    public boolean take(int fork, int philosopher) {
        if (owner[fork] != -1) {
            refusals.incrementAndGet();
            return false;
        }
        pause();
        owner[fork] = philosopher;
        grant(fork, philosopher, "take naïf");
        return true;
    }

    public void release(int fork, int philosopher) {
        if (owner[fork] != philosopher) illegalReleases.incrementAndGet();
        owner[fork] = -1;
        holders.get(fork).remove(philosopher);
    }

    public boolean acquirePairNoLock(int philosopher, int f1, int f2) {
        if (owner[f1] == -1 && owner[f2] == -1) {
            pause();
            owner[f1] = philosopher;
            owner[f2] = philosopher;
            grant(f1, philosopher, "paire sans verrou");
            grant(f2, philosopher, "paire sans verrou");
            return true;
        }
        refusals.incrementAndGet();
        return false;
    }

    public boolean acquirePairLocked(int philosopher, int f1, int f2) {
        lock.lock();
        try {
            long[] me = waiting.computeIfAbsent(philosopher, p -> new long[]{nextTicket++, f1, f2});
            boolean olderConflict = waiting.entrySet().stream()
                    .filter(e -> e.getKey() != philosopher)
                    .map(Map.Entry::getValue)
                    .anyMatch(o -> o[0] < me[0] && (o[1] == f1 || o[1] == f2 || o[2] == f1 || o[2] == f2));
            if (!olderConflict && owner[f1] == -1 && owner[f2] == -1) {
                pause();
                owner[f1] = philosopher;
                owner[f2] = philosopher;
                waiting.remove(philosopher);
                grant(f1, philosopher, "paire avec verrou");
                grant(f2, philosopher, "paire avec verrou");
                return true;
            }
            refusals.incrementAndGet();
            return false;
        } finally {
            lock.unlock();
        }
    }

    public void releasePair(int philosopher, int f1, int f2) {
        lock.lock();
        try {
            for (int f : new int[]{f1, f2}) {
                if (owner[f] == philosopher) owner[f] = -1; else illegalReleases.incrementAndGet();
                holders.get(f).remove(philosopher);
            }
        } finally {
            lock.unlock();
        }
    }

    public void releasePairNoLock(int philosopher, int f1, int f2) {
        for (int f : new int[]{f1, f2}) {
            if (owner[f] == philosopher) owner[f] = -1; else illegalReleases.incrementAndGet();
            holders.get(f).remove(philosopher);
        }
    }

    private void grant(int fork, int philosopher, String cause) {
        grants.incrementAndGet();
        Set<Integer> h = holders.get(fork);
        h.add(philosopher);
        if (h.size() > 1) {
            violations.add(new Violation(System.currentTimeMillis(), fork, Set.copyOf(h), cause));
        }
    }

    private void pause() {
        if (criticalLatencyMs > 0) {
            try {
                Thread.sleep(criticalLatencyMs);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        } else {
            Thread.yield();
        }
    }

    public synchronized void reset() {
        lock.lock();
        try {
            Arrays.fill(owner, -1);
            holders.forEach(Set::clear);
            violations.clear();
            waiting.clear();
            grants.set(0);
            refusals.set(0);
            illegalReleases.set(0);
        } finally {
            lock.unlock();
        }
    }

    public Map<String, Object> snapshot() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("forks", n);
        m.put("owners", owner.clone());
        m.put("holders", holders.stream().map(s -> new TreeSet<>(s)).toList());
        m.put("grants", grants.get());
        m.put("refusals", refusals.get());
        m.put("illegalReleases", illegalReleases.get());
        m.put("violations", violations.size());
        return m;
    }

    public List<Violation> violations() {
        return List.copyOf(violations);
    }

    public void setCriticalLatencyMs(long ms) {
        this.criticalLatencyMs = Math.max(0, ms);
    }

    public long criticalLatencyMs() {
        return criticalLatencyMs;
    }

    public int size() {
        return n;
    }
}
