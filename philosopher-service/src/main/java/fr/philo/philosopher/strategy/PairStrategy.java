package fr.philo.philosopher.strategy;

import fr.philo.common.ForkRules;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

public class PairStrategy implements ForkStrategy {
    private final SupervisorClient supervisor;
    private final String path;
    private final int id;
    private final int n;
    private final int pollMs;

    public PairStrategy(SupervisorClient supervisor, boolean locked, int id, int n, int pollMs) {
        this.supervisor = supervisor;
        this.path = locked ? "pair" : "pair-nolock";
        this.id = id;
        this.n = n;
        this.pollMs = pollMs;
    }

    @Override
    public List<Integer> acquire(int meal) throws InterruptedException {
        List<Integer> forks = ForkRules.neighbours(id, n);
        while (!supervisor.acquirePair(path, id, forks)) {
            Thread.sleep(pollMs / 2 + ThreadLocalRandom.current().nextInt(pollMs));
        }
        return forks;
    }

    @Override
    public void release(List<Integer> forks) {
        supervisor.releasePair(path, id, forks);
    }
}
