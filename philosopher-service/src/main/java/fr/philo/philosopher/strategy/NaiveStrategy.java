package fr.philo.philosopher.strategy;

import fr.philo.common.EventType;
import fr.philo.philosopher.events.EventPublisher;

import java.util.ArrayList;
import java.util.List;

public class NaiveStrategy implements ForkStrategy {
    private final SupervisorClient supervisor;
    private final EventPublisher events;
    private final int id;
    private final int n;
    private final int pollMs;

    public NaiveStrategy(SupervisorClient supervisor, EventPublisher events, int id, int n, int pollMs) {
        this.supervisor = supervisor;
        this.events = events;
        this.id = id;
        this.n = n;
        this.pollMs = pollMs;
    }

    @Override
    public List<Integer> acquire(int meal) throws InterruptedException {
        List<Integer> held = new ArrayList<>();
        for (int fork : new int[]{id, (id + 1) % n}) {
            while (true) {
                if (supervisor.available(fork) && supervisor.take(fork, id)) break;
                Thread.sleep(pollMs);
            }
            held.add(fork);
            events.publish(EventType.FORK_ACQUIRED, meal, List.copyOf(held), "F" + fork + " obtenue");
        }
        return held;
    }

    @Override
    public void release(List<Integer> forks) {
        forks.forEach(f -> supervisor.release(f, id));
    }
}
