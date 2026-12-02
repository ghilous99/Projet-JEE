package fr.philo.common;

import java.util.List;

public record PhilosopherEvent(int philosopherId,
                               EventType type,
                               long lamport,
                               long timestamp,
                               int meal,
                               List<Integer> forks,
                               Mode mode,
                               String detail,
                               List<Long> forkUses) {
    public PhilosopherEvent {
        forks = forks == null ? List.of() : List.copyOf(forks);
        forkUses = forkUses == null ? List.of() : List.copyOf(forkUses);
    }
}
