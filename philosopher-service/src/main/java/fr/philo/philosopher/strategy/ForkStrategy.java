package fr.philo.philosopher.strategy;

import java.util.List;

public interface ForkStrategy {
    List<Integer> acquire(int meal) throws InterruptedException;

    void release(List<Integer> forks);

    default List<Long> useNumbers(List<Integer> forks) {
        return List.of();
    }

    default void close() {
    }
}
