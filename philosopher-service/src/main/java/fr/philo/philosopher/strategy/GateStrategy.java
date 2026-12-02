package fr.philo.philosopher.strategy;

import java.util.List;

public class GateStrategy implements ForkStrategy {
    @Override
    public List<Integer> acquire(int meal) {
        return List.of();
    }

    @Override
    public void release(List<Integer> forks) {
    }
}
