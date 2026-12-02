package fr.philo.common;

import java.util.List;

public final class ForkRules {
    private ForkRules() {
    }

    public static List<Integer> neighbours(int philosopher, int n) {
        return sorted(philosopher, (philosopher + 1) % n);
    }

    public static List<Integer> tokenRule(int philosopher, long lamport, int n) {
        if (n < 2) {
            throw new IllegalArgumentException("Il faut au moins 2 fourchettes");
        }
        int second = (int) ((philosopher + 1 + Math.floorMod(lamport, (long) (n - 1))) % n);
        return sorted(philosopher, second);
    }

    private static List<Integer> sorted(int a, int b) {
        return a < b ? List.of(a, b) : List.of(b, a);
    }
}
