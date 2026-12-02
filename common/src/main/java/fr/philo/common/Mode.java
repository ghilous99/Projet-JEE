package fr.philo.common;

public enum Mode {
    GATE,
    NAIVE,
    PAIR_NOLOCK,
    PAIR_LOCK,
    TOKEN,
    ZOOKEEPER;

    public boolean usesSupervisor() {
        return this == NAIVE || this == PAIR_NOLOCK || this == PAIR_LOCK;
    }
}
