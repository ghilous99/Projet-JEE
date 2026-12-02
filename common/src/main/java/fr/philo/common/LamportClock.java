package fr.philo.common;

public final class LamportClock {
    private long time;

    public LamportClock() {
        this(0);
    }

    public LamportClock(long initial) {
        this.time = initial;
    }

    public synchronized long tick() {
        return ++time;
    }

    public synchronized long update(long received) {
        time = Math.max(time, received) + 1;
        return time;
    }

    public synchronized long get() {
        return time;
    }
}
