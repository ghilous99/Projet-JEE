package fr.philo.philosopher.token;

import java.util.List;

public final class TokenMessages {
    private TokenMessages() {
    }

    public record Request(int from, long ts, List<Integer> forks) { }

    public record Release(int from, long ts) { }

    public record Transfer(int fork, long seq, int from, int to, long forTs, long lamport, long uses, long[] released) { }

    public sealed interface Outgoing permits Broadcast, Send { }

    public record Broadcast(Object message) implements Outgoing { }

    public record Send(int to, Object message) implements Outgoing { }
}
