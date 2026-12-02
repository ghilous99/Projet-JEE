package fr.philo.philosopher.token;

import fr.philo.common.ForkRules;
import fr.philo.common.LamportClock;
import fr.philo.philosopher.token.TokenMessages.*;
import fr.philo.philosopher.token.TokenStateStore.State;
import fr.philo.philosopher.token.TokenStateStore.TokenRecord;

import java.util.*;

public class TokenProtocol {
    public record Req(long ts, int id, List<Integer> forks) implements Comparable<Req> {
        @Override
        public int compareTo(Req o) {
            int c = Long.compare(ts, o.ts);
            return c != 0 ? c : Integer.compare(id, o.id);
        }
    }

    static final class Token {
        final int fork;
        long seq;
        long uses;

        Token(int fork, long seq, long uses) {
            this.fork = fork;
            this.seq = seq;
            this.uses = uses;
        }
    }

    private final int id;
    private final int n;
    private final LamportClock clock;
    private final TokenStateStore store;
    private final TreeSet<Req> pending = new TreeSet<>();
    private final long[] released;
    private final long[] seqSeen;
    private final Map<Integer, Token> tokens = new TreeMap<>();
    private final Map<Integer, Transfer> outbox = new TreeMap<>();
    private final List<Outgoing> recovery = new ArrayList<>();
    private Req mine;
    private boolean eating;
    private long sent, received, duplicates;
    private boolean recovered;

    public TokenProtocol(int id, int n, LamportClock clock) {
        this(id, n, clock, TokenStateStore.NONE);
    }

    public TokenProtocol(int id, int n, LamportClock clock, TokenStateStore store) {
        if (n < 2) throw new IllegalArgumentException("au moins 2 philosophes");
        this.id = id;
        this.n = n;
        this.clock = clock;
        this.store = store;
        this.released = new long[n];
        this.seqSeen = new long[n];
        Arrays.fill(released, -1);
        Optional<State> saved = store.load();
        if (saved.isPresent()) {
            restore(saved.get());
        } else {
            tokens.put(id, new Token(id, 0, 0));
            persist();
        }
    }

    private void restore(State s) {
        recovered = true;
        clock.update(s.clock());
        s.tokens().forEach(t -> tokens.put(t.fork(), new Token(t.fork(), t.seq(), t.uses())));
        System.arraycopy(s.seqSeen(), 0, seqSeen, 0, n);
        System.arraycopy(s.released(), 0, released, 0, n);
        s.outbox().forEach(t -> {
            outbox.put(t.fork(), t);
            recovery.add(new Send(t.to(), t));
        });
        if (s.pendingRequestTs() != null) {
            markReleased(id, s.pendingRequestTs());
            recovery.add(new Broadcast(new Release(id, s.pendingRequestTs())));
        }
        persist();
    }

    public synchronized List<Outgoing> requestToEat() {
        if (mine != null) throw new IllegalStateException("demande déjà en cours");
        long ts = clock.tick();
        mine = new Req(ts, id, ForkRules.tokenRule(id, ts, n));
        pending.add(mine);
        List<Outgoing> out = new ArrayList<>();
        out.add(new Broadcast(new Request(id, ts, mine.forks())));
        evaluate(out);
        return finish(out);
    }

    public synchronized List<Outgoing> onRequest(Request r) {
        clock.update(r.ts());
        received++;
        List<Outgoing> out = new ArrayList<>();
        if (r.ts() > released[r.from()]) {
            pending.add(new Req(r.ts(), r.from(), List.copyOf(r.forks())));
        }
        evaluate(out);
        return finish(out);
    }

    public synchronized List<Outgoing> onRelease(Release r) {
        clock.update(r.ts());
        received++;
        markReleased(r.from(), r.ts());
        List<Outgoing> out = new ArrayList<>();
        evaluate(out);
        return finish(out);
    }

    public synchronized List<Outgoing> onTransfer(Transfer t) {
        clock.update(t.lamport());
        received++;
        List<Outgoing> out = new ArrayList<>();
        if (t.seq() <= seqSeen[t.fork()]) {
            duplicates++;
            return out;
        }
        seqSeen[t.fork()] = t.seq();
        tokens.put(t.fork(), new Token(t.fork(), t.seq(), t.uses()));
        for (int p = 0; p < n; p++) markReleased(p, t.released()[p]);
        if (t.forTs() <= released[id] && (mine == null || mine.ts() != t.forTs())) {
            out.add(new Broadcast(new Release(id, released[id])));
        }
        evaluate(out);
        return finish(out);
    }

    public synchronized void acked(int fork, long seq) {
        Transfer t = outbox.get(fork);
        if (t != null && t.seq() == seq) {
            outbox.remove(fork);
            persist();
        }
    }

    public synchronized List<Outgoing> doneEating() {
        if (!eating) throw new IllegalStateException("ne mange pas");
        eating = false;
        long ts = mine.ts();
        mine = null;
        clock.tick();
        markReleased(id, ts);
        List<Outgoing> out = new ArrayList<>();
        out.add(new Broadcast(new Release(id, ts)));
        evaluate(out);
        return finish(out);
    }

    public synchronized List<Outgoing> retransmit() {
        if (mine == null || eating) return List.of();
        return finish(new ArrayList<>(List.of(new Broadcast(new Request(id, mine.ts(), mine.forks())))));
    }

    public synchronized List<Outgoing> recoveryMessages() {
        List<Outgoing> r = List.copyOf(recovery);
        recovery.clear();
        return r;
    }

    private void evaluate(List<Outgoing> out) {
        for (Iterator<Map.Entry<Integer, Token>> it = tokens.entrySet().iterator(); it.hasNext(); ) {
            Token tk = it.next().getValue();
            if (eating && mine.forks().contains(tk.fork)) continue;
            Req best = oldestNeeding(tk.fork);
            if (best == null || best.id() == id) continue;
            it.remove();
            tk.seq++;
            Transfer t = new Transfer(tk.fork, tk.seq, id, best.id(), best.ts(), clock.tick(), tk.uses, released.clone());
            outbox.put(tk.fork, t);
            out.add(new Send(best.id(), t));
        }
        if (mine != null && !eating && tokens.keySet().containsAll(mine.forks())) {
            eating = true;
            for (int f : mine.forks()) tokens.get(f).uses++;
            notifyAll();
        }
    }

    private Req oldestNeeding(int fork) {
        for (Req r : pending) {
            if (r.forks().contains(fork)) return r;
        }
        return null;
    }

    private void markReleased(int p, long ts) {
        if (ts > released[p]) {
            released[p] = ts;
            pending.removeIf(r -> r.id() == p && r.ts() <= ts);
        }
    }

    private List<Outgoing> finish(List<Outgoing> out) {
        persist();
        for (Outgoing o : out) sent += o instanceof Broadcast ? n - 1 : 1;
        return out;
    }

    private volatile boolean retired;

    public void retire() {
        retired = true;
    }

    private void persist() {
        if (store == TokenStateStore.NONE || retired) return;
        store.save(new State(id, clock.get(),
                tokens.values().stream().map(t -> new TokenRecord(t.fork, t.seq, t.uses)).toList(),
                seqSeen.clone(), released.clone(), List.copyOf(outbox.values()), mine == null ? null : mine.ts()));
    }

    public synchronized boolean awaitEating(long timeoutMs) throws InterruptedException {
        long end = System.currentTimeMillis() + timeoutMs;
        while (!eating) {
            long left = end - System.currentTimeMillis();
            if (left <= 0) return false;
            wait(left);
        }
        return true;
    }

    public synchronized boolean hasRequest() {
        return mine != null;
    }

    public synchronized boolean isEating() {
        return eating;
    }

    public synchronized List<Integer> myForks() {
        return mine == null ? List.of() : mine.forks();
    }

    public synchronized Set<Integer> heldTokens() {
        return Set.copyOf(tokens.keySet());
    }

    public synchronized Set<Integer> inOutbox() {
        return Set.copyOf(outbox.keySet());
    }

    public synchronized long uses(int fork) {
        Token t = tokens.get(fork);
        return t == null ? -1 : t.uses;
    }

    public synchronized Map<String, Object> snapshot() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("lamport", clock.get());
        m.put("eating", eating);
        m.put("myRequest", mine);
        m.put("tokens", tokens.values().stream().map(t -> Map.of("fork", t.fork, "seq", t.seq, "uses", t.uses)).toList());
        m.put("unacknowledgedTransfers", outbox.keySet());
        m.put("pending", List.copyOf(pending));
        m.put("released", released.clone());
        m.put("messagesSent", sent);
        m.put("messagesReceived", received);
        m.put("duplicatesIgnored", duplicates);
        m.put("recoveredFromCrash", recovered);
        return m;
    }

    public int id() {
        return id;
    }

    public int size() {
        return n;
    }
}
