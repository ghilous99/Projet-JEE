package fr.philo.philosopher.token;

import fr.philo.common.ForkRules;
import fr.philo.common.LamportClock;
import fr.philo.philosopher.token.TokenMessages.*;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.*;

import static org.assertj.core.api.Assertions.assertThat;

class TokenProtocolTest {
    private static final int N = 5;

    private static TokenProtocol node(int id) {
        return new TokenProtocol(id, N, new LamportClock());
    }

    private static <T> List<T> sends(List<Outgoing> out, Class<T> type) {
        List<T> r = new ArrayList<>();
        for (Outgoing o : out) {
            Object m = o instanceof Send s ? s.message() : ((Broadcast) o).message();
            if (type.isInstance(m)) r.add(type.cast(m));
        }
        return r;
    }

    @Test
    void initialementChacunDetientLeJetonDeSaFourchette() {
        for (int i = 0; i < N; i++) assertThat(node(i).heldTokens()).containsExactly(i);
    }

    @Test
    void demandeDiffuseeAvecLesFourchettesDeLaRegle() {
        TokenProtocol p0 = node(0);
        List<Outgoing> out = p0.requestToEat();
        Request r = sends(out, Request.class).get(0);
        assertThat(r.ts()).isEqualTo(1);
        assertThat(r.forks()).isEqualTo(ForkRules.tokenRule(0, 1, N));
        assertThat(out.get(0)).isInstanceOf(Broadcast.class);
    }

    @Test
    @DisplayName("Un détenteur inactif cède son jeton au demandeur")
    void detenteurInactifCede() {
        TokenProtocol p2 = node(2);
        List<Outgoing> out = p2.onRequest(new Request(0, 1, List.of(0, 2)));
        Transfer t = sends(out, Transfer.class).get(0);
        assertThat(t.fork()).isEqualTo(2);
        assertThat(t.to()).isEqualTo(0);
        assertThat(t.seq()).isEqualTo(1);
        assertThat(p2.heldTokens()).isEmpty();
        assertThat(p2.inOutbox()).containsExactly(2);
        p2.acked(2, 1);
        assertThat(p2.inOutbox()).isEmpty();
    }

    @Test
    @DisplayName("On mange dès qu'on détient les deux jetons ; pendant le repas on ne cède rien")
    void mangerPuisNePasCeder() {
        TokenProtocol p0 = node(0);
        List<Integer> forks = sends(p0.requestToEat(), Request.class).get(0).forks();
        int other = forks.get(1);
        p0.onTransfer(new Transfer(other, 1, other, 0, 1, 2, 0, new long[]{-1, -1, -1, -1, -1}));
        assertThat(p0.isEating()).isTrue();
        assertThat(sends(p0.onRequest(new Request(3, 0, List.of(0, 3))), Transfer.class)).isEmpty();
        List<Outgoing> out = p0.doneEating();
        assertThat(sends(out, Release.class)).hasSize(1);
        assertThat(sends(out, Transfer.class)).extracting(Transfer::fork, Transfer::to)
                .containsExactly(org.assertj.core.groups.Tuple.tuple(0, 3));
    }

    @Test
    @DisplayName("Un affamé plus récent cède à une demande plus ancienne (pas d'interblocage)")
    void affameRecentCedeALancien() {
        TokenProtocol p1 = node(1);
        p1.onRequest(new Request(4, 50, List.of(3, 4)));
        List<Integer> mineForks = sends(p1.requestToEat(), Request.class).get(0).forks();
        assertThat(mineForks).contains(1);
        List<Outgoing> out = p1.onRequest(new Request(0, 5, List.of(0, 1)));
        assertThat(sends(out, Transfer.class)).extracting(Transfer::fork).containsExactly(1);
        assertThat(p1.heldTokens()).doesNotContain(1);
    }

    @Test
    @DisplayName("Un affamé plus ancien garde son jeton face à une demande plus récente")
    void affameAncienGarde() {
        TokenProtocol p1 = node(1);
        p1.requestToEat();
        List<Outgoing> out = p1.onRequest(new Request(0, 9, List.of(0, 1)));
        assertThat(sends(out, Transfer.class)).isEmpty();
        assertThat(p1.heldTokens()).contains(1);
    }

    @Test
    void transfertDuplique_ignore() {
        TokenProtocol p0 = node(0);
        p0.requestToEat();
        Transfer t = new Transfer(3, 1, 3, 0, 1, 2, 0, new long[]{-1, -1, -1, -1, -1});
        p0.onTransfer(t);
        p0.onTransfer(t);
        assertThat(p0.snapshot().get("duplicatesIgnored")).isEqualTo(1L);
    }

    @Test
    void demandeObsoleteIgnoree() {
        TokenProtocol p2 = node(2);
        p2.onRelease(new Release(0, 7));
        assertThat(sends(p2.onRequest(new Request(0, 5, List.of(0, 2))), Transfer.class)).isEmpty();
        assertThat(p2.heldTokens()).containsExactly(2);
    }

    @Test
    @DisplayName("Release perdu : le vecteur transporté par le jeton purge la demande obsolète")
    void vecteurReleasedPurge() {
        TokenProtocol p2 = node(2);
        p2.onRequest(new Request(0, 5, List.of(0, 2)));
        p2.requestToEat();
        long[] vec = {5, -1, -1, -1, -1};
        p2.onTransfer(new Transfer(2, 2, 0, 2, 0, 9, 1, vec));
        @SuppressWarnings("unchecked")
        List<TokenProtocol.Req> pending = (List<TokenProtocol.Req>) p2.snapshot().get("pending");
        assertThat(pending).noneMatch(r -> r.id() == 0);
    }

    @Test
    void retransmissionDeLaDemandeEnAttente() {
        TokenProtocol p0 = node(0);
        assertThat(p0.retransmit()).isEmpty();
        p0.requestToEat();
        assertThat(sends(p0.retransmit(), Request.class)).hasSize(1);
    }

    @Test
    @DisplayName("Sans stockage stable, un redémarrage DUPLIQUE un jeton (justifie la persistance)")
    void sansPersistanceRedemarrageDuplique() {
        TokenProtocol p0 = node(0);
        TokenProtocol p1 = node(1);
        Transfer t = sends(p0.onRequest(new Request(1, 1, List.of(0, 1))), Transfer.class).get(0);
        p1.onTransfer(t);
        TokenProtocol p0Restarted = node(0);
        assertThat(p0Restarted.heldTokens()).contains(0);
        assertThat(p1.heldTokens()).contains(0);
    }

    @Test
    @DisplayName("Avec stockage stable : jeton non acquitté réémis après crash, doublon ignoré à la réception")
    void crashAvantAccuseReception() {
        TokenStateStore.InMemory store0 = new TokenStateStore.InMemory();
        TokenProtocol p0 = new TokenProtocol(0, N, new LamportClock(), store0);
        TokenProtocol p1 = node(1);
        Transfer t = sends(p0.onRequest(new Request(1, 1, List.of(0, 1))), Transfer.class).get(0);
        p1.onTransfer(t);
        TokenProtocol p0Restarted = new TokenProtocol(0, N, new LamportClock(), store0);
        assertThat(p0Restarted.heldTokens()).doesNotContain(0);
        List<Transfer> resent = sends(p0Restarted.recoveryMessages(), Transfer.class);
        assertThat(resent).containsExactly(t);
        p1.onTransfer(resent.get(0));
        assertThat(p1.snapshot().get("duplicatesIgnored")).isEqualTo(1L);
        assertThat(p1.heldTokens()).contains(0);
    }

    @Test
    @DisplayName("Crash pendant une demande : la demande est abandonnée par un Release au redémarrage")
    void crashPendantDemande() {
        TokenStateStore.InMemory store = new TokenStateStore.InMemory();
        TokenProtocol p2 = new TokenProtocol(2, N, new LamportClock(), store);
        long ts = sends(p2.requestToEat(), Request.class).get(0).ts();
        TokenProtocol restarted = new TokenProtocol(2, N, new LamportClock(), store);
        assertThat(sends(restarted.recoveryMessages(), Release.class)).containsExactly(new Release(2, ts));
        assertThat(restarted.snapshot().get("recoveredFromCrash")).isEqualTo(true);
    }

    private record InFlight(int from, int to, Object msg) { }

    private static final class Sim {
        final Random rnd;
        final int n;
        final TokenProtocol[] p;
        final TokenStateStore.InMemory[] stores;
        final boolean[] alive;
        final List<InFlight> net = new ArrayList<>();
        final int[] meals;
        final int[] eatTimer;
        final long[] hungrySince;
        long maxWait = 0, steps = 0;
        int crashes = 0;
        final double lossRate, dupRate, crashRate;

        Sim(int n, long seed, double lossRate, double dupRate) {
            this(n, seed, lossRate, dupRate, 0.0);
        }

        Sim(int n, long seed, double lossRate, double dupRate, double crashRate) {
            this.n = n;
            this.rnd = new Random(seed);
            this.lossRate = lossRate;
            this.dupRate = dupRate;
            this.crashRate = crashRate;
            p = new TokenProtocol[n];
            stores = new TokenStateStore.InMemory[n];
            alive = new boolean[n];
            for (int i = 0; i < n; i++) {
                stores[i] = new TokenStateStore.InMemory();
                p[i] = new TokenProtocol(i, n, new LamportClock(), crashRate > 0 ? stores[i] : TokenStateStore.NONE);
                alive[i] = true;
            }
            meals = new int[n];
            eatTimer = new int[n];
            hungrySince = new long[n];
            Arrays.fill(hungrySince, -1);
        }

        void emit(int from, List<Outgoing> out) {
            for (Outgoing o : out) {
                if (o instanceof Broadcast b) {
                    for (int j = 0; j < n; j++) {
                        if (j == from) continue;
                        if (rnd.nextDouble() < lossRate) continue;
                        net.add(new InFlight(from, j, b.message()));
                    }
                } else if (o instanceof Send s) {
                    net.add(new InFlight(from, s.to(), s.message()));
                    if (rnd.nextDouble() < dupRate) net.add(new InFlight(from, s.to(), s.message()));
                }
            }
        }

        boolean run(int mealsWanted, long maxSteps) {
            while (steps++ < maxSteps) {
                if (Arrays.stream(meals).allMatch(m -> m >= mealsWanted) && noneHungry() && allAlive()) return true;
                int action = rnd.nextInt(10);
                if (crashRate > 0) {
                    for (int i = 0; i < n; i++) if (!alive[i] && rnd.nextInt(100) == 0) restart(i);
                    if (steps == 50 || rnd.nextDouble() < crashRate) {
                        int victim = rnd.nextInt(n);
                        if (alive[victim]) crash(victim);
                    }
                }
                if (action < 6 && !net.isEmpty()) {
                    InFlight m = net.remove(rnd.nextInt(net.size()));
                    if (!alive[m.to()]) {
                        if (m.msg() instanceof Transfer) net.add(m);
                        continue;
                    }
                    TokenProtocol t = p[m.to()];
                    List<Outgoing> out = switch (m.msg()) {
                        case Request r -> t.onRequest(r);
                        case Release r -> t.onRelease(r);
                        case Transfer tr -> t.onTransfer(tr);
                        default -> throw new IllegalStateException();
                    };
                    if (m.msg() instanceof Transfer tr && alive[m.from()]) p[m.from()].acked(tr.fork(), tr.seq());
                    emit(m.to(), out);
                } else {
                    int i = rnd.nextInt(n);
                    if (!alive[i]) continue;
                    TokenProtocol t = p[i];
                    if (t.isEating()) {
                        if (--eatTimer[i] <= 0) {
                            meals[i]++;
                            emit(i, t.doneEating());
                        }
                    } else if (hungrySince[i] >= 0) {
                        if (rnd.nextInt(8) == 0) emit(i, t.retransmit());
                    } else if (meals[i] < mealsWanted) {
                        hungrySince[i] = steps;
                        emit(i, t.requestToEat());
                    }
                }
                for (int i = 0; i < n; i++) {
                    if (alive[i] && p[i].isEating() && hungrySince[i] >= 0) {
                        maxWait = Math.max(maxWait, steps - hungrySince[i]);
                        hungrySince[i] = -1;
                        eatTimer[i] = 1 + rnd.nextInt(3);
                    }
                }
                checkSafety();
            }
            return false;
        }

        void crash(int i) {
            alive[i] = false;
            crashes++;
            hungrySince[i] = -1;
            eatTimer[i] = 0;
            p[i] = null;
        }

        void restart(int i) {
            p[i] = new TokenProtocol(i, n, new LamportClock(), stores[i]);
            alive[i] = true;
            emit(i, p[i].recoveryMessages());
        }

        boolean allAlive() {
            for (boolean a : alive) if (!a) return false;
            return true;
        }

        boolean noneHungry() {
            for (int i = 0; i < n; i++) if (alive[i] && (hungrySince[i] >= 0 || p[i].isEating())) return false;
            return true;
        }

        Set<Integer> held(int i) {
            if (alive[i]) return p[i].heldTokens();
            Set<Integer> s = new HashSet<>();
            stores[i].load().ifPresent(st -> st.tokens().forEach(t -> s.add(t.fork())));
            return s;
        }

        void checkSafety() {
            Map<Integer, Integer> holder = new HashMap<>();
            for (int i = 0; i < n; i++) {
                for (int f : held(i)) {
                    Integer prev = holder.put(f, i);
                    assertThat(prev).as("jeton F%d dupliqué chez P%d et P%d", f, prev, i).isNull();
                }
            }
            for (int i = 0; i < n; i++) {
                if (!alive[i] || !p[i].isEating()) continue;
                assertThat(p[i].heldTokens()).as("P%d mange sans ses jetons", i).containsAll(p[i].myForks());
                for (int j = i + 1; j < n; j++) {
                    if (alive[j] && p[j].isEating()) {
                        assertThat(Collections.disjoint(p[i].myForks(), p[j].myForks()))
                                .as("P%d et P%d mangent avec une fourchette commune", i, j).isTrue();
                    }
                }
            }
        }
    }

    @RepeatedTest(300)
    @DisplayName("Simulation réseau fiable mais désordonné : sûreté + vivacité")
    void simulationReseauDesordonne() {
        Sim s = new Sim(N, new Random().nextLong(), 0.0, 0.0);
        assertThat(s.run(10, 2_000_000)).as("tous les philosophes ont-ils fini ?").isTrue();
    }

    @RepeatedTest(300)
    @DisplayName("Simulation réseau hostile (30 % de pertes, 30 % de doublons) : sûreté + vivacité")
    void simulationReseauHostile() {
        Sim s = new Sim(N, new Random().nextLong(), 0.3, 0.3);
        assertThat(s.run(10, 3_000_000)).as("tous les philosophes ont-ils fini ?").isTrue();
    }

    @RepeatedTest(300)
    @DisplayName("Simulation avec crashs et redémarrages (stockage stable) + réseau hostile : sûreté + vivacité")
    void simulationCrashReprise() {
        Sim s = new Sim(N, new Random().nextLong(), 0.2, 0.2, 0.002);
        assertThat(s.run(10, 5_000_000)).as("tous les philosophes ont-ils fini ?").isTrue();
        assertThat(s.crashes).isPositive();
    }

    @ParameterizedTest(name = "N = {0}")
    @CsvSource({"2", "3", "7", "12"})
    void simulationDifferentesTailles(int n) {
        for (int k = 0; k < 20; k++) {
            Sim s = new Sim(n, k, 0.2, 0.2, k % 2 == 0 ? 0.0 : 0.001);
            assertThat(s.run(8, 5_000_000)).isTrue();
        }
    }
}
