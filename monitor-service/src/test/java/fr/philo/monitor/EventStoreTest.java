package fr.philo.monitor;

import fr.philo.common.EventType;
import fr.philo.common.Mode;
import fr.philo.common.PhilosopherEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

class EventStoreTest {
    private final AtomicLong now = new AtomicLong(0);
    private final EventStore store = new EventStore(10_000, 5_000, 15_000, now::get);

    private static PhilosopherEvent ev(int p, EventType t, long lamport, long ts, int meal, Integer... forks) {
        return new PhilosopherEvent(p, t, lamport, ts, meal, List.of(forks), Mode.PAIR_LOCK, null, null);
    }

    private void tokenMeal(int p, long lamportBase, long start, long end, List<Integer> forks, List<Long> uses) {
        store.add(new PhilosopherEvent(p, EventType.HUNGRY, lamportBase, start, 1, List.of(), Mode.TOKEN, null, null));
        store.add(new PhilosopherEvent(p, EventType.EATING, lamportBase + 1, start, 1, forks, Mode.TOKEN, null, uses));
        store.add(new PhilosopherEvent(p, EventType.DONE, lamportBase + 2, end, 1, forks, Mode.TOKEN, null, null));
    }

    @Test
    @DisplayName("Jetons : deux repas avec le même numéro d'utilisation de F2 = duplication prouvée")
    void duplicationDeJetonDetecteeSansHorloge() {
        tokenMeal(0, 1, 100, 200, List.of(0, 2), List.of(5L, 7L));
        tokenMeal(3, 1, 900, 950, List.of(2, 3), List.of(7L, 4L));
        assertThat(store.violations()).singleElement().satisfies(v -> {
            assertThat(v.kind()).isEqualTo("JETON");
            assertThat(v.fork()).isEqualTo(2);
        });
    }

    @Test
    @DisplayName("Jetons : un recul d'horloge (intervalles qui se chevauchent) n'est PAS une violation")
    void reculHorlogeSansFauxPositif() {
        tokenMeal(0, 1, 1000, 1500, List.of(0, 2), List.of(5L, 7L));
        tokenMeal(2, 1, 1200, 1700, List.of(1, 2), List.of(3L, 8L));
        assertThat(store.violations()).isEmpty();
    }

    @Test
    @DisplayName("Modes supervisés : le compteur exact du superviseur remplace les chevauchements d'horloge")
    void sourceSuperviseur() {
        meal(0, 1, 0, 10, 30, 1, 0, 1);
        meal(1, 1, 5, 20, 40, 1, 1, 2);
        assertThat(stats().get("violations")).isEqualTo(1L);
        assertThat(stats().get("violationSource")).isEqualTo("HORLOGE");
        store.setSupervisorViolations(() -> 0);
        assertThat(stats().get("violations")).isEqualTo(0L);
        assertThat(stats().get("violationSource")).isEqualTo("SUPERVISEUR");
        assertThat(stats().get("apparentOverlaps")).isEqualTo(1L);
    }

    @Test
    @DisplayName("Recul de l'horloge système détecté (horloge logique croissante, heure décroissante)")
    void reculHorlogeCompte() {
        store.add(ev(1, EventType.THINKING, 1, 5_000, 1));
        store.add(ev(1, EventType.HUNGRY, 2, 4_300, 1));
        store.add(ev(1, EventType.EATING, 3, 4_400, 1, 1, 2));
        assertThat(stats().get("clockRegressions")).isEqualTo(1L);
    }

    private void meal(int p, long lamportBase, long hungry, long start, long end, int meal, Integer... forks) {
        store.add(ev(p, EventType.HUNGRY, lamportBase, hungry, meal));
        store.add(ev(p, EventType.EATING, lamportBase + 1, start, meal, forks));
        store.add(ev(p, EventType.DONE, lamportBase + 2, end, meal, forks));
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> stats() {
        return (Map<String, Object>) store.state().get("stats");
    }

    @Test
    void repasDisjointsSansViolation() {
        meal(0, 1, 0, 10, 20, 1, 0, 1);
        meal(1, 1, 5, 25, 30, 1, 1, 2);
        assertThat(store.violations()).isEmpty();
        assertThat(stats().get("totalMeals")).isEqualTo(2);
    }

    @Test
    void chevauchementSurFourchettePartageeDetecte() {
        meal(0, 1, 0, 10, 30, 1, 0, 1);
        meal(1, 1, 5, 20, 40, 1, 1, 2);
        assertThat(store.violations()).hasSize(1);
        assertThat(store.violations().get(0).fork()).isEqualTo(1);
    }

    @Test
    void chevauchementSansFourchetteCommuneAutorise() {
        meal(0, 1, 0, 10, 30, 1, 0, 1);
        meal(2, 1, 0, 10, 30, 1, 2, 3);
        assertThat(store.violations()).isEmpty();
    }

    @Test
    void historiqueReconstruitParHorlogeMalgreArriveeDesordonnee() {
        store.add(ev(3, EventType.DONE, 3, 30, 1, 3, 4));
        store.add(ev(3, EventType.HUNGRY, 1, 10, 1));
        store.add(ev(3, EventType.EATING, 2, 20, 1, 3, 4));
        assertThat(store.history(3)).extracting(PhilosopherEvent::type)
                .containsExactly(EventType.HUNGRY, EventType.EATING, EventType.DONE);
        List<Map<String, Object>> ph = (List<Map<String, Object>>) store.state().get("philosophers");
        assertThat(ph.get(0).get("outOfOrderArrivals")).isEqualTo(2L);
        assertThat(ph.get(0).get("state")).isEqualTo("DONE");
    }

    @Test
    void interblocageSuspecte() {
        for (int p = 0; p < 5; p++) {
            store.add(ev(p, EventType.HUNGRY, 1, 0, 1));
            store.add(ev(p, EventType.FORK_ACQUIRED, 2, 1, 1, p));
        }
        now.set(1_000);
        assertThat(stats().get("deadlockSuspected")).isEqualTo(false);
        now.set(6_000);
        assertThat(stats().get("deadlockSuspected")).isEqualTo(true);
        assertThat(stats().get("hungry")).isEqualTo(5);
    }

    @Test
    void famineDetecteeEtEquite() {
        meal(0, 1, 0, 1, 2, 1, 0, 1);
        meal(0, 4, 3, 4, 5, 2, 0, 1);
        store.add(ev(1, EventType.HUNGRY, 1, 0, 1));
        now.set(20_000);
        assertThat((List<Integer>) stats().get("starving")).containsExactly(1);
        assertThat((double) stats().get("fairnessJain")).isEqualTo(0.5);
    }

    @Test
    void tempsAttenteMesure() {
        meal(0, 1, 100, 350, 400, 1, 0, 1);
        List<Map<String, Object>> ph = (List<Map<String, Object>>) store.state().get("philosophers");
        assertThat(ph.get(0).get("maxWaitMs")).isEqualTo(250L);
    }

    @Test
    void apresBasculeLesEvenementsDeLAncienModeSontIgnores() {
        store.reset(Mode.TOKEN);
        store.add(ev(0, EventType.EATING, 10, 100, 1, 0, 1));
        store.add(new PhilosopherEvent(1, EventType.HUNGRY, 5, 100, 1, List.of(), Mode.TOKEN, null, null));
        assertThat(store.staleIgnored()).isEqualTo(1);
        assertThat(store.state().get("philosophers")).asList().hasSize(1);
        store.reset();
        store.add(ev(0, EventType.EATING, 11, 100, 1, 0, 1));
        assertThat(store.state().get("philosophers")).asList().hasSize(1);
    }
}
