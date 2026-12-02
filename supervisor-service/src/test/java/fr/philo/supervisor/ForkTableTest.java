package fr.philo.supervisor;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class ForkTableTest {
    private static final int N = 5;

    @Test
    void naifAttribueUneFourchetteLibreEtRefuseUneFourchettePrise() {
        ForkTable t = new ForkTable(N, 0);
        assertThat(t.isAvailable(0)).isTrue();
        assertThat(t.take(0, 1)).isTrue();
        assertThat(t.isAvailable(0)).isFalse();
        assertThat(t.take(0, 2)).isFalse();
    }

    @Test
    @DisplayName("Faille naïve : n'importe qui peut libérer une fourchette qu'il ne détient pas")
    void naifLiberationIllegaleAcceptee() {
        ForkTable t = new ForkTable(N, 0);
        t.take(0, 1);
        t.release(0, 3);
        assertThat(t.isAvailable(0)).isTrue();
        assertThat(t.snapshot().get("illegalReleases")).isEqualTo(1L);
        assertThat(t.take(0, 2)).isTrue();
        assertThat(t.violations()).hasSize(1);
    }

    @Test
    @DisplayName("Faille naïve : interblocage quand chacun prend sa fourchette gauche")
    void naifInterblocage() {
        ForkTable t = new ForkTable(N, 0);
        for (int p = 0; p < N; p++) assertThat(t.take(p, p)).isTrue();
        for (int p = 0; p < N; p++) assertThat(t.take((p + 1) % N, p)).isFalse();
    }

    @Test
    void pairAvecVerrouToutOuRien() {
        ForkTable t = new ForkTable(N, 0);
        assertThat(t.acquirePairLocked(0, 0, 1)).isTrue();
        assertThat(t.acquirePairLocked(1, 1, 2)).isFalse();
        assertThat(t.isAvailable(2)).isTrue();
        t.releasePair(0, 0, 1);
        assertThat(t.acquirePairLocked(1, 1, 2)).isTrue();
    }

    @Test
    @DisplayName("Équité : une demande plus ancienne qui partage une fourchette ne peut pas être doublée")
    void pairAvecVerrouEquite() {
        ForkTable t = new ForkTable(N, 0);
        assertThat(t.acquirePairLocked(1, 1, 2)).isTrue();
        assertThat(t.acquirePairLocked(0, 0, 1)).isFalse();
        t.releasePair(1, 1, 2);
        assertThat(t.acquirePairLocked(4, 4, 0)).isFalse();
        assertThat(t.acquirePairLocked(2, 2, 3)).isTrue();
        assertThat(t.acquirePairLocked(0, 0, 1)).isTrue();
    }

    @Test
    void liberationDePaireParUnNonDetenteurComptee() {
        ForkTable t = new ForkTable(N, 0);
        t.acquirePairLocked(0, 0, 1);
        t.releasePair(3, 0, 1);
        assertThat(t.isAvailable(0)).isFalse();
        assertThat(t.snapshot().get("illegalReleases")).isEqualTo(2L);
    }

    private int concurrentPairGrants(boolean locked) throws Exception {
        ForkTable t = new ForkTable(N, 5);
        int threads = 8;
        ExecutorService ex = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger granted = new AtomicInteger();
        List<Future<?>> fs = new java.util.ArrayList<>();
        for (int p = 0; p < threads; p++) {
            int philo = p;
            fs.add(ex.submit(() -> {
                start.await();
                boolean ok = locked ? t.acquirePairLocked(philo, 0, 1) : t.acquirePairNoLock(philo, 0, 1);
                if (ok) granted.incrementAndGet();
                return null;
            }));
        }
        start.countDown();
        for (Future<?> f : fs) f.get(10, TimeUnit.SECONDS);
        ex.shutdown();
        return granted.get();
    }

    @RepeatedTest(5)
    @DisplayName("§3.1 sans verrou : plusieurs philosophes obtiennent la même paire (violation)")
    void sansVerrouCourseCritique() throws Exception {
        assertThat(concurrentPairGrants(false)).isGreaterThan(1);
    }

    @RepeatedTest(20)
    @DisplayName("§3.2 avec verrou : exactement une attribution, jamais de violation")
    void avecVerrouExclusionMutuelle() throws Exception {
        assertThat(concurrentPairGrants(true)).isEqualTo(1);
    }

    @Test
    @DisplayName("Naïf : test puis prise en deux requêtes → double attribution sous concurrence")
    void naifCourseEntreTestEtPrise() throws Exception {
        ForkTable t = new ForkTable(N, 5);
        ExecutorService ex = Executors.newFixedThreadPool(4);
        CountDownLatch start = new CountDownLatch(1);
        for (int p = 0; p < 4; p++) {
            int philo = p;
            ex.submit(() -> {
                start.await();
                if (t.isAvailable(0)) t.take(0, philo);
                return null;
            });
        }
        start.countDown();
        ex.shutdown();
        assertThat(ex.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        assertThat(t.violations()).isNotEmpty();
    }

    @Test
    @DisplayName("Stress avec verrou : 5 philosophes x 200 repas, aucune violation")
    void stressAvecVerrou() throws Exception {
        ForkTable t = new ForkTable(N, 0);
        ExecutorService ex = Executors.newFixedThreadPool(N);
        AtomicInteger meals = new AtomicInteger();
        for (int p = 0; p < N; p++) {
            int philo = p, f1 = Math.min(p, (p + 1) % N), f2 = Math.max(p, (p + 1) % N);
            ex.submit(() -> {
                for (int m = 0; m < 200; m++) {
                    while (!t.acquirePairLocked(philo, f1, f2)) Thread.onSpinWait();
                    meals.incrementAndGet();
                    t.releasePair(philo, f1, f2);
                }
            });
        }
        ex.shutdown();
        assertThat(ex.awaitTermination(60, TimeUnit.SECONDS)).isTrue();
        assertThat(meals.get()).isEqualTo(N * 200);
        assertThat(t.violations()).isEmpty();
    }
}
