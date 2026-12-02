package fr.philo.common;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CommonTest {
    @Test
    void lamportTickEtReception() {
        LamportClock c = new LamportClock();
        assertThat(c.tick()).isEqualTo(1);
        assertThat(c.update(10)).isEqualTo(11);
        assertThat(c.update(3)).isEqualTo(12);
        assertThat(c.get()).isEqualTo(12);
    }

    @Test
    void lamportThreadSafe() throws Exception {
        LamportClock c = new LamportClock();
        ExecutorService ex = Executors.newFixedThreadPool(8);
        for (int i = 0; i < 10_000; i++) ex.submit(c::tick);
        ex.shutdown();
        assertThat(ex.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        assertThat(c.get()).isEqualTo(10_000);
    }

    @Test
    void voisinsTableRonde() {
        assertThat(ForkRules.neighbours(0, 5)).containsExactly(0, 1);
        assertThat(ForkRules.neighbours(4, 5)).containsExactly(0, 4);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3, 5, 7, 10})
    void regleJetonsDeuxFourchettesDistinctesDontLaSienne(int n) {
        for (int i = 0; i < n; i++) {
            for (long h = 0; h < 200; h++) {
                List<Integer> f = ForkRules.tokenRule(i, h, n);
                assertThat(f).hasSize(2).doesNotHaveDuplicates().contains(i);
                assertThat(f).allMatch(x -> x >= 0 && x < n);
            }
        }
    }

    @Test
    void regleJetonsCouvreToutesLesFourchettes() {
        assertThat(java.util.stream.LongStream.range(0, 4)
                .mapToObj(h -> ForkRules.tokenRule(0, h, 5).get(1)).toList())
                .containsExactlyInAnyOrder(1, 2, 3, 4);
    }

    @Test
    void regleJetonsRefuseMoinsDeDeuxFourchettes() {
        assertThatThrownBy(() -> ForkRules.tokenRule(0, 1, 1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void evenementCopieDefensive() {
        PhilosopherEvent e = new PhilosopherEvent(1, EventType.EATING, 3, 0, 1, null, Mode.GATE, null, null);
        assertThat(e.forks()).isEmpty();
        assertThat(Mode.NAIVE.usesSupervisor()).isTrue();
        assertThat(Mode.TOKEN.usesSupervisor()).isFalse();
    }
}
