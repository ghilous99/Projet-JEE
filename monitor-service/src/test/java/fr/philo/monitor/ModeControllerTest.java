package fr.philo.monitor;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ModeControllerTest {
    @Test
    void latenceCritiqueSelonModeEtScenario() {
        assertThat(ModeController.criticalLatency("PAIR_NOLOCK", "defavorable")).isEqualTo(20);
        assertThat(ModeController.criticalLatency("PAIR_LOCK", "defavorable")).isEqualTo(20);
        assertThat(ModeController.criticalLatency("NAIVE", "defavorable")).isZero();
        assertThat(ModeController.criticalLatency("NAIVE", "normal")).isEqualTo(2);
    }
}
