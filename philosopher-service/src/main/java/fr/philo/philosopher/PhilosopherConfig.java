package fr.philo.philosopher;

import fr.philo.common.LamportClock;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class PhilosopherConfig {
    @Bean
    LamportClock lamportClock() {
        return new LamportClock();
    }
}
