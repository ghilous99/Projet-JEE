package fr.philo.monitor;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
@org.springframework.scheduling.annotation.EnableScheduling
public class MonitorApplication {
    public static void main(String[] args) {
        SpringApplication.run(MonitorApplication.class, args);
    }

    @Bean
    EventStore eventStore(@Value("${monitor.max-events:50000}") int maxEvents,
                          @Value("${monitor.deadlock-ms:5000}") long deadlockMs,
                          @Value("${monitor.starvation-ms:15000}") long starvationMs,
                          MeterRegistry metrics, SupervisorProbe supervisor) {
        EventStore store = new EventStore(maxEvents, deadlockMs, starvationMs, System::currentTimeMillis);
        store.setSupervisorViolations(supervisor::violations);
        metrics.gauge("philo.meals.observed", store, EventStore::totalMeals);
        metrics.gauge("philo.violations", store, s -> s.effectiveViolations().getKey());
        metrics.gauge("philo.fairness.jain", store, EventStore::jain);
        metrics.gauge("philo.deadlock.suspected", store, s -> Boolean.TRUE.equals(
                ((java.util.Map<?, ?>) s.state().get("stats")).get("deadlockSuspected")) ? 1 : 0);
        return store;
    }
}
