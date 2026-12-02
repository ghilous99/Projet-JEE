package fr.philo.supervisor;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class SupervisorApplication {

    public static void main(String[] args) {
        SpringApplication.run(SupervisorApplication.class, args);
    }

    @Bean
    ForkTable forkTable(@Value("${supervisor.forks:5}") int forks,
                        @Value("${supervisor.critical-latency-ms:2}") long latency) {
        return new ForkTable(forks, latency);
    }
}
