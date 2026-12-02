package fr.philo.philosopher.events;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
@ConditionalOnProperty(name = "philo.events", havingValue = "kafka")
public class KafkaTopicConfig {
    @Bean
    NewTopic philoEvents() {
        return TopicBuilder.name("philo-events").partitions(3).replicas(1).build();
    }
}
