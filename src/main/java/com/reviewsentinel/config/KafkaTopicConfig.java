package com.reviewsentinel.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares Kafka topics so Spring Boot auto-creates them on startup
 * (requires the broker to be reachable). In tests, Testcontainers
 * starts the broker first, so topics are created before any message
 * is sent.
 */
@Configuration
public class KafkaTopicConfig {

    @Value("${spring.kafka.topics.raw-reviews}")
    private String rawReviewsTopic;

    @Value("${spring.kafka.topics.dlq}")
    private String dlqTopic;

    @Bean
    public NewTopic rawReviewsTopic() {
        return TopicBuilder.name(rawReviewsTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic dlqTopic() {
        return TopicBuilder.name(dlqTopic)
                .partitions(1)
                .replicas(1)
                .build();
    }
}
