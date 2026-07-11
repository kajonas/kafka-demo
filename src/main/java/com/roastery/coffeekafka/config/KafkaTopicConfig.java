package com.roastery.coffeekafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declares the Kafka topics used by the demo. Spring Boot's {@code KafkaAdmin}
 * automatically creates any {@link NewTopic} bean on startup (against a running
 * broker), so no manual {@code kafka-topics.sh --create} is required.
 */
@Configuration
public class KafkaTopicConfig {

    /** Single topic all brews flow through. */
    public static final String BREW_EVENTS_TOPIC = "brew-events";

    /**
     * The {@code brew-events} topic with <b>3 partitions</b>. Partitions are the
     * unit of parallelism and ordering in Kafka:
     * <ul>
     *   <li>Records are distributed across partitions by hashing the key
     *       (the {@code machineId}), so each machine's brews always land on the
     *       same partition and stay ordered.</li>
     *   <li>Within a consumer group, each partition is handled by exactly one
     *       consumer instance &mdash; so up to 3 {@code bean-inventory-service}
     *       instances can process this topic in parallel (a 4th would sit idle).</li>
     * </ul>
     * Replication factor is 1 because the demo runs a single broker.
     */
    @Bean
    public NewTopic brewEventsTopic() {
        return TopicBuilder.name(BREW_EVENTS_TOPIC)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
