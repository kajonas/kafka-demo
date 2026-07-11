package com.roastery.coffeekafka;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point for the Coffee Roastery Kafka demo.
 *
 * <p>The demo models a small chain of cafés whose espresso machines emit a
 * {@code BrewEvent} every time a drink is pulled. Those events flow through a
 * single partitioned Kafka topic ({@code brew-events}) and are consumed
 * independently by two consumer groups:</p>
 *
 * <ul>
 *   <li>{@code bean-inventory-service} &mdash; persists every brew to PostgreSQL
 *       and decrements bean stock (durable, DB-backed consumer).</li>
 *   <li>{@code barista-dashboard} &mdash; keeps a live in-memory tally of brews
 *       (independent, ephemeral consumer that gets its own full copy).</li>
 * </ul>
 */
@SpringBootApplication
public class KafkaDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaDemoApplication.class, args);
    }
}
