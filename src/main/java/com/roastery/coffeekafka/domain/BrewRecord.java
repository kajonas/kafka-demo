package com.roastery.coffeekafka.domain;

import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

/**
 * A durable record of a single brew, written by the {@code bean-inventory-service}
 * consumer for every {@code BrewEvent} it reads from Kafka.
 *
 * <p><b>Why store the Kafka coordinates?</b> The {@link #kafkaPartition} and
 * {@link #kafkaOffset} columns make the study guide's core mental model visible
 * in plain SQL: an offset is simply "your position in a partition's log". After
 * running the demo you can {@code SELECT machine_id, kafka_partition, kafka_offset
 * FROM brew_record ORDER BY kafka_partition, kafka_offset} and literally see that
 * every brew from one machine landed on the same partition in increasing offset
 * order.</p>
 */
@Entity
@Table(name = "brew_record")
public class BrewRecord {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private String machineId;

    private String cafeId;

    private String drink;

    private String beanId;

    private int beanGrams;

    private int shots;

    private Instant brewedAt;

    private int kafkaPartition;

    private long kafkaOffset;

    protected BrewRecord() {
        // for JPA
    }

    public BrewRecord(String machineId, String cafeId, String drink, String beanId,
                      int beanGrams, int shots, Instant brewedAt,
                      int kafkaPartition, long kafkaOffset) {
        this.machineId = machineId;
        this.cafeId = cafeId;
        this.drink = drink;
        this.beanId = beanId;
        this.beanGrams = beanGrams;
        this.shots = shots;
        this.brewedAt = brewedAt;
        this.kafkaPartition = kafkaPartition;
        this.kafkaOffset = kafkaOffset;
    }

    public Long getId() {
        return id;
    }

    public String getMachineId() {
        return machineId;
    }

    public String getCafeId() {
        return cafeId;
    }

    public String getDrink() {
        return drink;
    }

    public String getBeanId() {
        return beanId;
    }

    public int getBeanGrams() {
        return beanGrams;
    }

    public int getShots() {
        return shots;
    }

    public Instant getBrewedAt() {
        return brewedAt;
    }

    public int getKafkaPartition() {
        return kafkaPartition;
    }

    public long getKafkaOffset() {
        return kafkaOffset;
    }
}
