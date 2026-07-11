package com.roastery.coffeekafka.domain;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

/**
 * A type of coffee bean held in stock. The {@code bean-inventory-service}
 * consumer decrements {@link #gramsInStock} every time a brew consuming this
 * bean is processed, so the DB reflects real consumption driven by Kafka events.
 */
@Entity
@Table(name = "coffee_bean")
public class CoffeeBean {

    @Id
    private String id;

    private String name;

    private String origin;

    private int gramsInStock;

    /**
     * Optimistic-locking version. Two inventory-service instances in the same
     * consumer group work on different partitions, but this guards against any
     * accidental concurrent stock update.
     */
    @Version
    private long version;

    protected CoffeeBean() {
        // for JPA
    }

    public CoffeeBean(String id, String name, String origin, int gramsInStock) {
        this.id = id;
        this.name = name;
        this.origin = origin;
        this.gramsInStock = gramsInStock;
    }

    /** Reduce stock by the given grams, never dropping below zero. */
    public void consume(int grams) {
        this.gramsInStock = Math.max(0, this.gramsInStock - grams);
    }

    public String getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public String getOrigin() {
        return origin;
    }

    public int getGramsInStock() {
        return gramsInStock;
    }
}
