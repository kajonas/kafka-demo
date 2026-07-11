package com.roastery.coffeekafka.domain;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.LocalDate;

/**
 * A physical espresso machine installed at a {@link Cafe}. Reference data.
 *
 * <p>The machine's {@code id} is used as the Kafka record <b>key</b> for every
 * {@code BrewEvent} it emits. Because Kafka routes all records with the same key
 * to the same partition, this guarantees that brews from a single machine are
 * processed in the exact order they happened.</p>
 */
@Entity
@Table(name = "espresso_machine")
public class EspressoMachine {

    @Id
    private String id;

    private String cafeId;

    private String model;

    private LocalDate installedOn;

    protected EspressoMachine() {
        // for JPA
    }

    public EspressoMachine(String id, String cafeId, String model, LocalDate installedOn) {
        this.id = id;
        this.cafeId = cafeId;
        this.model = model;
        this.installedOn = installedOn;
    }

    public String getId() {
        return id;
    }

    public String getCafeId() {
        return cafeId;
    }

    public String getModel() {
        return model;
    }

    public LocalDate getInstalledOn() {
        return installedOn;
    }
}
