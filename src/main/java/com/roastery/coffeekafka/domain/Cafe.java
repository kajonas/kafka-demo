package com.roastery.coffeekafka.domain;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/**
 * A café location in the roastery chain. Reference data seeded at startup.
 */
@Entity
@Table(name = "cafe")
public class Cafe {

    @Id
    private String id;

    private String name;

    private String city;

    protected Cafe() {
        // for JPA
    }

    public Cafe(String id, String name, String city) {
        this.id = id;
        this.name = name;
        this.city = city;
    }

    public String getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public String getCity() {
        return city;
    }
}
