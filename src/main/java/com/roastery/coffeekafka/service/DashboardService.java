package com.roastery.coffeekafka.service;

import com.roastery.coffeekafka.event.BrewEvent;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * Holds the live, in-memory statistics maintained by the {@code barista-dashboard}
 * consumer group. This is deliberately <b>not</b> backed by the database: it
 * represents an independent consumer that keeps only ephemeral state, showing
 * that two consumer groups can process the same topic for completely different
 * purposes.
 */
@Service
public class DashboardService {

    private final Map<String, LongAdder> brewsByCafe = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> brewsByDrink = new ConcurrentHashMap<>();
    private final LongAdder totalBrews = new LongAdder();

    /** Fold one brew into the running tallies. */
    public void record(BrewEvent event) {
        totalBrews.increment();
        brewsByCafe.computeIfAbsent(event.cafeId(), k -> new LongAdder()).increment();
        brewsByDrink.computeIfAbsent(event.drink(), k -> new LongAdder()).increment();
    }

    public long totalBrews() {
        return totalBrews.sum();
    }

    public Map<String, Long> brewsByCafe() {
        return snapshot(brewsByCafe);
    }

    public Map<String, Long> brewsByDrink() {
        return snapshot(brewsByDrink);
    }

    private Map<String, Long> snapshot(Map<String, LongAdder> source) {
        Map<String, Long> copy = new ConcurrentHashMap<>();
        source.forEach((k, v) -> copy.put(k, v.sum()));
        return copy;
    }
}
