package com.roastery.coffeekafka.web;

import com.roastery.coffeekafka.domain.CoffeeBean;
import com.roastery.coffeekafka.event.BrewEvent;
import com.roastery.coffeekafka.producer.BrewEventPublisher;
import com.roastery.coffeekafka.repository.BrewRecordRepository;
import com.roastery.coffeekafka.repository.CoffeeBeanRepository;
import com.roastery.coffeekafka.service.DashboardService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * REST surface for driving and observing the demo.
 *
 * <ul>
 *   <li>{@code POST /api/brews} &mdash; triggers {@link BrewEventPublisher} to emit
 *       a brew event onto Kafka. This is the easiest way to make both consumers
 *       fire (great spot to watch your breakpoints).</li>
 *   <li>{@code GET  /api/dashboard} &mdash; live, in-memory tallies from the
 *       {@code barista-dashboard} consumer group.</li>
 *   <li>{@code GET  /api/beans} &mdash; current bean stock, drawn down by the
 *       {@code bean-inventory-service} consumer group (reads PostgreSQL via JPA).</li>
 *   <li>{@code GET  /api/brews/count} &mdash; number of persisted brew records.</li>
 * </ul>
 */
@RestController
@RequestMapping("/api")
public class BrewController {

    private final BrewEventPublisher publisher;
    private final DashboardService dashboardService;
    private final CoffeeBeanRepository beanRepository;
    private final BrewRecordRepository brewRecordRepository;

    public BrewController(BrewEventPublisher publisher,
                          DashboardService dashboardService,
                          CoffeeBeanRepository beanRepository,
                          BrewRecordRepository brewRecordRepository) {
        this.publisher = publisher;
        this.dashboardService = dashboardService;
        this.beanRepository = beanRepository;
        this.brewRecordRepository = brewRecordRepository;
    }

    /** Emit a single brew event onto the {@code brew-events} topic. */
    @PostMapping("/brews")
    public ResponseEntity<Map<String, Object>> brew(@Valid @RequestBody BrewRequest request) {
        BrewEvent event = new BrewEvent(
                request.machineId(),
                request.cafeId(),
                request.drink(),
                request.beanId(),
                request.beanGrams(),
                request.shots(),
                Instant.now());

        publisher.publish(event);

        return ResponseEntity.accepted().body(Map.of(
                "status", "published",
                "topic", "brew-events",
                "key", event.machineId(),
                "event", event));
    }

    /** Live in-memory dashboard maintained by the barista-dashboard group. */
    @GetMapping("/dashboard")
    public Map<String, Object> dashboard() {
        return Map.of(
                "totalBrews", dashboardService.totalBrews(),
                "brewsByCafe", dashboardService.brewsByCafe(),
                "brewsByDrink", dashboardService.brewsByDrink());
    }

    /** Bean stock persisted in PostgreSQL, drawn down by the inventory group. */
    @GetMapping("/beans")
    public List<CoffeeBean> beans() {
        return beanRepository.findAll();
    }

    /** Number of brew records persisted by the inventory group. */
    @GetMapping("/brews/count")
    public Map<String, Long> brewCount() {
        return Map.of("persistedBrews", brewRecordRepository.count());
    }
}
