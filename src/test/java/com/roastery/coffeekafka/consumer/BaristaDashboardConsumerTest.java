package com.roastery.coffeekafka.consumer;

import com.roastery.coffeekafka.event.BrewEvent;
import com.roastery.coffeekafka.service.DashboardService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit test for {@link BaristaDashboardConsumer}. Uses a real
 * {@link DashboardService} (a simple in-memory aggregator) and verifies the
 * consumer folds records into the live tallies. Demonstrates the ephemeral,
 * independent second consumer group.
 */
class BaristaDashboardConsumerTest {

    private DashboardService dashboardService;
    private BaristaDashboardConsumer consumer;

    @BeforeEach
    void setUp() {
        dashboardService = new DashboardService();
        consumer = new BaristaDashboardConsumer(dashboardService);
    }

    @Test
    void aggregatesBrewsByCafeAndDrink() {
        consumer.onBrewEvent(record(brew("machine-201", "cafe-uptown", "LATTE")));
        consumer.onBrewEvent(record(brew("machine-202", "cafe-uptown", "ESPRESSO")));
        consumer.onBrewEvent(record(brew("machine-301", "cafe-harbor", "LATTE")));

        assertThat(dashboardService.totalBrews()).isEqualTo(3);
        assertThat(dashboardService.brewsByCafe())
                .containsEntry("cafe-uptown", 2L)
                .containsEntry("cafe-harbor", 1L);
        assertThat(dashboardService.brewsByDrink())
                .containsEntry("LATTE", 2L)
                .containsEntry("ESPRESSO", 1L);
    }

    private static BrewEvent brew(String machineId, String cafeId, String drink) {
        return new BrewEvent(machineId, cafeId, drink, "bean-ethiopia", 18, 2, Instant.now());
    }

    private static ConsumerRecord<String, BrewEvent> record(BrewEvent event) {
        return new ConsumerRecord<>("brew-events", 0, 0L, event.machineId(), event);
    }
}
