package com.roastery.coffeekafka.integration;

import com.roastery.coffeekafka.event.BrewEvent;
import com.roastery.coffeekafka.producer.BrewEventPublisher;
import com.roastery.coffeekafka.repository.BrewRecordRepository;
import com.roastery.coffeekafka.repository.CoffeeBeanRepository;
import com.roastery.coffeekafka.service.DashboardService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * End-to-end integration test using an in-process {@code @EmbeddedKafka} broker
 * (no Docker required) and an H2 database.
 *
 * <p>It proves the study guide's central point: a single published brew is read
 * <b>independently by both consumer groups</b>:</p>
 * <ul>
 *   <li>{@code bean-inventory-service} persists a {@link com.roastery.coffeekafka.domain.BrewRecord}
 *       and decrements bean stock, and</li>
 *   <li>{@code barista-dashboard} increments its in-memory tally,</li>
 * </ul>
 * from the same record on the same topic.
 */
@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = "brew-events")
class BrewEventsIntegrationTest {

    @Autowired
    private BrewEventPublisher publisher;

    @Autowired
    private BrewRecordRepository brewRecordRepository;

    @Autowired
    private CoffeeBeanRepository coffeeBeanRepository;

    @Autowired
    private DashboardService dashboardService;

    @Test
    void singleBrewIsConsumedIndependentlyByBothGroups() {
        int startingStock = coffeeBeanRepository.findById("bean-ethiopia").orElseThrow().getGramsInStock();

        BrewEvent event = new BrewEvent("machine-201", "cafe-uptown", "FLAT_WHITE",
                "bean-ethiopia", 18, 2, Instant.now());
        publisher.publish(event);

        // bean-inventory-service group: persisted + stock drawn down.
        await().atMost(20, SECONDS).untilAsserted(() -> {
            assertThat(brewRecordRepository.countByMachineId("machine-201")).isEqualTo(1);
            assertThat(coffeeBeanRepository.findById("bean-ethiopia").orElseThrow().getGramsInStock())
                    .isEqualTo(startingStock - 18);
        });

        // barista-dashboard group: independent in-memory tally of the same record.
        await().atMost(20, SECONDS).untilAsserted(() -> {
            assertThat(dashboardService.totalBrews()).isEqualTo(1);
            assertThat(dashboardService.brewsByCafe()).containsEntry("cafe-uptown", 1L);
        });
    }
}
