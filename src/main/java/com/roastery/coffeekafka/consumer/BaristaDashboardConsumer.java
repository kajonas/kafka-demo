package com.roastery.coffeekafka.consumer;

import com.roastery.coffeekafka.event.BrewEvent;
import com.roastery.coffeekafka.service.DashboardService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumer group <b>{@code barista-dashboard}</b>.
 *
 * <h2>Role</h2>
 * A second, completely independent consumer group that reads the very same
 * {@code brew-events} topic to maintain live, in-memory counters via
 * {@link DashboardService}. It never touches the database.
 *
 * <h2>What this class demonstrates</h2>
 * <ul>
 *   <li><b>Independent consumption across groups.</b> This is the study guide's
 *       {@code billing-service} vs {@code notify-service} example made concrete:
 *       {@code barista-dashboard} and {@code bean-inventory-service} each get
 *       their <i>own full copy</i> of every brew and track their own offsets.
 *       Neither affects the other's progress, and because Kafka retains records
 *       after consumption both groups can read the same history.</li>
 *   <li><b>Different processing, same stream.</b> Same topic, entirely different
 *       purpose (ephemeral aggregation vs durable persistence).</li>
 * </ul>
 *
 * <h2>Where to put a breakpoint</h2>
 * Put a breakpoint on the first line of {@link #onBrewEvent(ConsumerRecord)}.
 * When you publish a single brew you will hit both this breakpoint <i>and</i> the
 * one in {@link BeanInventoryConsumer} &mdash; two groups, two independent reads
 * of the same record, each with its own offset.
 */
@Component
public class BaristaDashboardConsumer {

    private static final Logger log = LoggerFactory.getLogger(BaristaDashboardConsumer.class);

    static final String GROUP_ID = "barista-dashboard";

    private final DashboardService dashboardService;

    public BaristaDashboardConsumer(DashboardService dashboardService) {
        this.dashboardService = dashboardService;
    }

    /**
     * Fold one brew into the live dashboard tallies.
     *
     * @param record the raw Kafka record; value = {@link BrewEvent}
     */
    @KafkaListener(topics = "brew-events", groupId = GROUP_ID)
    public void onBrewEvent(ConsumerRecord<String, BrewEvent> record) {
        BrewEvent event = record.value();

        log.info("[dashboard] partition={} offset={} cafe={} drink={}",
                record.partition(), record.offset(), event.cafeId(), event.drink());

        dashboardService.record(event);
    }
}
