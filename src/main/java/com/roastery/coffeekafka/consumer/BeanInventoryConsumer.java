package com.roastery.coffeekafka.consumer;

import com.roastery.coffeekafka.domain.BrewRecord;
import com.roastery.coffeekafka.domain.CoffeeBean;
import com.roastery.coffeekafka.event.BrewEvent;
import com.roastery.coffeekafka.repository.BrewRecordRepository;
import com.roastery.coffeekafka.repository.CoffeeBeanRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Consumer group <b>{@code bean-inventory-service}</b>.
 *
 * <h2>Role</h2>
 * The durable, database-backed consumer. For every brew it:
 * <ol>
 *   <li>persists a {@link BrewRecord} row (including the Kafka partition/offset), and</li>
 *   <li>decrements the {@link CoffeeBean} stock by the grams used.</li>
 * </ol>
 *
 * <h2>What this class demonstrates</h2>
 * <ul>
 *   <li><b>Consumer group = durable subscription.</b> The {@code groupId}
 *       {@code bean-inventory-service} is this service's durable subscription
 *       identity; Kafka tracks this group's offset independently of every other
 *       group.</li>
 *   <li><b>Horizontal scaling.</b> Run several instances of this app with the
 *       same {@code groupId} and Kafka splits the 3 partitions between them &mdash;
 *       no code changes, no double processing.</li>
 *   <li><b>At-least-once delivery.</b> With Spring's default offset handling the
 *       offset is committed after this method returns normally. If the process
 *       crashes mid-method the record is re-delivered on restart, so persistence
 *       here should be idempotent-friendly (the demo keeps it simple).</li>
 *   <li><b>The offset model.</b> We read {@code record.partition()} and
 *       {@code record.offset()} straight off the {@link ConsumerRecord} and store
 *       them, so the log position is queryable in PostgreSQL.</li>
 * </ul>
 *
 * <h2>Where to put a breakpoint</h2>
 * Put a breakpoint on the first line of {@link #onBrewEvent(ConsumerRecord)} to
 * inspect {@code record.key()} (the machineId), {@code record.partition()},
 * {@code record.offset()} and the deserialized {@code record.value()}. Send
 * several brews with the <i>same</i> machineId to watch them arrive on one
 * partition with strictly increasing offsets; vary the machineId to watch them
 * spread across partitions.
 */
@Component
public class BeanInventoryConsumer {

    private static final Logger log = LoggerFactory.getLogger(BeanInventoryConsumer.class);

    static final String GROUP_ID = "bean-inventory-service";

    private final BrewRecordRepository brewRecordRepository;
    private final CoffeeBeanRepository coffeeBeanRepository;

    public BeanInventoryConsumer(BrewRecordRepository brewRecordRepository,
                                 CoffeeBeanRepository coffeeBeanRepository) {
        this.brewRecordRepository = brewRecordRepository;
        this.coffeeBeanRepository = coffeeBeanRepository;
    }

    /**
     * Handle one brew event: persist it and draw down bean stock.
     *
     * <p>We take the whole {@link ConsumerRecord} (rather than just the value) so
     * we have access to the partition and offset metadata that make the log
     * position visible in the database.</p>
     *
     * @param record the raw Kafka record; key = machineId, value = {@link BrewEvent}
     */
    @KafkaListener(topics = "brew-events", groupId = GROUP_ID)
    @Transactional
    public void onBrewEvent(ConsumerRecord<String, BrewEvent> record) {
        BrewEvent event = record.value();

        log.info("[inventory] partition={} offset={} key={} drink={} beanGrams={}",
                record.partition(), record.offset(), record.key(),
                event.drink(), event.beanGrams());

        BrewRecord brew = new BrewRecord(
                event.machineId(),
                event.cafeId(),
                event.drink(),
                event.beanId(),
                event.beanGrams(),
                event.shots(),
                event.brewedAt(),
                record.partition(),
                record.offset());
        brewRecordRepository.save(brew);

        // Draw down stock for the bean this brew consumed.
        coffeeBeanRepository.findById(event.beanId()).ifPresentOrElse(bean -> {
            bean.consume(event.beanGrams());
            coffeeBeanRepository.save(bean);
            log.info("[inventory] {} stock now {}g", bean.getId(), bean.getGramsInStock());
        }, () -> log.warn("[inventory] unknown bean {} — stock not adjusted", event.beanId()));
    }
}
