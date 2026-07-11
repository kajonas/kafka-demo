package com.roastery.coffeekafka.producer;

import com.roastery.coffeekafka.config.KafkaTopicConfig;
import com.roastery.coffeekafka.event.BrewEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * Publishes {@link BrewEvent}s to the {@code brew-events} Kafka topic.
 *
 * <h2>What this class demonstrates</h2>
 * <ul>
 *   <li><b>Key-based partitioning.</b> Every record is sent with the
 *       {@code machineId} as its key. Kafka hashes the key to pick a partition,
 *       so <i>all</i> brews from a given machine consistently land on the same
 *       partition. That is what guarantees per-machine ordering even at high
 *       throughput &mdash; the study guide's "hash the key to route all messages
 *       for one entity to the same partition" point.</li>
 *   <li><b>Producer = JMS MessageProducer.</b> Conceptually this is the Kafka
 *       equivalent of a JMS {@code MessageProducer}; the difference is that the
 *       producer, not the broker, decides the partition.</li>
 *   <li><b>Fire-and-observe.</b> {@code KafkaTemplate.send} is asynchronous and
 *       returns a {@link CompletableFuture}; we attach a callback purely to log
 *       the partition and offset the broker assigned, making the offset model
 *       visible in the console.</li>
 * </ul>
 *
 * <h2>Where to put a breakpoint</h2>
 * Set a breakpoint on the {@code kafkaTemplate.send(...)} line in
 * {@link #publish(BrewEvent)} to inspect the key ({@code event.machineId()}) and
 * the JSON payload just before it is handed to Kafka.
 */
@Component
public class BrewEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(BrewEventPublisher.class);

    private final KafkaTemplate<String, BrewEvent> kafkaTemplate;

    public BrewEventPublisher(KafkaTemplate<String, BrewEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Publish a single brew event.
     *
     * @param event the brew that just happened
     * @return a future completed once the broker acknowledges the record; callers
     *         may ignore it (fire-and-forget) or chain on it for confirmation
     */
    public CompletableFuture<SendResult<String, BrewEvent>> publish(BrewEvent event) {
        // The machineId is the record KEY. This single choice is what pins every
        // brew from one machine to one partition, guaranteeing ordering.
        String key = event.machineId();

        log.info("Publishing brew: machine={} cafe={} drink={} beanGrams={}",
                key, event.cafeId(), event.drink(), event.beanGrams());

        CompletableFuture<SendResult<String, BrewEvent>> future =
                kafkaTemplate.send(KafkaTopicConfig.BREW_EVENTS_TOPIC, key, event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish brew for machine {}", key, ex);
            } else {
                var metadata = result.getRecordMetadata();
                // partition + offset = exactly where this record now lives in the log.
                log.info("Brew published: machine={} -> partition={} offset={}",
                        key, metadata.partition(), metadata.offset());
            }
        });

        return future;
    }
}
