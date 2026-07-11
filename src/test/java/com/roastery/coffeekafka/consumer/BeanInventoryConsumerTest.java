package com.roastery.coffeekafka.consumer;

import com.roastery.coffeekafka.domain.BrewRecord;
import com.roastery.coffeekafka.domain.CoffeeBean;
import com.roastery.coffeekafka.event.BrewEvent;
import com.roastery.coffeekafka.repository.BrewRecordRepository;
import com.roastery.coffeekafka.repository.CoffeeBeanRepository;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit test (JUnit 5 + Mockito) for {@link BeanInventoryConsumer}.
 *
 * <p>Verifies the durable consumer (1) persists a {@link BrewRecord} carrying the
 * Kafka partition/offset and (2) decrements bean stock by the grams used.
 * Repositories are Mockito mocks, so no database is required.</p>
 */
@ExtendWith(MockitoExtension.class)
class BeanInventoryConsumerTest {

    @Mock
    private BrewRecordRepository brewRecordRepository;

    @Mock
    private CoffeeBeanRepository coffeeBeanRepository;

    @InjectMocks
    private BeanInventoryConsumer consumer;

    @Test
    void persistsBrewWithKafkaCoordinatesAndDrawsDownStock() {
        BrewEvent event = new BrewEvent("machine-201", "cafe-uptown", "FLAT_WHITE",
                "bean-ethiopia", 18, 2, Instant.parse("2026-07-10T18:30:00Z"));
        // partition 2, offset 47 — the study guide's "I've read up to record #47 in partition 2".
        ConsumerRecord<String, BrewEvent> record =
                new ConsumerRecord<>("brew-events", 2, 47L, event.machineId(), event);

        CoffeeBean bean = new CoffeeBean("bean-ethiopia", "Yirgacheffe", "Ethiopia", 5000);
        when(coffeeBeanRepository.findById("bean-ethiopia")).thenReturn(Optional.of(bean));

        consumer.onBrewEvent(record);

        ArgumentCaptor<BrewRecord> brewCaptor = ArgumentCaptor.forClass(BrewRecord.class);
        verify(brewRecordRepository).save(brewCaptor.capture());
        BrewRecord saved = brewCaptor.getValue();
        assertThat(saved.getMachineId()).isEqualTo("machine-201");
        assertThat(saved.getKafkaPartition()).isEqualTo(2);
        assertThat(saved.getKafkaOffset()).isEqualTo(47L);
        assertThat(saved.getBeanGrams()).isEqualTo(18);

        verify(coffeeBeanRepository).save(bean);
        assertThat(bean.getGramsInStock()).isEqualTo(5000 - 18);
    }
}
