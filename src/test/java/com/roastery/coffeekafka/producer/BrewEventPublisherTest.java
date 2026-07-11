package com.roastery.coffeekafka.producer;

import com.roastery.coffeekafka.config.KafkaTopicConfig;
import com.roastery.coffeekafka.event.BrewEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit test (JUnit 5 + Mockito) for {@link BrewEventPublisher}.
 *
 * <p>Verifies the single most important behaviour of the producer: it publishes
 * to the {@code brew-events} topic using the {@code machineId} as the record key,
 * which is what guarantees per-machine ordering via key-based partitioning.</p>
 */
@ExtendWith(MockitoExtension.class)
class BrewEventPublisherTest {

    @Mock
    private KafkaTemplate<String, BrewEvent> kafkaTemplate;

    @InjectMocks
    private BrewEventPublisher publisher;

    @Captor
    private ArgumentCaptor<String> keyCaptor;

    @Captor
    private ArgumentCaptor<BrewEvent> valueCaptor;

    @Test
    void publishesToBrewEventsTopicKeyedByMachineId() {
        BrewEvent event = new BrewEvent("machine-201", "cafe-uptown", "FLAT_WHITE",
                "bean-ethiopia", 18, 2, Instant.parse("2026-07-10T18:30:00Z"));

        when(kafkaTemplate.send(eq(KafkaTopicConfig.BREW_EVENTS_TOPIC), keyCaptor.capture(), valueCaptor.capture()))
                .thenReturn(CompletableFuture.completedFuture((SendResult<String, BrewEvent>) null));

        publisher.publish(event);

        verify(kafkaTemplate).send(eq(KafkaTopicConfig.BREW_EVENTS_TOPIC), eq("machine-201"), eq(event));
        assertThat(keyCaptor.getValue())
                .as("record key must be the machineId for per-machine ordering")
                .isEqualTo("machine-201");
        assertThat(valueCaptor.getValue()).isEqualTo(event);
    }
}
