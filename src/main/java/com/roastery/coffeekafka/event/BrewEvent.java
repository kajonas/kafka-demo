package com.roastery.coffeekafka.event;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

import java.time.Instant;

/**
 * The message payload published to the {@code brew-events} topic every time an
 * espresso machine pulls a drink. This is the Kafka <b>record value</b>; it is
 * serialized to/from JSON by Spring Kafka's {@code JsonSerializer} /
 * {@code JsonDeserializer}.
 *
 * <p>The record <b>key</b> is not part of this payload &mdash; the producer uses
 * {@link #machineId()} as the key so that all brews from one machine are routed
 * to the same partition and stay strictly ordered.</p>
 *
 * <p>Example JSON on the wire:</p>
 * <pre>{@code
 * {
 *   "machineId": "machine-201",
 *   "cafeId": "cafe-uptown",
 *   "drink": "FLAT_WHITE",
 *   "beanId": "bean-ethiopia",
 *   "beanGrams": 18,
 *   "shots": 2,
 *   "brewedAt": "2026-07-10T18:30:00Z"
 * }
 * }</pre>
 *
 * @param machineId the espresso machine that pulled the shot (also the Kafka key)
 * @param cafeId    the café the machine belongs to
 * @param drink     the drink pulled (e.g. ESPRESSO, LATTE, FLAT_WHITE)
 * @param beanId    the coffee bean consumed
 * @param beanGrams grams of coffee used for this brew
 * @param shots     number of espresso shots
 * @param brewedAt  when the brew happened (UTC)
 */
public record BrewEvent(
        @NotBlank String machineId,
        @NotBlank String cafeId,
        @NotBlank String drink,
        @NotBlank String beanId,
        @Min(1) int beanGrams,
        @Min(1) int shots,
        Instant brewedAt
) {
}
