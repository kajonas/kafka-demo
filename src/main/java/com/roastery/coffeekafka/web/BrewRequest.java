package com.roastery.coffeekafka.web;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

/**
 * Request body for {@code POST /api/brews}. Mirrors {@code BrewEvent} but without
 * the timestamp, which the server stamps at receive time.
 *
 * <p>Example:</p>
 * <pre>{@code
 * {
 *   "machineId": "machine-201",
 *   "cafeId": "cafe-uptown",
 *   "drink": "FLAT_WHITE",
 *   "beanId": "bean-ethiopia",
 *   "beanGrams": 18,
 *   "shots": 2
 * }
 * }</pre>
 */
public record BrewRequest(
        @NotBlank String machineId,
        @NotBlank String cafeId,
        @NotBlank String drink,
        @NotBlank String beanId,
        @Min(1) int beanGrams,
        @Min(1) int shots
) {
}
