package com.roastery.coffeekafka.repository;

import com.roastery.coffeekafka.domain.Cafe;
import org.springframework.data.jpa.repository.JpaRepository;

/** Spring Data JPA repository for {@link Cafe} reference data. */
public interface CafeRepository extends JpaRepository<Cafe, String> {
}
