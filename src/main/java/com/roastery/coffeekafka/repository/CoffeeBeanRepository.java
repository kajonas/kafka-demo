package com.roastery.coffeekafka.repository;

import com.roastery.coffeekafka.domain.CoffeeBean;
import org.springframework.data.jpa.repository.JpaRepository;

/** Spring Data JPA repository for {@link CoffeeBean} stock. */
public interface CoffeeBeanRepository extends JpaRepository<CoffeeBean, String> {
}
