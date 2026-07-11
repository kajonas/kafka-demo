package com.roastery.coffeekafka.repository;

import com.roastery.coffeekafka.domain.EspressoMachine;
import org.springframework.data.jpa.repository.JpaRepository;

/** Spring Data JPA repository for {@link EspressoMachine} reference data. */
public interface EspressoMachineRepository extends JpaRepository<EspressoMachine, String> {
}
