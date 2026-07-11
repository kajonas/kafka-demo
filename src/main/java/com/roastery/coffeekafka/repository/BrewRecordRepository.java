package com.roastery.coffeekafka.repository;

import com.roastery.coffeekafka.domain.BrewRecord;
import org.springframework.data.jpa.repository.JpaRepository;

/** Spring Data JPA repository for durable {@link BrewRecord} rows. */
public interface BrewRecordRepository extends JpaRepository<BrewRecord, Long> {

    /** Count of brews persisted for a given machine — handy in the README demo. */
    long countByMachineId(String machineId);
}
