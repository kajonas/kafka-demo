package com.roastery.coffeekafka.service;

import com.roastery.coffeekafka.domain.Cafe;
import com.roastery.coffeekafka.domain.CoffeeBean;
import com.roastery.coffeekafka.domain.EspressoMachine;
import com.roastery.coffeekafka.repository.CafeRepository;
import com.roastery.coffeekafka.repository.CoffeeBeanRepository;
import com.roastery.coffeekafka.repository.EspressoMachineRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.util.List;

/**
 * Seeds reference data (cafés, espresso machines, coffee beans) on startup.
 *
 * <p>Because the app runs with {@code ddl-auto=create-drop}, Hibernate rebuilds
 * the schema on every boot; seeding here (rather than in an init SQL script)
 * ensures the reference rows exist after that rebuild. Brew history in
 * {@code brew_record} is intentionally <i>not</i> seeded &mdash; it accumulates
 * from real Kafka events you trigger.</p>
 */
@Component
public class DataSeeder implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(DataSeeder.class);

    private final CafeRepository cafeRepository;
    private final EspressoMachineRepository machineRepository;
    private final CoffeeBeanRepository beanRepository;

    public DataSeeder(CafeRepository cafeRepository,
                      EspressoMachineRepository machineRepository,
                      CoffeeBeanRepository beanRepository) {
        this.cafeRepository = cafeRepository;
        this.machineRepository = machineRepository;
        this.beanRepository = beanRepository;
    }

    @Override
    public void run(String... args) {
        if (cafeRepository.count() > 0) {
            return; // already seeded
        }

        cafeRepository.saveAll(List.of(
                new Cafe("cafe-uptown", "Uptown Roastery", "Portland"),
                new Cafe("cafe-harbor", "Harbor Beans", "Seattle"),
                new Cafe("cafe-central", "Central Perk Co.", "Denver")
        ));

        machineRepository.saveAll(List.of(
                new EspressoMachine("machine-201", "cafe-uptown", "La Marzocco Linea", LocalDate.of(2021, 3, 15)),
                new EspressoMachine("machine-202", "cafe-uptown", "Rocket Appartamento", LocalDate.of(2022, 7, 1)),
                new EspressoMachine("machine-301", "cafe-harbor", "La Marzocco GB5", LocalDate.of(2020, 11, 20)),
                new EspressoMachine("machine-401", "cafe-central", "Slayer Espresso", LocalDate.of(2023, 1, 9))
        ));

        beanRepository.saveAll(List.of(
                new CoffeeBean("bean-ethiopia", "Yirgacheffe", "Ethiopia", 5000),
                new CoffeeBean("bean-colombia", "Huila Supremo", "Colombia", 5000),
                new CoffeeBean("bean-sumatra", "Mandheling", "Sumatra", 5000)
        ));

        log.info("Seeded {} cafes, {} machines, {} beans",
                cafeRepository.count(), machineRepository.count(), beanRepository.count());
    }
}
