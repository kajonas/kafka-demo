# ☕ Coffee Roastery — Kafka Demo

A small, heavily‑commented Spring Boot project that demonstrates the core Apache Kafka
concepts from *Kafka Focused Study Guide.docx* using a **coffee roastery** theme.

> **The story:** Espresso machines across a chain of cafés emit a **brew event** every time a
> drink is pulled. Those events flow through one partitioned Kafka topic and are consumed
> **independently by two consumer groups** — one that persists to PostgreSQL and draws down
> bean stock, and one that keeps a live in‑memory dashboard.

- **Java 21**, **Spring Boot 3.2.5** (Spring Framework 6.1), **Maven**
- **Spring Kafka** producer + two `@KafkaListener` consumer groups
- **Spring Data JPA** → **PostgreSQL**
- **JUnit 5 + Mockito** unit tests and a **`@EmbeddedKafka`** integration test

---

## 1. Theme → Kafka concept mapping

| Kafka concept | In this demo |
|---|---|
| Topic | `brew-events` (3 partitions) |
| Record **key** | `machineId` — pins each machine's brews to one partition (ordering) |
| Record **value** | `BrewEvent` (JSON) |
| Producer | `BrewEventPublisher` — an espresso machine emitting a brew |
| Consumer group A | `bean-inventory-service` → `BeanInventoryConsumer` (persists to Postgres, decrements stock) |
| Consumer group B | `barista-dashboard` → `BaristaDashboardConsumer` (in‑memory live stats) |

### How each study‑guide idea is shown

| Study‑guide concept | Where to see it |
|---|---|
| **Messages aren't deleted on consume** | Both groups read *the same* records; run the app twice and a fresh group replays history (`auto-offset-reset: earliest`). |
| **Offset = your position in the log** | `BrewRecord` stores `kafka_partition` + `kafka_offset`; query them in Postgres. |
| **Key‑based partitioning / per‑entity ordering** | `BrewEventPublisher` sends with `machineId` as the key. |
| **Partitions scale consumers** | `brew-events` has 3 partitions; run 2–3 app instances with the same group to split them. |
| **Two independent consumer groups** | `bean-inventory-service` vs `barista-dashboard` — the guide's `billing` vs `notify`. |
| **Consumer group = durable subscription** | Each `@KafkaListener` declares its own `groupId`. |
| **Rebalancing** | Start/stop a second instance and watch partitions reassign (see §6). |
| **At‑least‑once delivery** | Default offset commit after listener returns; documented on `BeanInventoryConsumer`. |
| **Consumer‑group lag** | `kafka-consumer-groups.sh --describe --group ...` (see §6). |
| **JSON serialization** | `JsonSerializer` / `JsonDeserializer` configured in `application.yml`. |

---

## 2. What you need installed

| Tool | Why | Notes |
|---|---|---|
| **JDK 21** | Build & run | Point IntelliJ's Project SDK at a JDK 21. |
| **Docker Desktop** | Runs Kafka + PostgreSQL locally | The only thing needed for a full manual run. |
| **Maven** | Build | Use the included wrapper (`mvnw` / `mvnw.cmd`) or IntelliJ's bundled Maven. |

> **Automated tests need nothing external** — they use an in‑process `@EmbeddedKafka` broker
> and an in‑memory H2 database. Docker is only required for the manual end‑to‑end run.

---

## 3. Start the infrastructure (Kafka + PostgreSQL)

```bash
docker compose up -d
```

This starts:

- **Kafka** (KRaft mode, single broker) on `localhost:9092`
- **PostgreSQL 16** on `localhost:5433`, database **`brew_db`**, user **`kafka_user`** / **`kafka_pass`**

Check they're healthy:

```bash
docker compose ps
```

> **Database creation & schema:** the `brew_db` database and `kafka_user` role are created by the
> Postgres container from `docker-compose.yml`; `docker/postgres-init/01-init.sql` grants schema
> ownership. The **tables** are created by Hibernate on startup (`ddl-auto=create-drop`), and the
> **reference data** (cafés, machines, beans) is populated by `DataSeeder` each time the app boots.

---

## 4. Run the app

```bash
./mvnw spring-boot:run
```

(Windows: `mvnw.cmd spring-boot:run`.) The app starts on `http://localhost:8080`, creates the
`brew-events` topic (3 partitions), seeds reference data, and starts both consumer groups.

---

## 5. Trigger a brew (fire `BrewEventPublisher`)

Sending an event makes the producer publish to Kafka; **both** consumer groups then process it.

### Option A — `curl`

```bash
curl -i -X POST http://localhost:8080/api/brews \
  -H "Content-Type: application/json" \
  -d '{
        "machineId": "machine-201",
        "cafeId": "cafe-uptown",
        "drink": "FLAT_WHITE",
        "beanId": "bean-ethiopia",
        "beanGrams": 18,
        "shots": 2
      }'
```

**Sample JSON payload** (request body = the brew; the server stamps `brewedAt`). The record that
lands on Kafka looks like:

```json
{
  "machineId": "machine-201",
  "cafeId": "cafe-uptown",
  "drink": "FLAT_WHITE",
  "beanId": "bean-ethiopia",
  "beanGrams": 18,
  "shots": 2,
  "brewedAt": "2026-07-10T18:30:00Z"
}
```

### Option B — IntelliJ HTTP client

Open **`requests.http`** and click the green ▶ gutter icon next to any request. It includes ready
brews plus the read endpoints below.

### Observe the results

```bash
curl http://localhost:8080/api/dashboard     # live tallies (barista-dashboard group)
curl http://localhost:8080/api/beans         # bean stock in Postgres (inventory group)
curl http://localhost:8080/api/brews/count   # persisted brew count
```

Send several brews with the **same** `machineId` to watch them stay ordered on one partition,
then vary the `machineId` to watch them spread across partitions.

---

## 6. Debugging tips — where to put breakpoints

To *watch* the produce → consume flow in IntelliJ, set breakpoints here:

| Class / method | Line to break on | What you'll observe |
|---|---|---|
| `BrewEventPublisher#publish` | the `kafkaTemplate.send(...)` line | the record **key** (`machineId`) and JSON payload just before it hits Kafka |
| `BeanInventoryConsumer#onBrewEvent` | first line of the method | `record.partition()`, `record.offset()`, `record.key()`, deserialized `BrewEvent`; then the DB `save` + stock decrement |
| `BaristaDashboardConsumer#onBrewEvent` | first line of the method | the **second, independent** group receiving the *same* record with its **own** offset |
| `CoffeeBean#consume` | the assignment line | stock being drawn down |

**Try this while paused:**
1. Break in **both** consumers, then POST one brew — you'll hit both, proving two groups each get
   their own copy.
2. POST 3 brews with the same `machineId` and watch `record.offset()` increase on one partition
   (ordering guarantee). Switch `machineId` and watch `record.partition()` change.
3. `SELECT machine_id, kafka_partition, kafka_offset FROM brew_record ORDER BY kafka_partition, kafka_offset;`
   to see the log positions persisted in PostgreSQL.

> **Tip:** In IntelliJ, prefer a *method* breakpoint or a line breakpoint set to **"Thread"**
> suspend policy on the consumer methods, since the two listeners run on different threads.

---

## 7. Handy Kafka CLI commands

Run these inside the Kafka container (`docker exec -it brew-kafka bash`) — they mirror the study guide:

```bash
# List topics
kafka-topics --bootstrap-server localhost:9092 --list

# Describe brew-events (partition count, leaders)
kafka-topics --bootstrap-server localhost:9092 --describe --topic brew-events

# Watch consumer-group lag — the #1 health metric
kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group bean-inventory-service
kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group barista-dashboard

# Tail the raw records from the beginning (for debugging)
kafka-console-consumer --bootstrap-server localhost:9092 --topic brew-events --from-beginning
```

### Demonstrating rebalancing & scaling

Start a second instance on another port so both join `bean-inventory-service`; Kafka splits the
3 partitions across them (a rebalance):

```bash
SERVER_PORT=8081 ./mvnw spring-boot:run
```

Watch the `--describe` output above reassign partitions. Stop it and they rebalance back.

---

## 8. Run the tests

```bash
./mvnw test
```

- `BrewEventPublisherTest` — Mockito verifies the record is keyed by `machineId`.
- `BeanInventoryConsumerTest` — Mockito verifies persistence (with partition/offset) + stock decrement.
- `BaristaDashboardConsumerTest` — verifies in‑memory aggregation.
- `BrewEventsIntegrationTest` — `@EmbeddedKafka`: one publish is consumed independently by **both** groups.

---

## 9. Project layout

```
src/main/java/com/roastery/coffeekafka/
├── KafkaDemoApplication.java        # Spring Boot entry point
├── config/KafkaTopicConfig.java     # creates brew-events (3 partitions)
├── event/BrewEvent.java             # JSON payload (record value)
├── producer/BrewEventPublisher.java # publishes, keyed by machineId
├── consumer/
│   ├── BeanInventoryConsumer.java   # group: bean-inventory-service (Postgres)
│   └── BaristaDashboardConsumer.java# group: barista-dashboard (in-memory)
├── domain/                          # Cafe, EspressoMachine, CoffeeBean, BrewRecord
├── repository/                      # Spring Data JPA repositories
├── service/                         # DashboardService, DataSeeder
└── web/                             # BrewController, BrewRequest
```

---

## 10. A note on PowerMock

This project uses **Mockito only** and intentionally does **not** use PowerMock. PowerMock is
effectively unmaintained for **Java 21 / JUnit 5 / Spring Boot 3**, and everything it was
historically used for (static/final/constructor mocking) is covered by modern Mockito
(`mockStatic`, `mockConstruction`, the inline mock maker). The code here is also written to be
testable without bytecode trickery — dependencies are injected, so plain Mockito mocks suffice.
