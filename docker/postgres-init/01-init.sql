-- ---------------------------------------------------------------------------
-- Runs automatically the first time the postgres container initializes its
-- data volume. The POSTGRES_DB / POSTGRES_USER env vars already create the
-- brew_db database and the kafka_user role, so here we just make sure the
-- user fully owns the database and the public schema it will use.
--
-- Note: the application uses spring.jpa.hibernate.ddl-auto=create-drop, so
-- Hibernate creates/drops the actual tables on each boot. Reference data
-- (cafes, machines, beans) is seeded by DataSeeder at startup rather than here,
-- because create-drop would otherwise wipe any rows inserted at init time.
-- ---------------------------------------------------------------------------

ALTER DATABASE brew_db OWNER TO kafka_user;

\connect brew_db

GRANT ALL ON SCHEMA public TO kafka_user;
ALTER SCHEMA public OWNER TO kafka_user;
