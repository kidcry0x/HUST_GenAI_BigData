-- WikiPulse PostgreSQL bootstrap (spec section 11).
-- Runs once, on an empty data directory, through docker-entrypoint-initdb.d (psql as the superuser).
-- Also mounted by the Kubernetes StatefulSet (deploy/k8s/base/data/postgres.yaml).
--
-- Creates the application role `wikipulse`, the read-only role `grafana_reader` (Grafana's
-- Postgres datasource: Pulse Digest table) and the databases:
--   wikipulse  - predictions, labels, benchmark_scores, digest_items (created by init_schema())
--   mlflow     - MLflow tracking + model registry backend store
--   prefect    - Prefect server
-- Passwords come from the container environment variables WIKIPULSE_DB_PASSWORD and
-- GRAFANA_DB_PASSWORD (psql \getenv).
-- Every statement is idempotent so the file can be re-run by hand:
--   docker compose exec -T postgres psql -U postgres -f /docker-entrypoint-initdb.d/10-init.sql

\set ON_ERROR_STOP on
\getenv app_password WIKIPULSE_DB_PASSWORD
\getenv grafana_password GRAFANA_DB_PASSWORD

-- role
SELECT format('CREATE ROLE wikipulse LOGIN PASSWORD %L', :'app_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'wikipulse') \gexec
SELECT format('ALTER ROLE wikipulse WITH LOGIN PASSWORD %L', :'app_password') \gexec
SELECT format('CREATE ROLE grafana_reader LOGIN PASSWORD %L', :'grafana_password')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grafana_reader') \gexec
SELECT format('ALTER ROLE grafana_reader WITH LOGIN PASSWORD %L', :'grafana_password') \gexec

-- databases (CREATE DATABASE cannot run inside DO blocks, hence \gexec)
SELECT 'CREATE DATABASE wikipulse OWNER wikipulse'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'wikipulse') \gexec
SELECT 'CREATE DATABASE mlflow OWNER wikipulse'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'mlflow') \gexec
SELECT 'CREATE DATABASE prefect OWNER wikipulse'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'prefect') \gexec

GRANT ALL PRIVILEGES ON DATABASE wikipulse TO wikipulse;
GRANT ALL PRIVILEGES ON DATABASE mlflow TO wikipulse;
GRANT ALL PRIVILEGES ON DATABASE prefect TO wikipulse;

-- Grafana may read the application tables, nothing else (also tables created later by wikipulse).
GRANT CONNECT ON DATABASE wikipulse TO grafana_reader;
\connect wikipulse
GRANT USAGE ON SCHEMA public TO grafana_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE wikipulse IN SCHEMA public GRANT SELECT ON TABLES TO grafana_reader;

-- Prefect uses trigram indexes; create the extension as superuser so migrations never need it.
\connect prefect
CREATE EXTENSION IF NOT EXISTS pg_trgm;
