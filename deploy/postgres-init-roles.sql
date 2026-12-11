-- Least-privilege runtime PostgreSQL role initialization for Docker Compose.
-- Creates the non-superuser DML role `saga_app` while `saga` holds schema ownership
-- for versioned migrations only.

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'saga_app') THEN
    CREATE ROLE saga_app WITH LOGIN PASSWORD 'saga_app_local_dev' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
  END IF;
END
$$;

REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO saga_app;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE ON TABLES TO saga_app;
