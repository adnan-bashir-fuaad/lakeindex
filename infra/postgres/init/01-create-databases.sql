-- Runs once on first initialization of the postgres-data volume.
-- POSTGRES_DB (lakeindex) is created by the image entrypoint; create the
-- second database now so D12 can decide whether Polaris uses PostgreSQL.
CREATE DATABASE polaris;
