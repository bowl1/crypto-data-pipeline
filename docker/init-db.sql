-- This script runs automatically when the postgres container starts for the first time.
-- It creates the crypto_de database and the schemas that dbt and ingestion will use.

-- Create the data database (separate from airflow's metadata database)
CREATE DATABASE crypto_de
    WITH OWNER = airflow;

-- Connect to the new database to create schemas inside it
\connect crypto_de

-- raw schema: ingestion writes here (raw_ohlcv table)
CREATE SCHEMA IF NOT EXISTS raw;

-- staging schema: dbt staging models land here (views)
CREATE SCHEMA IF NOT EXISTS staging;

-- marts schema: dbt mart models land here (tables)
CREATE SCHEMA IF NOT EXISTS marts;

-- Create a dedicated user for the pipeline (better than using the airflow superuser)
CREATE USER crypto WITH PASSWORD 'crypto';

-- Grant the crypto user access to all three schemas
GRANT ALL PRIVILEGES ON DATABASE crypto_de TO crypto;
GRANT ALL ON SCHEMA raw     TO crypto;
GRANT ALL ON SCHEMA staging TO crypto;
GRANT ALL ON SCHEMA marts   TO crypto;
