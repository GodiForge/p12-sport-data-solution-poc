#!/bin/sh
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE USER ${AIRFLOW_DB_USER} WITH PASSWORD '${AIRFLOW_DB_PASSWORD}';
    CREATE DATABASE ${AIRFLOW_DB_NAME} OWNER ${AIRFLOW_DB_USER};
    GRANT ALL PRIVILEGES ON DATABASE ${AIRFLOW_DB_NAME} TO ${AIRFLOW_DB_USER};
    CREATE SCHEMA IF NOT EXISTS raw_hr;
    CREATE SCHEMA IF NOT EXISTS sport_tracking;
    CREATE SCHEMA IF NOT EXISTS analytics_dm;
    CREATE TABLE IF NOT EXISTS raw_hr.employees (
        employee_id INTEGER PRIMARY KEY, last_name VARCHAR(100) NOT NULL, first_name VARCHAR(100) NOT NULL,
        birth_date DATE, business_unit VARCHAR(100), hire_date DATE,
        annual_gross_salary NUMERIC(12, 2) NOT NULL CHECK (annual_gross_salary >= 0),
        contract_type VARCHAR(50), paid_leave_days INTEGER, home_address TEXT,
        commute_mode VARCHAR(100), declared_sport VARCHAR(100),
        commute_distance_km NUMERIC(8, 2), is_commute_valid BOOLEAN DEFAULT FALSE, commute_validation_status TEXT
    );
    CREATE TABLE IF NOT EXISTS sport_tracking.sport_activities (
        id SERIAL PRIMARY KEY, employee_id INTEGER NOT NULL REFERENCES raw_hr.employees(employee_id),
        start_date TIMESTAMP NOT NULL, sport_type VARCHAR(100) NOT NULL,
        distance_m INTEGER NULL CHECK (distance_m IS NULL OR distance_m >= 0),
        end_date TIMESTAMP NOT NULL CHECK (end_date > start_date), comment TEXT NULL, is_live BOOLEAN DEFAULT FALSE
    );
    ALTER TABLE sport_tracking.sport_activities REPLICA IDENTITY FULL;
    CREATE PUBLICATION dbz_publication FOR TABLE sport_tracking.sport_activities;
EOSQL
