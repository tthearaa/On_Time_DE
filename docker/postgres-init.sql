-- Runs once, the first time the postgres container starts.
-- The warehouse lives in the default "postgres" database (schema dw); Airflow keeps its own metadata here.
CREATE DATABASE airflow;
