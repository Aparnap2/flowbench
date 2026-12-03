#!/bin/sh
# Runs once, on an empty PostgreSQL data directory.
# Creates a dedicated role and database for n8n so the workflow engine never
# shares a schema with the benchmark's own tables.
set -eu

: "${N8N_DB_NAME:?N8N_DB_NAME is required}"
: "${N8N_DB_USER:?N8N_DB_USER is required}"
: "${N8N_DB_PASSWORD:?N8N_DB_PASSWORD is required}"

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<SQL
CREATE ROLE "${N8N_DB_USER}" LOGIN PASSWORD '${N8N_DB_PASSWORD}';
CREATE DATABASE "${N8N_DB_NAME}" OWNER "${N8N_DB_USER}";
GRANT ALL PRIVILEGES ON DATABASE "${N8N_DB_NAME}" TO "${N8N_DB_USER}";
SQL
