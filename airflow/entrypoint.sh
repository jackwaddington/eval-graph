#!/bin/bash
set -e

airflow db migrate

# Create admin user if it doesn't exist
airflow users create \
    --username admin \
    --password "${AIRFLOW_ADMIN_PASSWORD:-admin}" \
    --firstname Admin \
    --lastname User \
    --role Admin \
    --email admin@eval-graph.dev 2>/dev/null || true

# Start webserver and scheduler together (single-container dev setup)
airflow scheduler &
airflow webserver --port 8080
