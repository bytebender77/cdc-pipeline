#!/usr/bin/env bash
# Prepare Airflow's metadata database and the one-slot pool, then run everything in one process.
set -euo pipefail

airflow db migrate
airflow pools set warehouse_pool 1 "single warehouse writer"
exec airflow standalone
