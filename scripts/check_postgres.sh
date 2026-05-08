#!/usr/bin/env bash
set -euo pipefail

docker compose exec postgres psql -U flightstream -d flightstream \
  -c "SELECT * FROM gold.aggregates ORDER BY created_at DESC LIMIT 10;"
