#!/usr/bin/env bash
# Copies one given batch into the landing folder, one folder per table and day.
# Usage: scripts/land_batch.sh <batch folder name> <process date>, e.g. batch_1 2018-04-13
set -euo pipefail
batch="$1"
day="$2"
input="${INPUT_DIR:-data}"
landing="${LANDING_DIR:-landing}"

# A day may bring only some of the files (for example only the customer export).
for table in cdc_orders cdc_payments customers; do
    [ -f "$input/$batch/$table.csv" ] || continue
    mkdir -p "$landing/$table/process_date=$day"
    cp "$input/$batch/$table.csv" "$landing/$table/process_date=$day/$table.csv"
done
echo "landed $batch as process_date=$day"
