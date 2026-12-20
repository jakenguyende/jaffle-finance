#!/usr/bin/env bash
# Runs the whole flow from empty: batch 1, a rerun, batch 2, a full build from all files, then the proof.
# Each step writes its build log and tables to outputs/.
set -euo pipefail
cd "$(dirname "$0")/.."

LANDING_DIR="${LANDING_DIR:-landing}"
WAREHOUSE_DIR="${WAREHOUSE_DIR:-warehouse}"
OUT="${OUTPUT_DIR:-outputs}"
export LANDING_DIR WAREHOUSE_DIR
ROOT="$(pwd -P)"
PROJECT_PARTS="data models macros tests seeds scripts analyses .git"

# the run deletes these folders, so each must be a folder of its own inside the project, never project files
for dir in "$LANDING_DIR" "$WAREHOUSE_DIR" "$OUT"; do
    path="$(python3 -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "$dir")"
    inside="${path#"$ROOT"/}"
    top="${inside%%/*}"
    if [ "$inside" = "$path" ] || [ -f "$path" ] || [[ " $PROJECT_PARTS " == *" $top "* ]]; then
        echo "Refusing to delete '$dir': it must be a folder inside $ROOT and not one of: $PROJECT_PARTS" >&2
        exit 1
    fi
done

step() { echo; echo "=== $*"; }
build() {
    local name="$1"; shift
    mkdir -p "$OUT/$name"
    dbt build "$@" 2>&1 | tee "$OUT/$name/build.log"
}

step "Start from empty"
rm -rf "$LANDING_DIR" "$WAREHOUSE_DIR" "$OUT"
mkdir -p "$LANDING_DIR" "$WAREHOUSE_DIR" "$OUT"
[ -d "${DBT_PACKAGES_DIR:-dbt_packages}/dbt_utils" ] || dbt deps --quiet
dbt seed --quiet

# each batch is landed in its own day folder; the build reads only that day
step "Batch 1: land and build (unit tests need the tables, so they run after the first build)"
scripts/land_batch.sh batch_1 2018-04-13
build after_batch_1 --event-time-start 2018-04-13 --event-time-end 2018-04-14 --exclude "test_type:unit"
dbt test --select "test_type:unit"
python3 scripts/export_outputs.py "$WAREHOUSE_DIR/dev.duckdb" "$OUT/after_batch_1"

# running the same day again must change nothing; the tables are compared with the first run
step "Batch 1 again: the rerun must change nothing"
build rerun_batch_1 --event-time-start 2018-04-13 --event-time-end 2018-04-14
python3 scripts/export_outputs.py "$WAREHOUSE_DIR/dev.duckdb" "$OUT/rerun_batch_1"
python3 scripts/compare_outputs.py "$OUT/after_batch_1" "$OUT/rerun_batch_1" | tee "$OUT/rerun_batch_1/compare.log"

step "Batch 2: land and build"
scripts/land_batch.sh batch_2 2018-04-22
build after_batch_2 --event-time-start 2018-04-22 --event-time-end 2018-04-23
python3 scripts/export_outputs.py "$WAREHOUSE_DIR/dev.duckdb" "$OUT/after_batch_2"

step "Full build: every file in one run, into a separate warehouse"
build full_build --target full --event-time-start 2018-04-13 --event-time-end 2018-04-23 --exclude "test_type:unit"

step "Proof: the incremental warehouse equals the full build"
dbt test --target proof --select tag:proof 2>&1 | tee "$OUT/proof.log"

step "Done. Build logs and tables are in $OUT/"
