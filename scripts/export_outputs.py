"""Writes the core and mart tables of the dev warehouse to CSV, for the build output of one batch."""
import sys
from pathlib import Path

import duckdb

warehouse, out_dir = sys.argv[1], Path(sys.argv[2])
out_dir.mkdir(parents=True, exist_ok=True)
tables = [
    "core.orders", "core.payments", "core.customers_history",
    "marts.fct_orders", "marts.fct_payments", "marts.fct_daily_revenue",
    "monitoring.mon_batch_audit", "monitoring.mon_layer_reconciliation", "monitoring.mon_finance_reconciliation",
]
con = duckdb.connect(warehouse, read_only=True)
for table in tables:
    target = out_dir / f"{table.split('.')[1]}.csv"
    con.sql(f"copy (select * from {table} order by all) to '{target}' (header)")
    print(f"wrote {target}")
