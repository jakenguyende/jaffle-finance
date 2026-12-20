"""Compares two folders of exported tables, ignoring load times. Exits 1 when any table differs."""
import sys
from pathlib import Path

import duckdb

left, right = Path(sys.argv[1]), Path(sys.argv[2])
con = duckdb.connect()
failed = False
for left_file in sorted(left.glob("*.csv")):
    right_file = right / left_file.name
    columns = [c[0] for c in con.sql(f"describe select * from read_csv('{left_file}')").fetchall() if not c[0].endswith("loaded_at")]
    column_list = ", ".join(f'"{c}"' for c in columns)
    query = (
        f"select count(*) from ("
        f"(select {column_list} from read_csv('{left_file}') except all select {column_list} from read_csv('{right_file}')) "
        f"union all "
        f"(select {column_list} from read_csv('{right_file}') except all select {column_list} from read_csv('{left_file}')))"
    )
    differences = con.sql(query).fetchall()[0][0]
    print(f"{left_file.name}: {'same' if differences == 0 else f'{differences} rows differ'}")
    failed = failed or differences > 0
sys.exit(1 if failed else 0)
