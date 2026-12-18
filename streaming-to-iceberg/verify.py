"""Query the committed Iceberg table, independently of the broker."""
import sys
import time
from pathlib import Path

import duckdb

expected = [(1041, "monitor", 1), (1042, "keyboard", 2)]
fields = "id, item, qty"
if sys.argv[1] == "v2":
    fields += ", country"
    expected = [(*row, None) for row in expected] + [
        (1043, "mouse", 3, "DE"), (1044, "keyboard", 1, "FR")
    ]

deadline = time.monotonic() + 90
while True:
    try:
        with duckdb.connect() as db:
            db.execute("""
                LOAD iceberg; LOAD httpfs;
                CREATE SECRET (TYPE s3, KEY_ID 'lakehouse', SECRET 'lakehouse-secret',
                    ENDPOINT '127.0.0.1:19000', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1');
                ATTACH 'warehouse' AS lake (TYPE iceberg, ENDPOINT 'http://127.0.0.1:18181',
                    AUTHORIZATION_TYPE 'none');
            """)
            rows = db.execute(f"SELECT {fields} FROM lake.default.orders ORDER BY id").fetchall()
            if rows == expected:
                types = db.execute(f"DESCRIBE SELECT {fields} FROM lake.default.orders").fetchall()
                print("DuckDB types:", [(col[0], col[1]) for col in types])
                if sys.argv[1] == "v1" and any(
                    col[0] == "country" for col in db.execute("DESCRIBE lake.default.orders").fetchall()
                ):
                    sys.exit("Unexpected country before schema evolution")
                print(fields, rows)
                if sys.argv[1] == "v2":
                    totals = db.execute(Path("queries.sql").read_text()).fetchall()
                    print("item, orders, units", totals)
                    if totals != [("keyboard", 2, 3), ("mouse", 1, 3), ("monitor", 1, 1)]:
                        sys.exit("Unexpected sales totals")
                break
            reason = f"Expected {expected}, found {rows}"
    except duckdb.Error as exc:
        reason = str(exc)
    if time.monotonic() >= deadline:
        sys.exit(reason)
    time.sleep(2)
