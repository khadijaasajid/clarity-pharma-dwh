"""
backfill_inv_file_sizes.py - one-off: fill in the source file size for inventory loads
====================================================================================
Grafana's Size (MB) and Total Data Ingested read "FileSizeMB" from
public.inv_load_reconciliation. The updated dag_04 writes it for every new run.
This script fills it in for the runs that happened before, from the files in
data/inv/<wave>/.

* Dry run by default: prints what it would do and changes nothing.
* --apply: adds the column if it is missing (ALTER TABLE ... ADD COLUMN IF NOT EXISTS)
  and sets FileSizeMB only where it is still empty. No row is deleted, no other
  column is touched, and running it twice changes nothing the second time.

    docker compose exec airflow-scheduler python /opt/airflow/scripts/backfill_inv_file_sizes.py
    docker compose exec airflow-scheduler python /opt/airflow/scripts/backfill_inv_file_sizes.py --apply
"""

import os
import sys

from sqlalchemy import create_engine, text

INV_DIR = "/opt/airflow/data/inv"
STAGING_CONN = os.environ.get("STAGING_DB_CONN",
                              "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging")
TABLE = "public.inv_load_reconciliation"


def main(apply):
    engine = create_engine(STAGING_CONN)
    with engine.connect() as con:
        if not con.execute(text(f"SELECT to_regclass('{TABLE}')")).scalar():
            print(f"{TABLE} does not exist yet (dag_04 has not run). Nothing to do.")
            return 0
        has_col = con.execute(text(
            "SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' "
            "AND table_name = 'inv_load_reconciliation' AND column_name = 'FileSizeMB'")).scalar()
        where = 'WHERE "FileSizeMB" IS NULL' if has_col else ""
        todo = con.execute(text(f'SELECT DISTINCT "Wave", "TableName", "SourceFile" FROM {TABLE} {where} '
                                'ORDER BY 1, 2')).fetchall()

    print(f"Mode: {'APPLY' if apply else 'DRY RUN (add --apply to write)'}")
    print(f'Column "FileSizeMB": {"exists" if has_col else "missing, will be added"}')
    if not todo:
        print("Every row already has a file size. Nothing to do.")
        return 0

    sizes, missing = [], []
    for wave, table, src in todo:
        path = os.path.join(INV_DIR, wave, src)
        if os.path.isfile(path):
            mb = round(os.path.getsize(path) / (1024 * 1024), 2)
            sizes.append((wave, table, src, mb))
            print(f"  {wave:9s} {table:24s} {src:36s} {mb:>9.2f} MB")
        else:
            missing.append(path)
            print(f"  {wave:9s} {table:24s} {src:36s}   file not found, left empty")

    if not apply:
        print(f"\nWould fill {len(sizes)} wave/table combinations. Run again with --apply.")
        return 0

    n_rows = 0
    with engine.begin() as con:                    # all or nothing
        con.execute(text(f'ALTER TABLE {TABLE} ADD COLUMN IF NOT EXISTS "FileSizeMB" DOUBLE PRECISION'))
        for wave, table, src, mb in sizes:
            n_rows += con.execute(text(
                f'UPDATE {TABLE} SET "FileSizeMB" = :mb WHERE "Wave" = :w AND "TableName" = :t '
                'AND "SourceFile" = :s AND "FileSizeMB" IS NULL'),
                {"mb": mb, "w": wave, "t": table, "s": src}).rowcount
    with engine.connect() as con:
        left = con.execute(text(f'SELECT COUNT(*) FROM {TABLE} WHERE "FileSizeMB" IS NULL')).scalar()
    print(f"\nDone: {n_rows} rows got a file size. Rows still without one: {left}.")
    if missing:
        print("Files not found (rows left empty):\n  " + "\n  ".join(missing))
    return 0


if __name__ == "__main__":
    sys.exit(main("--apply" in sys.argv[1:]))
