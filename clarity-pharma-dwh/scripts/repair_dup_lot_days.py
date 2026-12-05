"""
Phase 2 (INV) - one-off repair: the same lot twice on one day
=============================================================
The Step 1 fixer (build_inv_sources.py, before this fix) sometimes linked two
warehouse rows to the same lot on the same day when no other lot was free:
52 extra rows in batch_1 and 268 in batch_2 (baseline has none). Each row is a
real, separate stock record from dag_00, so no row is removed. Instead the
extra row gets its own split lot: a new WarehouseLotID for the same shipment
line, batch, zone and expiry. Only WarehouseLotID changes. Every quantity,
key, date, value and row count stays the same.

What it changes (only the affected rows, all logged):
  1. data/inv/<wave>/_lot_splits_04.csv   new audit file: row -> old lot -> new lot
  2. data/inv/<wave>/04_warehouse_data.csv the WarehouseLotID cell of those rows.
     The original file is copied first to data/inv/<wave>/_backup_before_lot_split_<time>/
  3. Postgres staging inv_warehouse_snapshot: UPDATE WarehouseLotID and RowHash
     of those rows (RowHash recomputed with dag_04's own code, so a dag_04
     re-run still sees the rows as unchanged)
  4. DuckDB FactInventorySnapshot: UPDATE WarehouseLotID of those rows
     DuckDB FactStockPosition:     UPDATE LotCount where it no longer equals
                                   the number of distinct lots (the only
                                   position column that depends on lot IDs)
No DROP, TRUNCATE, DELETE or table replace. No row is inserted into or removed
from any data table.

Safe to re-run: each step changes only rows that still have the old lot, so a
second run (or a run after a crash half-way) finishes the job and then
changes 0 rows. The split IDs are decided once and saved in
_lot_splits_04.csv; later runs reuse that file.

Run (no DAG may be running, DuckDB allows one writer):
  dry run, changes nothing:
    python /opt/airflow/scripts/repair_dup_lot_days.py
  apply:
    python /opt/airflow/scripts/repair_dup_lot_days.py --apply
"""

import argparse
import csv
import hashlib
import io
import os
import shutil
import sys
import time
from datetime import datetime

import pandas as pd

DATA_DIR = "/opt/airflow/data"
DAGS_DIR = "/opt/airflow/dags"
DUCKDB_PATH = "/opt/airflow/duckdb/clarity_pharma_sdi.duckdb"
STAGE_TABLE = "inv_warehouse_snapshot"
STEM = "04_warehouse_data"
BATCH_WAVES = ["batch_1", "batch_2"]       # baseline is checked, never changed

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)


class RepairError(Exception):
    pass


def say(msg=""):
    print(msg, flush=True)


# ──────────────────────────────────────────────
# Small helpers
# ──────────────────────────────────────────────
def read_csv_cells(path):
    """Read a CSV as raw text cells (no type conversion) + the line ending used."""
    with open(path, "rb") as fh:
        raw = fh.read()
    nl = "\r\n" if b"\r\n" in raw[:100000] else "\n"
    rows = list(csv.reader(io.StringIO(raw.decode("utf-8"), newline="")))
    return rows[0], rows[1:], nl, raw


def write_csv_cells(path, header, rows, nl):
    buf = io.StringIO(newline="")
    w = csv.writer(buf, lineterminator=nl, quoting=csv.QUOTE_MINIMAL)
    w.writerow(header)
    w.writerows(rows)
    return buf.getvalue().encode("utf-8")


def atomic_write_bytes(path, data):
    tmp = os.path.join(os.path.dirname(path), f"_tmp_{os.path.basename(path)}_{os.getpid()}")
    with open(tmp, "wb") as fh:
        fh.write(data)
    os.replace(tmp, path)


def connect_duckdb(path, read_only):
    import duckdb
    last = None
    for attempt in range(12):                       # about 2 minutes
        try:
            return duckdb.connect(path, read_only=read_only)
        except Exception as e:                      # file busy (another writer)
            last = e
            if "lock" not in str(e).lower():
                raise
            say(f"  DuckDB is busy (attempt {attempt + 1}/12), waiting 10 s ...")
            time.sleep(10)
    raise RepairError(f"DuckDB file is in use. Wait until no DAG is running. ({last})")


class Log:
    def __init__(self):
        self.rows = []
        self.failed = []

    def check(self, step, name, ok, detail=""):
        status = "PASS" if ok else "FAIL"
        self.rows.append({"Step": step, "Check": name, "Status": status, "Detail": str(detail)})
        say(f"  [{status}] {step}: {name}" + (f"  ({detail})" if detail else ""))
        if not ok:
            self.failed.append(f"{step}: {name} ({detail})")

    def stop_if_failed(self):
        if self.failed:
            raise RepairError("stopped, check failed:\n  - " + "\n  - ".join(self.failed))


# ──────────────────────────────────────────────
# Main
# ──────────────────────────────────────────────
def main(argv=None):
    ap = argparse.ArgumentParser(description="Split duplicate lot-days (INV), no rows removed")
    ap.add_argument("--apply", action="store_true", help="make the changes (default: dry run)")
    ap.add_argument("--data-dir", default=DATA_DIR)
    ap.add_argument("--dags-dir", default=DAGS_DIR)
    ap.add_argument("--duckdb", default=DUCKDB_PATH)
    a = ap.parse_args(argv)

    from build_inv_sources import (LOT_SPLIT_COLS, LOT_SPLITS_FILE, lot_number,   # noqa: E402
                                   read_lot_splits, split_dup_lot_days)
    if a.dags_dir not in sys.path:
        sys.path.insert(0, a.dags_dir)
    import dag_04_inv_ingestion as d04                                              # noqa: E402
    from sqlalchemy import create_engine, text                                      # noqa: E402

    inv_dir = os.path.join(a.data_dir, "inv")
    run_id = datetime.now().strftime("%Y%m%d%H%M%S")
    mode = "APPLY" if a.apply else "DRY RUN (nothing is changed; add --apply to apply)"
    say(f"=== Repair duplicate lot-days - {mode} ===")
    log = Log()
    engine = create_engine(d04.STAGING_CONN)
    spec = d04.TABLES[STAGE_TABLE]
    src_cols = d04.all_source_cols(spec)

    def q(sql, **p):
        with engine.connect() as c:
            return c.execute(text(sql), p).scalar()

    # ── 0. Preflight ─────────────────────────────
    say("\n0. Preflight")
    base_dup = q(f'''SELECT COALESCE(SUM(c - 1), 0) FROM (SELECT COUNT(*) c FROM public.{STAGE_TABLE}
                     WHERE "SourceBatch" = 'baseline' GROUP BY "WarehouseLotID", "SnapshotDate"
                     HAVING COUNT(*) > 1) x''')
    log.check("preflight", "baseline has no duplicate lot-days (it is never changed)", base_dup == 0,
              f"{base_dup} extra rows")
    paths = {}
    for w in BATCH_WAVES:
        p = os.path.join(inv_dir, w, STEM + ".csv")
        log.check("preflight", f"{w}: {STEM}.csv exists", os.path.exists(p), p)
        paths[w] = p
    log.stop_if_failed()
    staged_max = q(f'''SELECT MAX(CAST(SUBSTRING("WarehouseLotID" FROM 7) AS INTEGER))
                       FROM public.{STAGE_TABLE} WHERE "WarehouseLotID" ~ '^WHLOT-[0-9]{{7}}$' ''') or 0

    # ── 1. Plan: which rows move to which split lot ───────
    say("\n1. Plan")
    plans, files = {}, {}
    for i, w in enumerate(BATCH_WAVES):
        header, rows, nl, raw = read_csv_cells(paths[w])
        files[w] = (header, rows, nl, raw)
        df = pd.DataFrame(rows, columns=header)
        log_path = os.path.join(inv_dir, w, LOT_SPLITS_FILE)
        if os.path.exists(log_path):
            plan = pd.read_csv(log_path, dtype=str)
            plan["SplitRank"] = plan.SplitRank.astype(int)
            say(f"  {w}: using the saved plan {log_path} ({len(plan)} rows)")
            source = "saved"
        else:
            known = read_lot_splits(inv_dir, BATCH_WAVES[:i])
            for pw in BATCH_WAVES[:i]:                      # earlier waves planned in this run
                for r in plans[pw].itertuples(index=False):
                    known[(r.BaseWarehouseLotID, int(r.SplitRank))] = r.NewWarehouseLotID
            used = [staged_max, lot_number(df.WarehouseLotID).max()]
            for ww in BATCH_WAVES:
                if ww != w:
                    used.append(lot_number(pd.DataFrame(files[ww][1], columns=files[ww][0]).WarehouseLotID).max()
                                if ww in files else
                                lot_number(pd.read_csv(paths[ww], usecols=["WarehouseLotID"],
                                                       dtype=str).WarehouseLotID).max())
            used += [lot_number(pd.Series(list(known.values()))).max()]
            used += [lot_number(plans[p].NewWarehouseLotID).max() for p in plans if len(plans[p])]
            next_lot = int(pd.Series(used, dtype="float").max()) + 1
            _, plan, _ = split_dup_lot_days(df, next_lot, known)
            source = "new"
            say(f"  {w}: {len(plan)} rows to move to {plan.NewWarehouseLotID.nunique()} split lots "
                f"(new IDs from WHLOT-{next_lot:07d})")
        plans[w] = plan

        # the plan must fit the file: each row is at its old lot (to do) or new lot (done)
        cur = df.set_index("InventorySnapshotID").WarehouseLotID
        at = plan.InventorySnapshotID.map(cur)
        todo = int((at == plan.BaseWarehouseLotID).sum())
        done = int((at == plan.NewWarehouseLotID).sum())
        log.check("plan", f"{w}: every planned row is in the file at its old or new lot",
                  todo + done == len(plan), f"to do {todo}, already done {done}, other {len(plan) - todo - done}")
        new_ids = set(plan.NewWarehouseLotID)
        clash = set(df.WarehouseLotID[~df.InventorySnapshotID.isin(set(plan.InventorySnapshotID))]) & new_ids
        log.check("plan", f"{w}: new lot IDs are not used by any other row", not clash, f"{len(clash)} clashes")
        log.check("plan", f"{w}: new lot IDs look like WHLOT-nnnnnnn",
                  lot_number(plan.NewWarehouseLotID).notna().all())
        after = df.WarehouseLotID.copy()
        idx = df.InventorySnapshotID.isin(set(plan.InventorySnapshotID))
        after[idx] = df.InventorySnapshotID[idx].map(plan.set_index("InventorySnapshotID").NewWarehouseLotID)
        dup_after = int(pd.DataFrame({"l": after, "d": df.SnapshotDate}).duplicated().sum())
        log.check("plan", f"{w}: 0 duplicate lot-days after the plan", dup_after == 0, f"{dup_after} left")
        plans[w].attrs["source"] = source
    # split IDs must be unique across waves (a lot+rank keeps its ID in later waves)
    allp = pd.concat([plans[w].assign(Wave=w) for w in BATCH_WAVES], ignore_index=True)
    per_id = allp.groupby("NewWarehouseLotID").BaseWarehouseLotID.nunique()
    log.check("plan", "each split lot belongs to one base lot", (per_id == 1).all())
    log.stop_if_failed()

    if not a.apply:
        say("\n(dry run) Staging and DuckDB rows that would change:")
        for w in BATCH_WAVES:
            ids = list(plans[w].InventorySnapshotID)
            if not ids:
                say(f"  {w}: nothing to do"); continue
            with engine.connect() as c:
                n = c.execute(text(f'''SELECT COUNT(*) FROM public.{STAGE_TABLE} s
                    JOIN (SELECT UNNEST(CAST(:ids AS TEXT[])) AS id, UNNEST(CAST(:old AS TEXT[])) AS old) m
                      ON s."InventorySnapshotID" = m.id AND s."WarehouseLotID" = m.old
                    WHERE s."SourceBatch" = :w'''),
                    {"ids": ids, "old": list(plans[w].BaseWarehouseLotID), "w": w}).scalar()
            say(f"  {w}: staging rows still at the old lot: {n}")
        con = connect_duckdb(a.duckdb, read_only=True)
        try:
            con.register("plan_df", allp[["InventorySnapshotID", "BaseWarehouseLotID"]])
            n = con.execute("""SELECT COUNT(*) FROM FactInventorySnapshot f JOIN plan_df p
                               ON f.InventorySnapshotID = p.InventorySnapshotID
                              AND f.WarehouseLotID = p.BaseWarehouseLotID""").fetchone()[0]
            d = con.execute("""SELECT COALESCE(SUM(c - 1), 0) FROM (SELECT COUNT(*) c FROM FactInventorySnapshot
                               GROUP BY WarehouseLotID, SnapshotDate HAVING COUNT(*) > 1)""").fetchone()[0]
            say(f"  DuckDB FactInventorySnapshot rows still at the old lot: {n} (duplicate lot-days now: {d})")
        finally:
            con.close()
        say("\nDRY RUN finished. Nothing was changed. Run again with --apply.")
        return 0

    summary = []

    # ── 2. Files: audit log first, then the 04 file ───────
    say("\n2. Source files")
    for w in BATCH_WAVES:
        plan = plans[w]
        log_path = os.path.join(inv_dir, w, LOT_SPLITS_FILE)
        if plan.attrs.get("source") == "new":
            if os.path.exists(log_path):
                raise RepairError(f"{log_path} appeared during the run; run again")
            atomic_write_bytes(log_path, plan[LOT_SPLIT_COLS].to_csv(index=False).encode("utf-8"))
            say(f"  {w}: saved plan {log_path}")
        header, rows, nl, raw = files[w]
        i_id, i_lot = header.index("InventorySnapshotID"), header.index("WarehouseLotID")
        mv = dict(zip(plan.InventorySnapshotID, zip(plan.BaseWarehouseLotID, plan.NewWarehouseLotID)))
        n = 0
        new_rows = []
        for r in rows:
            m = mv.get(r[i_id])
            if m and r[i_lot] == m[0]:
                r = list(r); r[i_lot] = m[1]; n += 1
            new_rows.append(r)
        if n == 0:
            say(f"  {w}: file already repaired (0 cells to change)")
        else:
            bdir = os.path.join(inv_dir, w, f"_backup_before_lot_split_{run_id}")
            os.makedirs(bdir)
            shutil.copy2(paths[w], os.path.join(bdir, STEM + ".csv"))
            data = write_csv_cells(paths[w], header, new_rows, nl)
            # the rewrite must not change anything else: same size, same untouched rows
            same_rest = write_csv_cells(paths[w], header, rows, nl) == raw
            log.check("file", f"{w}: CSV writer reproduces the original file byte for byte", same_rest)
            log.check("file", f"{w}: new file has the same size (lot IDs have the same length)",
                      len(data) == len(raw), f"{len(raw):,} -> {len(data):,} bytes")
            log.stop_if_failed()
            atomic_write_bytes(paths[w], data)
            say(f"  {w}: changed {n} WarehouseLotID cells; original kept in {bdir}")
        h2, r2, _, _ = read_csv_cells(paths[w])
        df2 = pd.DataFrame(r2, columns=h2)
        log.check("file", f"{w}: same rows and IDs as before", len(r2) == len(rows)
                  and set(df2.InventorySnapshotID) == set(r[i_id] for r in rows))
        log.check("file", f"{w}: 0 duplicate lot-days in the file",
                  int(df2.duplicated(["WarehouseLotID", "SnapshotDate"]).sum()) == 0)
        summary.append({"Wave": w, "Target": "file 04_warehouse_data.csv", "RowsChanged": n})
        files[w] = (h2, r2, nl, None)
    log.stop_if_failed()

    # ── 3. Postgres staging ─────────────────────
    say("\n3. Postgres staging")
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS public.inv_repair_log (
            "RepairRunID" VARCHAR(40), "RunAt" TIMESTAMP, "Wave" VARCHAR(20), "Target" VARCHAR(80),
            "RowsChanged" INTEGER, "Note" VARCHAR(400))"""))
    for w in BATCH_WAVES:
        plan = plans[w]
        raw_df = d04.read_source(paths[w], spec)
        std, _ = d04.standardise(raw_df[src_cols], spec)
        std["RowHash"] = d04.row_hash(std, src_cols)
        fh = std.set_index("InventorySnapshotID")[["WarehouseLotID", "RowHash"]]
        db = pd.read_sql(text(f'''SELECT "InventorySnapshotID", "WarehouseLotID", "RowHash"
                                  FROM public.{STAGE_TABLE} WHERE "SourceBatch" = :w'''),
                         engine, params={"w": w}).set_index("InventorySnapshotID")
        moved = set(plan.InventorySnapshotID)
        rest = db.index.difference(pd.Index(list(moved)))
        same = (db.loc[rest, "RowHash"] == fh.reindex(rest).RowHash)
        # proves the hash is recomputed exactly as dag_04 did, before anything is written
        log.check("staging", f"{w}: recomputed RowHash = staged RowHash on every untouched row",
                  bool(same.all()), f"{int((~same).sum())} differ of {len(rest):,}")
        log.stop_if_failed()
        upd = plan[["InventorySnapshotID", "BaseWarehouseLotID", "NewWarehouseLotID"]].copy()
        upd["RowHash"] = upd.InventorySnapshotID.map(fh.RowHash)
        log.check("staging", f"{w}: new RowHash found for every moved row", upd.RowHash.notna().all())
        log.stop_if_failed()
        n = 0
        if len(upd):
            with engine.begin() as c:                       # all or nothing per wave
                res = c.execute(text(f'''
                    UPDATE public.{STAGE_TABLE} s
                       SET "WarehouseLotID" = m.new, "RowHash" = m.h
                      FROM (SELECT UNNEST(CAST(:ids AS TEXT[])) AS id, UNNEST(CAST(:old AS TEXT[])) AS old,
                                   UNNEST(CAST(:new AS TEXT[])) AS new, UNNEST(CAST(:h AS TEXT[])) AS h) m
                     WHERE s."InventorySnapshotID" = m.id AND s."WarehouseLotID" = m.old
                       AND s."SourceBatch" = :w'''),
                    {"ids": list(upd.InventorySnapshotID), "old": list(upd.BaseWarehouseLotID),
                     "new": list(upd.NewWarehouseLotID), "h": list(upd.RowHash), "w": w})
                n = res.rowcount
                c.execute(text('''INSERT INTO public.inv_repair_log VALUES (:r, now(), :w, :t, :n, :note)'''),
                          {"r": run_id, "w": w, "t": f"staging {STAGE_TABLE}", "n": n,
                           "note": "WarehouseLotID + RowHash of duplicate lot-day rows (split lots)"})
        say(f"  {w}: updated {n} staging rows")
        db2 = pd.read_sql(text(f'''SELECT "InventorySnapshotID", "WarehouseLotID", "RowHash"
                                   FROM public.{STAGE_TABLE} WHERE "SourceBatch" = :w'''),
                          engine, params={"w": w}).set_index("InventorySnapshotID")
        log.check("staging", f"{w}: row count unchanged", len(db2) == len(db), f"{len(db2):,}")
        j = db2.join(fh, rsuffix="_file", how="left")
        log.check("staging", f"{w}: every staged row = file (lot and RowHash)",
                  bool(((j.WarehouseLotID == j.WarehouseLotID_file) & (j.RowHash == j.RowHash_file)).all()),
                  f"{int(((j.WarehouseLotID != j.WarehouseLotID_file) | (j.RowHash != j.RowHash_file)).sum())} differ")
        summary.append({"Wave": w, "Target": f"staging {STAGE_TABLE}", "RowsChanged": n})
    dup = q(f'''SELECT COALESCE(SUM(c - 1), 0) FROM (SELECT COUNT(*) c FROM public.{STAGE_TABLE}
                GROUP BY "WarehouseLotID", "SnapshotDate" HAVING COUNT(*) > 1) x''')
    log.check("staging", "0 duplicate lot-days in staging (all waves)", dup == 0, f"{dup} extra rows")
    log.stop_if_failed()

    # ── 4. DuckDB mart ───────────────────────────
    say("\n4. DuckDB mart")
    con = connect_duckdb(a.duckdb, read_only=False)
    try:
        has = {r[0] for r in con.execute("SELECT table_name FROM information_schema.tables").fetchall()}
        if "FactInventorySnapshot" not in has:
            say("  FactInventorySnapshot not built yet: nothing to repair in DuckDB")
        else:
            before = con.execute("""SELECT COUNT(*), SUM(ClosingQuantityPacks), SUM(InventoryValuePKR)
                                    FROM FactInventorySnapshot""").fetchone()
            pos_before = con.execute("SELECT COUNT(*), SUM(ClosingQuantityPacks) FROM FactStockPosition").fetchone()
            con.register("plan_df", allp[["InventorySnapshotID", "BaseWarehouseLotID", "NewWarehouseLotID", "Wave"]])
            con.execute("BEGIN TRANSACTION")
            try:
                n_f = con.execute("""
                    UPDATE FactInventorySnapshot SET WarehouseLotID = p.NewWarehouseLotID
                      FROM plan_df p
                     WHERE FactInventorySnapshot.InventorySnapshotID = p.InventorySnapshotID
                       AND FactInventorySnapshot.WarehouseLotID = p.BaseWarehouseLotID""").fetchone()[0]
                n_p = con.execute("""
                    UPDATE FactStockPosition SET LotCount = l.n
                      FROM (SELECT SnapshotDate, WarehouseID, MedicineID, COUNT(DISTINCT WarehouseLotID) AS n
                              FROM FactInventorySnapshot GROUP BY 1, 2, 3) l
                     WHERE FactStockPosition.SnapshotDate = l.SnapshotDate
                       AND FactStockPosition.WarehouseID = l.WarehouseID
                       AND FactStockPosition.MedicineID = l.MedicineID
                       AND FactStockPosition.LotCount <> l.n""").fetchone()[0]
                con.execute("""CREATE TABLE IF NOT EXISTS inv_repair_log (RepairRunID VARCHAR, RunAt TIMESTAMP,
                               Wave VARCHAR, Target VARCHAR, RowsChanged INTEGER, Note VARCHAR)""")
                con.execute("INSERT INTO inv_repair_log VALUES (?, now(), 'batch_1+batch_2', ?, ?, ?)",
                            [run_id, "FactInventorySnapshot", n_f, "WarehouseLotID of duplicate lot-day rows"])
                con.execute("INSERT INTO inv_repair_log VALUES (?, now(), 'all', ?, ?, ?)",
                            [run_id, "FactStockPosition", n_p, "LotCount recounted where it changed"])
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
            con.unregister("plan_df")
            say(f"  FactInventorySnapshot: updated {n_f} rows; FactStockPosition: updated LotCount on {n_p} rows")
            after = con.execute("""SELECT COUNT(*), SUM(ClosingQuantityPacks), SUM(InventoryValuePKR)
                                   FROM FactInventorySnapshot""").fetchone()
            pos_after = con.execute("SELECT COUNT(*), SUM(ClosingQuantityPacks) FROM FactStockPosition").fetchone()
            log.check("duckdb", "FactInventorySnapshot rows, closing packs and value unchanged", before == after,
                      f"{after[0]:,} rows")
            log.check("duckdb", "FactStockPosition rows and closing packs unchanged", pos_before == pos_after,
                      f"{pos_after[0]:,} rows")
            d = con.execute("""SELECT COALESCE(SUM(c - 1), 0) FROM (SELECT COUNT(*) c FROM FactInventorySnapshot
                               GROUP BY WarehouseLotID, SnapshotDate HAVING COUNT(*) > 1)""").fetchone()[0]
            log.check("duckdb", "0 duplicate lot-days in FactInventorySnapshot", d == 0, f"{d} extra rows")
            bad = con.execute("""SELECT COUNT(*) FROM FactStockPosition p JOIN (
                                   SELECT SnapshotDate, WarehouseID, MedicineID, COUNT(DISTINCT WarehouseLotID) n
                                   FROM FactInventorySnapshot GROUP BY 1, 2, 3) l
                                 USING (SnapshotDate, WarehouseID, MedicineID) WHERE p.LotCount <> l.n""").fetchone()[0]
            log.check("duckdb", "every position LotCount = distinct lots", bad == 0, f"{bad} differ")
            con.register("plan_df", allp[["InventorySnapshotID", "NewWarehouseLotID"]])
            miss = con.execute("""SELECT COUNT(*) FROM plan_df p LEFT JOIN FactInventorySnapshot f
                                  ON f.InventorySnapshotID = p.InventorySnapshotID
                                  WHERE f.InventorySnapshotID IS NOT NULL
                                    AND f.WarehouseLotID <> p.NewWarehouseLotID""").fetchone()[0]
            log.check("duckdb", "every loaded planned row now has its split lot", miss == 0, f"{miss} differ")
            summary.append({"Wave": "batch_1+batch_2", "Target": "DuckDB FactInventorySnapshot", "RowsChanged": n_f})
            summary.append({"Wave": "all", "Target": "DuckDB FactStockPosition.LotCount", "RowsChanged": n_p})
    finally:
        con.close()

    # ── 5. Metrics ───────────────────────────────
    mdir = os.path.join(a.data_dir, "exports")
    os.makedirs(mdir, exist_ok=True)
    mfile = os.path.join(mdir, "inv_repair_metrics.csv")
    out = pd.DataFrame([{**r, "RepairRunID": run_id, "RunAt": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}
                        for r in summary + [{"Wave": "", "Target": f"check {c['Check']}", "RowsChanged": None,
                                             "Status": c["Status"]} for c in log.rows]])
    out.to_csv(mfile, mode="a", header=not os.path.exists(mfile), index=False)

    say("\nSummary")
    for r in summary:
        say(f"  {r['Wave']:16s} {r['Target']:40s} {r['RowsChanged']}")
    if log.failed:
        say(f"\nRESULT: FAIL ({len(log.failed)} checks failed)")
        for f in log.failed:
            say(f"  - {f}")
        return 1
    say(f"\nRESULT: PASS ({len(log.rows)} checks). Metrics appended to {mfile}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except RepairError as e:
        say(f"\n!!! {e}")
        sys.exit(1)
