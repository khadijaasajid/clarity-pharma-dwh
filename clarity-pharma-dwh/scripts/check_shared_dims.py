"""
check_shared_dims.py - read-only check that the shared dimensions are the same everywhere
==========================================================================================
Compares DimMedicine and DimDate in 3 places:
  A  the SDI export       /opt/airflow/data/exports/<Dim>.csv       (what Power BI SDI pages use)
  B  the inventory export /opt/airflow/data/exports/inv/<Dim>.csv   (written by dag_06)
  C  DuckDB itself        clarity_pharma_sdi.duckdb (opened read-only)

Checks per table: row count, column names, keys unique, SK -> natural key mapping, and a
hash of every full row (values normalised: numbers rounded to 6 decimals, dates to
YYYY-MM-DD, booleans to true/false, so 1.50 vs 1.5 or 30/12/2026 vs 2026-12-30 don't
count as differences). Prints the first differences it finds. Changes nothing.

    docker compose exec airflow-scheduler python /opt/airflow/scripts/check_shared_dims.py

Exit code 0 = PASS, 1 = FAIL.
"""
import hashlib
import os
import sys

import pandas as pd

SDI_DIR = "/opt/airflow/data/exports"
INV_DIR = "/opt/airflow/data/exports/inv"
DUCKDB_PATH = "/opt/airflow/duckdb/clarity_pharma_sdi.duckdb"
TABLES = {  # table: (SK column, natural key columns)
    "DimMedicine": ("MedicineSK", ["MedicineID", "ValidFrom"]),
    "DimDate": ("DateSK", ["FullDate"]),
}
FAILS = []


def say(ok, msg):
    print(f"  [{'PASS' if ok else 'FAIL'}] {msg}")
    if not ok:
        FAILS.append(msg)


def norm_col(s):
    """Normalise one column (all values as text) so that format-only differences vanish."""
    s = s.astype("string").str.strip()
    s = s.mask(s.isin(["", "nan", "NaN", "None", "NULL", "<NA>", "NaT", "None"]))
    low = s.str.lower()
    if low.dropna().isin(["true", "false"]).all() and low.notna().any():
        return low
    num = pd.to_numeric(s, errors="coerce")
    if num.notna().sum() == s.notna().sum() and s.notna().any():
        return num.round(6).map(lambda x: "" if pd.isna(x) else repr(float(x))).astype("string")
    iso = pd.to_datetime(s.str[:10], format="%Y-%m-%d", errors="coerce")
    if iso.notna().sum() == s.notna().sum() and s.notna().any():
        return iso.dt.strftime("%Y-%m-%d").astype("string")
    dmy = pd.to_datetime(s.str[:10], format="%d/%m/%Y", errors="coerce")
    if dmy.notna().sum() == s.notna().sum() and s.notna().any():
        return dmy.dt.strftime("%Y-%m-%d").astype("string")
    return s


def norm(df):
    out = pd.DataFrame({c: norm_col(df[c]) for c in df.columns}).fillna("")
    return out


def load_csv(path):
    if not os.path.exists(path):
        return None
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def load_duck(table):
    import duckdb
    try:
        con = duckdb.connect(DUCKDB_PATH, read_only=True)
    except Exception as e:  # a DAG is writing
        print(f"  [INFO] DuckDB not opened ({e}); skipping C. Run again when no DAG is running.")
        return None
    df = con.execute(f"SELECT * FROM {table}").df().astype(str)
    con.close()
    return df


def row_hashes(df, sk, nat):
    cols = sorted(df.columns)
    h = df[cols].apply(lambda r: hashlib.md5("|".join(r).encode()).hexdigest(), axis=1)
    return pd.Series(h.values, index=df[sk].values)


def compare(name_a, a, name_b, b, sk, nat):
    print(f"  -- {name_a} vs {name_b}")
    say(len(a) == len(b), f"row count {len(a):,} vs {len(b):,}")
    ca, cb = set(a.columns), set(b.columns)
    say(ca == cb, "same columns" + ("" if ca == cb else
                                    f": only in {name_a} {sorted(ca - cb)}, only in {name_b} {sorted(cb - ca)}"))
    common = sorted(ca & cb)
    a, b = a[common], b[common]
    # natural-key content: what Power BI inventory joins rely on
    ka = a.set_index(nat).sort_index()
    kb = b.set_index(nat).sort_index()
    same_keys = ka.index.equals(kb.index)
    say(same_keys, f"same natural keys ({', '.join(nat)})")
    # SK numbers: what the SDI fact CSVs rely on
    ma = dict(zip(a[sk], map(tuple, a[nat].values)))
    mb = dict(zip(b[sk], map(tuple, b[nat].values)))
    sk_diff = [k for k in set(ma) | set(mb) if ma.get(k) != mb.get(k)]
    say(not sk_diff, f"{sk} -> {'/'.join(nat)} mapping identical"
        + (f" ({len(sk_diff)} keys differ, e.g. {sk} {sorted(sk_diff)[:3]})" if sk_diff else ""))
    # full rows
    ha, hb = row_hashes(a, sk, nat), row_hashes(b, sk, nat)
    diff = sorted(k for k in set(ha.index) | set(hb.index) if ha.get(k) != hb.get(k))
    say(not diff, f"every row identical (hash of all {len(common)} columns)"
        + (f": {len(diff)} rows differ" if diff else ""))
    for k in diff[:5]:
        ra = a[a[sk] == k]
        rb = b[b[sk] == k]
        if ra.empty or rb.empty:
            print(f"     {sk} {k}: only in {name_a if rb.empty else name_b}")
            continue
        cols = [c for c in common if ra.iloc[0][c] != rb.iloc[0][c]]
        print(f"     {sk} {k}: " + "; ".join(f"{c}: {ra.iloc[0][c]!r} vs {rb.iloc[0][c]!r}" for c in cols[:4]))


def main():
    for table, (sk, nat) in TABLES.items():
        print(f"\n{table}")
        src = {"SDI export": load_csv(os.path.join(SDI_DIR, f"{table}.csv")),
               "inv export": load_csv(os.path.join(INV_DIR, f"{table}.csv")),
               "DuckDB": load_duck(table)}
        for n, df in src.items():
            if df is None and n != "DuckDB":
                say(False, f"{n} file found ({os.path.join(SDI_DIR if n == 'SDI export' else INV_DIR, table + '.csv')})")
        got = {n: norm(df) for n, df in src.items() if df is not None}
        for n, df in got.items():
            say(not df.duplicated(subset=[sk]).any(), f"{n}: {sk} unique ({len(df):,} rows)")
            say(not df.duplicated(subset=nat).any(), f"{n}: {' + '.join(nat)} unique")
        names = list(got)
        for i in range(len(names)):
            for j in range(i + 1, len(names)):
                compare(names[i], got[names[i]], names[j], got[names[j]], sk, nat)
    print("\n" + "=" * 70)
    print(f"RESULT: {'FAIL' if FAILS else 'PASS'}" + (f" ({len(FAILS)} checks failed)" if FAILS else ""))
    for f in FAILS:
        print(f"  FAIL: {f}")
    print("=" * 70)
    return 1 if FAILS else 0


if __name__ == "__main__":
    sys.exit(main())
