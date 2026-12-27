"""
DAG 09 - Cold Chain (CC) KPI views and files for Power BI
=========================================================
Phase 3, step 5. Runs after dag_08 and only reads the tables that dag_08 built.

    check_inputs ─► build_views ─► run_kpi_queries ─► export_csvs ─► export_parquet

Views in DuckDB (a view holds no data, so replacing its text loses nothing):
  vw_cc_shipments      one row per shipment: carrier, vehicle, OTIF, freight, breach.
                       The table for the Power BI carrier page
  vw_cc_carrier_month  carrier x month of dispatch: the same KPIs added up
  vw_cc_exposure       place (zone or vehicle) x month x hour of day: minutes out of range
  vw_cc_breaches       the breach list with names, cause and stock value
  vw_cc_lots_at_risk   one row per lot that sat through a breach. Counts each lot once,
                       so this is the one to add up for "value of stock at risk"
  vw_cc_batch_trace    production batch > shipment > vehicle > lot > zone, with the
                       minutes out of range on the road and in storage

  * Every view keeps SourceBatch, so Power BI can show the baseline alone first.
  * Breaches we added on purpose have IsTestBreach = 1.
  * Percentages are for reading only. In Power BI, divide the summed columns.
  * Dates come from the real dates in the facts, so a dag_02 run cannot shift them.

Timed queries: 8 KPI queries, logged to cc_query_performance_log (DuckDB and
PostgreSQL), the same layout as inv_query_performance_log.

Files, all in data/exports/cc/ and written again on every run (they are copies,
the data stays in DuckDB):
  *.csv                                   the views, the 3 facts and their dimensions
  parquet/FactHourlyThermalExposure/ExposureYear=2026/ExposureMonth=1/data_0.parquet

Safety (project rule: never wipe data): no DROP, TRUNCATE, DELETE or table
replace, and no file is ever removed. Close Power BI and Excel before a run,
because Windows locks open files.
"""

import os
import sys
import time
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from dag_08_cc_transform import DATA_DIR, DATE_KEYS, Checks, duck, one, save_log  # noqa: E402

EXPORT_DIR = os.path.join(DATA_DIR, "exports", "cc")
PARQUET_DIR = os.path.join(EXPORT_DIR, "parquet", "FactHourlyThermalExposure")

VIEWS = {
    "vw_cc_shipments": """
        SELECT s.SourceBatch, s.ShipmentID, s.DispatchDate, s.PromisedDeliveryDate, s.ActualDeliveryDate,
               CAST(DATE_TRUNC('month', s.DispatchDate) AS DATE) AS DispatchMonth,
               c.CarrierID, c.CarrierName, c.TransportMode, v.VehicleID, v.VehicleType,
               w.WarehouseID, w.WarehouseName, w.Region, w.State, p.DeliveryExceptionReason, p.ColdChainRequiredFlag,
               s.ShippedQuantityPacks, s.ReceivedQuantityPacks, s.DamagedQuantityPacks, s.ShortQuantityPacks,
               s.DistanceMiles, s.PlannedTransitHours, s.ActualTransitMinutes, s.DeliveryDelayDays,
               s.FreightCostPKR, s.FreightCostPerPackPKR, s.FreightCostPerMilePKR,
               s.OnTimeFlag, s.InFullFlag, s.OTIFFlag, s.OTIFInSpecFlag, s.HasLoggerFlag, s.ColdChainExcursionFlag,
               s.ExcursionMinutes, s.MinTempC, s.MaxTempC, s.MaxShockG, s.ShockEventCount,
               CASE WHEN s.ShipmentID IN (SELECT ShipmentID FROM FactExcursionEvent WHERE TestBreachID IS NOT NULL
                                          AND ShipmentID IS NOT NULL) THEN 1 ELSE 0 END AS IsTestBreach
        FROM FactShipmentColdChain s
        JOIN DimCarrier c         ON c.CarrierSK = s.CarrierSK
        JOIN DimVehicle v         ON v.VehicleSK = s.VehicleSK
        JOIN DimWarehouse w       ON w.WarehouseSK = s.WarehouseSK
        JOIN DimDeliveryProfile p ON p.DeliveryProfileSK = s.DeliveryProfileSK""",
    "vw_cc_carrier_month": """
        SELECT SourceBatch, DispatchMonth, CarrierID, CarrierName, TransportMode,
               CAST(COUNT(*) AS INTEGER) AS Shipments, CAST(SUM(OnTimeFlag) AS INTEGER) AS OnTimeShipments,
               CAST(SUM(InFullFlag) AS INTEGER) AS InFullShipments, CAST(SUM(OTIFFlag) AS INTEGER) AS OTIFShipments,
               CAST(SUM(HasLoggerFlag) AS INTEGER) AS ShipmentsWithLogger,
               CAST(COALESCE(SUM(OTIFInSpecFlag), 0) AS INTEGER) AS OTIFInSpecShipments,
               CAST(COALESCE(SUM(ColdChainExcursionFlag), 0) AS INTEGER) AS ExcursionShipments,
               CAST(COALESCE(SUM(ShockEventCount), 0) AS INTEGER) AS ShockEvents,
               CAST(SUM(ShippedQuantityPacks) AS BIGINT) AS ShippedQuantityPacks,
               CAST(SUM(DamagedQuantityPacks) AS BIGINT) AS DamagedQuantityPacks,
               CAST(SUM(DistanceMiles) AS BIGINT) AS DistanceMiles, SUM(FreightCostPKR) AS FreightCostPKR,
               ROUND(100.0 * SUM(OTIFFlag) / COUNT(*), 1) AS OTIFPct,
               ROUND(100.0 * SUM(OTIFInSpecFlag) / NULLIF(SUM(HasLoggerFlag), 0), 1) AS OTIFInSpecPct,
               ROUND(SUM(FreightCostPKR) / SUM(ShippedQuantityPacks), 2) AS FreightPerPackPKR,
               ROUND(SUM(FreightCostPKR) / SUM(DistanceMiles), 2) AS FreightPerMilePKR
        FROM vw_cc_shipments GROUP BY 1, 2, 3, 4, 5""",
    "vw_cc_exposure": """
        SELECT f.SourceBatch, CAST(DATE_TRUNC('month', f.ExposureDate) AS DATE) AS ExposureMonth, f.HourOfDay,
               CASE WHEN f.VehicleSK <> 0 THEN 'Vehicle' ELSE 'Zone' END AS PlaceType,
               CASE WHEN f.VehicleSK <> 0 THEN v.VehicleID ELSE z.StorageZoneID END AS Place,
               w.WarehouseName, z.ZoneType, c.CarrierName,
               CAST(COUNT(*) AS INTEGER) AS LoggerHours, CAST(SUM(f.ReadingCount) AS INTEGER) AS ReadingCount,
               CAST(SUM(f.MinutesOutOfRange) AS INTEGER) AS MinutesOutOfRange,
               SUM(f.DegreeMinutesAboveMax) AS DegreeMinutesAboveMax, SUM(f.DegreeMinutesBelowMin) AS DegreeMinutesBelowMin,
               CAST(SUM(f.TempBreachCount) AS INTEGER) AS TempBreachCount,
               CAST(SUM(f.HumidityBreachCount) AS INTEGER) AS HumidityBreachCount,
               CAST(SUM(f.ShockEventCount) AS INTEGER) AS ShockEventCount,
               MIN(f.MinTempC) AS MinTempC, MAX(f.MaxTempC) AS MaxTempC, MAX(f.MaxHumidityPct) AS MaxHumidityPct
        FROM FactHourlyThermalExposure f
        JOIN DimVehicle v     ON v.VehicleSK = f.VehicleSK
        JOIN DimStorageZone z ON z.StorageZoneSK = f.StorageZoneSK
        JOIN DimWarehouse w   ON w.WarehouseSK = f.WarehouseSK
        JOIN DimCarrier c     ON c.CarrierSK = f.CarrierSK
        GROUP BY 1, 2, 3, 4, 5, 6, 7, 8""",
    "vw_cc_breaches": """
        SELECT e.SourceBatch, e.ExcursionEventSK, e.StartTimeUTC, e.EndTimeUTC, e.StartDate,
               CASE WHEN e.VehicleSK <> 0 THEN 'Vehicle' ELSE 'Zone' END AS PlaceType,
               CASE WHEN e.VehicleSK <> 0 THEN v.VehicleID ELSE z.StorageZoneID END AS Place,
               w.WarehouseName, z.ZoneType, c.CarrierName, e.ShipmentID, d.DeviceID, e.BreachType,
               e.DurationMinutes, e.ReadingCount, e.MaxTempDeviationC, e.StockValueAtRiskPKR,
               e.TestBreachID, CASE WHEN e.TestBreachID IS NULL THEN 0 ELSE 1 END AS IsTestBreach
        FROM FactExcursionEvent e
        JOIN DimVehicle v     ON v.VehicleSK = e.VehicleSK
        JOIN DimStorageZone z ON z.StorageZoneSK = e.StorageZoneSK
        JOIN DimWarehouse w   ON w.WarehouseSK = e.WarehouseSK
        JOIN DimCarrier c     ON c.CarrierSK = e.CarrierSK
        JOIN DimDevice d      ON d.DeviceSK = e.DeviceSK""",
    "vw_cc_lots_at_risk": """
        SELECT e.SourceBatch, i.WarehouseLotID, i.MedicineID, b.ProductionBatchID, w.WarehouseID, w.WarehouseName,
               z.StorageZoneID, z.ZoneType, CAST(COUNT(*) AS INTEGER) AS BreachCount,
               MIN(e.StartDate) AS FirstBreachDate, MAX(e.StartDate) AS LastBreachDate,
               MAX(i.InventoryValuePKR) AS LotValueAtRiskPKR,
               MIN(CASE WHEN e.TestBreachID IS NULL THEN 0 ELSE 1 END) AS OnlyTestBreaches
        FROM FactExcursionEvent e
        JOIN FactInventorySnapshot i ON i.StorageZoneSK = e.StorageZoneSK AND i.SnapshotDate = e.StartDate
        JOIN DimProductionBatch b    ON b.BatchSK = i.BatchSK
        JOIN DimStorageZone z        ON z.StorageZoneSK = e.StorageZoneSK
        JOIN DimWarehouse w          ON w.WarehouseSK = e.WarehouseSK
        WHERE e.StorageZoneSK <> 0 AND i.InventoryValuePKR > 0
        GROUP BY 1, 2, 3, 4, 5, 6, 7, 8""",
    "vw_cc_batch_trace": """
        WITH lot AS (            -- where each delivered line was stored, and from when to when
            SELECT InboundShipmentID, InboundShipmentLineNumber, WarehouseLotID, StorageZoneSK,
                   MIN(SnapshotDate) AS StoredFrom, MAX(SnapshotDate) AS StoredTo
            FROM FactInventorySnapshot GROUP BY 1, 2, 3, 4
        ), zone_day AS (
            SELECT StorageZoneSK, ExposureDate, SUM(MinutesOutOfRange) AS OutMin, MAX(MaxTempC) AS MaxT
            FROM FactHourlyThermalExposure WHERE StorageZoneSK <> 0 GROUP BY 1, 2
        ), stay AS (
            SELECT l.WarehouseLotID, l.StorageZoneSK, l.InboundShipmentID, l.InboundShipmentLineNumber,
                   SUM(z.OutMin) AS OutMin, MAX(z.MaxT) AS MaxT
            FROM lot l JOIN zone_day z ON z.StorageZoneSK = l.StorageZoneSK AND z.ExposureDate BETWEEN l.StoredFrom AND l.StoredTo
            GROUP BY 1, 2, 3, 4
        )
        SELECT r.SourceBatch, b.ProductionBatchID, r.MedicineID, b.PlantName, r.ShipmentID, r.ShipmentLineNumber,
               r.ShippedQuantityPacks, r.DispatchDate, r.ActualDeliveryDate, c.CarrierName, v.VehicleID,
               s.HasLoggerFlag AS HasTruckLogger, s.ExcursionMinutes AS TransitMinutesOut, s.MaxTempC AS TransitMaxTempC,
               w.WarehouseName, l.WarehouseLotID, z.StorageZoneID, l.StoredFrom, l.StoredTo,
               CASE WHEN l.WarehouseLotID IS NULL THEN NULL
                    WHEN l.StorageZoneSK IN (SELECT StorageZoneSK FROM zone_day) THEN 1 ELSE 0 END AS HasZoneLogger,
               CAST(t.OutMin AS INTEGER) AS StorageMinutesOut, t.MaxT AS StorageMaxTempC
        FROM FactReplenishment r
        JOIN FactShipmentColdChain s ON s.ShipmentID = r.ShipmentID
        JOIN DimProductionBatch b    ON b.BatchSK = r.BatchSK
        JOIN DimCarrier c            ON c.CarrierSK = s.CarrierSK
        JOIN DimVehicle v            ON v.VehicleSK = s.VehicleSK
        JOIN DimWarehouse w          ON w.WarehouseSK = s.WarehouseSK
        LEFT JOIN lot l              ON l.InboundShipmentID = r.ShipmentID AND l.InboundShipmentLineNumber = r.ShipmentLineNumber
        LEFT JOIN DimStorageZone z   ON z.StorageZoneSK = l.StorageZoneSK
        LEFT JOIN stay t             ON t.WarehouseLotID = l.WarehouseLotID AND t.StorageZoneSK = l.StorageZoneSK
                                    AND t.InboundShipmentID = l.InboundShipmentID
                                    AND t.InboundShipmentLineNumber = l.InboundShipmentLineNumber""",
}

KPI_QUERIES = {
    "CQ1_carrier_scorecard": """
        SELECT SourceBatch, CarrierName, TransportMode, SUM(Shipments) AS Shipments,
               ROUND(100.0 * SUM(OTIFShipments) / SUM(Shipments), 1) AS OTIFPct,
               ROUND(100.0 * SUM(OTIFInSpecShipments) / NULLIF(SUM(ShipmentsWithLogger), 0), 1) AS OTIFInSpecPct,
               ROUND(SUM(FreightCostPKR) / SUM(ShippedQuantityPacks), 2) AS FreightPerPackPKR,
               ROUND(SUM(FreightCostPKR) / SUM(DistanceMiles), 2) AS FreightPerMilePKR
        FROM vw_cc_carrier_month GROUP BY 1, 2, 3 ORDER BY 1, OTIFPct DESC""",
    "CQ2_otif_trend_by_month": """
        SELECT DispatchMonth, SUM(Shipments) AS Shipments, ROUND(100.0 * SUM(OTIFShipments) / SUM(Shipments), 1) AS OTIFPct
        FROM vw_cc_carrier_month GROUP BY 1 ORDER BY 1""",
    "CQ3_why_deliveries_failed": """
        SELECT SourceBatch, CarrierName, DeliveryExceptionReason, COUNT(*) AS Shipments, ROUND(AVG(DeliveryDelayDays), 1) AS AvgDelayDays
        FROM vw_cc_shipments WHERE OTIFFlag = 0 GROUP BY 1, 2, 3 ORDER BY 1, Shipments DESC""",
    "CQ4_worst_zones": """
        SELECT SourceBatch, Place, ZoneType, SUM(MinutesOutOfRange) AS MinutesOutOfRange,
               SUM(DegreeMinutesAboveMax) AS DegreeMinutesAboveMax, SUM(DegreeMinutesBelowMin) AS DegreeMinutesBelowMin
        FROM vw_cc_exposure WHERE PlaceType = 'Zone' GROUP BY 1, 2, 3 ORDER BY 1, MinutesOutOfRange DESC""",
    "CQ5_exposure_by_hour_of_day": """
        SELECT PlaceType, HourOfDay, SUM(MinutesOutOfRange) AS MinutesOutOfRange, SUM(ReadingCount) AS Readings
        FROM vw_cc_exposure GROUP BY 1, 2 ORDER BY 1, 2""",
    "CQ6_breaches_with_most_stock_at_risk": """
        SELECT SourceBatch, Place, StartTimeUTC, DurationMinutes, BreachType, MaxTempDeviationC, StockValueAtRiskPKR, IsTestBreach
        FROM vw_cc_breaches ORDER BY StockValueAtRiskPKR DESC NULLS LAST LIMIT 20""",
    "CQ7_stock_at_risk_each_lot_once": """
        SELECT SourceBatch, WarehouseName, COUNT(*) AS Lots, ROUND(SUM(LotValueAtRiskPKR) / 1e6, 1) AS ValueMPKR
        FROM vw_cc_lots_at_risk GROUP BY 1, 2 ORDER BY 1, ValueMPKR DESC""",
    "CQ8_trace_batches_out_of_range": """
        SELECT ProductionBatchID, ShipmentID, VehicleID, TransitMinutesOut, WarehouseLotID, StorageZoneID, StorageMinutesOut
        FROM vw_cc_batch_trace WHERE COALESCE(TransitMinutesOut, 0) + COALESCE(StorageMinutesOut, 0) > 0
        ORDER BY COALESCE(TransitMinutesOut, 0) + COALESCE(StorageMinutesOut, 0) DESC LIMIT 100""",
}

# file name -> sort order
EXPORTS = {
    "vw_cc_shipments": "DispatchDate, ShipmentID", "vw_cc_carrier_month": "DispatchMonth, CarrierID, SourceBatch",
    "vw_cc_exposure": "ExposureMonth, PlaceType, Place, HourOfDay, SourceBatch", "vw_cc_breaches": "StartTimeUTC, ExcursionEventSK",
    "vw_cc_lots_at_risk": "SourceBatch, WarehouseLotID, StorageZoneID",
    "vw_cc_batch_trace": "ShipmentID, ShipmentLineNumber, WarehouseLotID",
    "FactHourlyThermalExposure": "ExposureDate, HourOfDay, DeviceSK", "FactExcursionEvent": "ExcursionEventSK",
    "FactShipmentColdChain": "ShipmentColdChainSK", "DimDevice": "DeviceSK", "DimVehicle": "VehicleSK",
    "DimStorageZone": "StorageZoneSK", "DimWarehouse": "WarehouseSK", "DimCarrier": "CarrierSK",
    "DimDeliveryProfile": "DeliveryProfileSK", "DimDate": "DateSK",
}


# ══════════════════════════════════════════════
# Task 1: is the mart ready?
# ══════════════════════════════════════════════
def check_inputs(**context):
    checks, con = Checks("dag09_check_inputs", context), duck(read_only=True)
    tables = set(con.execute("SELECT table_name FROM information_schema.tables").df().table_name)
    missing = [f for f in DATE_KEYS if f not in tables]
    checks.add("cold chain tables", "built by dag_08", len(missing), None, "ERROR", f"run dag_08 first: {missing}" if missing else "")
    for fact, cols in ({} if missing else DATE_KEYS).items():
        checks.add(fact, "has rows", one(con, f"SELECT COUNT(*) FROM {fact}") == 0)
        for sk, day in cols.items():
            n = one(con, f"""SELECT COUNT(*) FROM {fact} f LEFT JOIN DimDate d ON d.DateSK = f.{sk}
                             WHERE f.{sk} <> 0 AND d.FullDate IS DISTINCT FROM f.{day}""")
            checks.add(fact, f"{sk} points at the right day", n, None, "ERROR",
                       "dag_02 has run since: run dag_08 again" if n else "")
    con.close()
    checks.finish()


# ══════════════════════════════════════════════
# Task 2: views
# ══════════════════════════════════════════════
def log_query(con, context, name, ms, status, rows, err=""):
    row = {"LogID": one(con, "SELECT MAX(LogID) FROM cc_query_performance_log") + 1, "RunID": context["run_id"], "Wave": "all",
           "QueryName": name, "ExecutionTimeMs": round(ms, 2), "ExecutedAt": datetime.now(), "Status": status,
           "RowsReturned": int(rows), "ErrorMessage": err[:300]}
    con.execute("INSERT INTO cc_query_performance_log VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", list(row.values()))
    save_log("cc_query_performance_log", [row])


def build_views(**context):
    checks, con = Checks("dag09_views", context), duck()
    con.execute("""CREATE TABLE IF NOT EXISTS cc_query_performance_log (
        LogID INTEGER, RunID VARCHAR, Wave VARCHAR, QueryName VARCHAR, ExecutionTimeMs DOUBLE,
        ExecutedAt TIMESTAMP, Status VARCHAR, RowsReturned INTEGER, ErrorMessage VARCHAR)""")
    for name, sql in VIEWS.items():
        con.execute(f"CREATE OR REPLACE VIEW {name} AS {sql}")            # a view holds no data

    # joins must not lose or double a row
    for view, src in (("vw_cc_shipments", "FactShipmentColdChain"), ("vw_cc_breaches", "FactExcursionEvent")):
        a, b = one(con, f"SELECT COUNT(*) FROM {view}"), one(con, f"SELECT COUNT(*) FROM {src}")
        checks.add(view, f"as many rows as {src}", abs(a - b), b, "ERROR", f"{a:,}")
    for view, src, cols in (
            ("vw_cc_carrier_month", "FactShipmentColdChain", {"Shipments": "COUNT(*)", "FreightCostPKR": "SUM(FreightCostPKR)",
             "OTIFShipments": "SUM(OTIFFlag)", "OTIFInSpecShipments": "SUM(OTIFInSpecFlag)", "ExcursionShipments": "SUM(ColdChainExcursionFlag)",
             "ShippedQuantityPacks": "SUM(ShippedQuantityPacks)", "DistanceMiles": "SUM(DistanceMiles)"}),
            ("vw_cc_exposure", "FactHourlyThermalExposure", {"LoggerHours": "COUNT(*)", "ReadingCount": "SUM(ReadingCount)",
             "MinutesOutOfRange": "SUM(MinutesOutOfRange)", "DegreeMinutesAboveMax": "SUM(DegreeMinutesAboveMax)",
             "ShockEventCount": "SUM(ShockEventCount)"})):
        for col, calc in cols.items():
            a, b = one(con, f"SELECT SUM({col}) FROM {view}"), one(con, f"SELECT {calc} FROM {src}")
            checks.add(view, f"total {col} = {src}", abs(a - b) > 0, None, "ERROR", f"{a:,}")
    checks.add("vw_cc_batch_trace", "every line of a delivered shipment is there", one(con, """
        SELECT COUNT(*) FROM FactReplenishment r JOIN FactShipmentColdChain s USING (ShipmentID)
        WHERE NOT EXISTS (SELECT 1 FROM vw_cc_batch_trace t WHERE t.ShipmentID = r.ShipmentID
                          AND t.ShipmentLineNumber = r.ShipmentLineNumber)"""))
    checks.add("vw_cc_batch_trace", "one row per line, lot and zone", one(con, """
        SELECT COUNT(*) - COUNT(DISTINCT (ShipmentID, ShipmentLineNumber, COALESCE(WarehouseLotID, ''), COALESCE(StorageZoneID, '')))
        FROM vw_cc_batch_trace"""))
    checks.add("vw_cc_lots_at_risk", "each lot once per wave", one(con, """
        SELECT COUNT(*) - COUNT(DISTINCT (SourceBatch, WarehouseLotID)) FROM vw_cc_lots_at_risk"""))
    checks.add("vw_cc_carrier_month", "percentages between 0 and 100", one(con, """
        SELECT COUNT(*) FROM vw_cc_carrier_month WHERE OTIFPct NOT BETWEEN 0 AND 100 OR OTIFInSpecPct NOT BETWEEN 0 AND 100"""))
    con.close()
    checks.finish()


# ══════════════════════════════════════════════
# Task 3: timed KPI queries
# ══════════════════════════════════════════════
def run_kpi_queries(**context):
    checks, con = Checks("dag09_kpi_queries", context), duck()
    for name, sql in KPI_QUERIES.items():
        t0 = time.time()
        try:
            df = con.execute(sql).df()
        except Exception as e:
            log_query(con, context, name, (time.time() - t0) * 1000, "FAILED", 0, str(e))
            checks.add(name, "query ran", 1, None, "ERROR", str(e)[:200])
            continue
        ms = (time.time() - t0) * 1000
        log_query(con, context, name, ms, "SUCCESS", len(df))
        checks.add(name, "query ran and returned rows", len(df) == 0, None, "ERROR", f"{len(df)} rows, {ms:.1f} ms")
        print(df.head(6).to_string(index=False) + "\n")
    con.close()
    checks.finish()


# ══════════════════════════════════════════════
# Task 4 and 5: files
# ══════════════════════════════════════════════
def write_file(con, sql, path, options):
    try:
        con.execute(f"COPY ({sql}) TO '{path}' ({options})")
    except Exception as e:
        raise AirflowException(f"could not write {path}. Close Power BI and Excel if they have it open, then run again: {e}")


def export_csvs(**context):
    checks, con = Checks("dag09_csv", context), duck(read_only=True)
    os.makedirs(EXPORT_DIR, exist_ok=True)
    for t, order in EXPORTS.items():
        path = os.path.join(EXPORT_DIR, f"{t}.csv")
        n = one(con, f"SELECT COUNT(*) FROM {t}")
        write_file(con, f"SELECT * FROM {t} ORDER BY {order}", path, "HEADER, DELIMITER ','")
        with open(path, "rb") as fh:
            got = sum(1 for _ in fh) - 1
        checks.add(t, "CSV has every row", abs(got - n), n, "ERROR", f"{n:,} rows, {os.path.getsize(path) / 1048576:.1f} MB")
    con.close()
    checks.finish()


def export_parquet(**context):
    """The hourly fact, one file per month. A run writes the same file names again and adds new months."""
    checks, con = Checks("dag09_parquet", context), duck(read_only=True)
    months = con.execute("SELECT DISTINCT year(ExposureDate), month(ExposureDate) FROM FactHourlyThermalExposure ORDER BY 1, 2").fetchall()
    for y, m in months:
        folder = os.path.join(PARQUET_DIR, f"ExposureYear={y}", f"ExposureMonth={m}")
        os.makedirs(folder, exist_ok=True)
        write_file(con, f"""SELECT * FROM FactHourlyThermalExposure WHERE ExposureDate >= DATE '{y}-{m:02d}-01'
                            AND ExposureDate < DATE '{y}-{m:02d}-01' + INTERVAL 1 MONTH ORDER BY ExposureDate, HourOfDay, DeviceSK""",
                   os.path.join(folder, "data_0.parquet"), "FORMAT PARQUET")
    a = con.execute(f"""SELECT COUNT(*), SUM(MinutesOutOfRange), COUNT(DISTINCT (ExposureYear, ExposureMonth)) FILTER (
                               WHERE year(ExposureDate) = ExposureYear AND month(ExposureDate) = ExposureMonth)
                        FROM read_parquet('{PARQUET_DIR}/*/*/*.parquet', hive_partitioning = true)""").fetchone()
    b = con.execute("SELECT COUNT(*), SUM(MinutesOutOfRange) FROM FactHourlyThermalExposure").fetchone() + (len(months),)
    checks.add("FactHourlyThermalExposure", "Parquet has every row, in its own month", a != b, None, "ERROR",
               f"{a[0]:,} rows in {len(months)} months" if a == b else f"files {a}, table {b}. Files of an older database may still be in {PARQUET_DIR}")
    con.close()
    checks.finish()


dag = DAG(
    dag_id="dag_09_cc_kpis",
    default_args={"owner": "clarity_pharma", "retries": 1, "retry_delay": timedelta(minutes=1)},
    description="CC: KPI views, timed queries, CSV and Parquet files for Power BI",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["cc", "query_layer", "kpi", "export"],
)

previous = None
for fn in (check_inputs, build_views, run_kpi_queries, export_csvs, export_parquet):
    task = PythonOperator(task_id=fn.__name__, python_callable=fn, dag=dag)
    if previous:
        previous >> task
    previous = task
