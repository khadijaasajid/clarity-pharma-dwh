# Clarity Pharma Data Warehouse

Pharmaceutical supply chain data warehouse built with Apache Airflow, PostgreSQL, DuckDB, Grafana and Power BI. This project implements two data marts on a shared star schema (fact constellation):

- **Phase 1: Sales and Demand Intelligence (SDI)** for pharmacy sales and hospital demand.
- **Phase 2: Inventory, Expiry and Replenishment (INV)** for warehouse stock, near-expiry risk, FEFO and supplier deliveries. It is built in the same DuckDB file and shares DimMedicine and DimDate with SDI.

## Group Members

| Name | Student ID |
|------|-----------|
|  Khadija Sajid    | 36229      |
|  Syeda Rumaisa Javed    | 36227     |

## Project Structure

```
README.md
members_info.txt                      # Group members and student IDs
clarity-pharma-dwh/                   # All pipeline code
  dags/                               # Airflow DAG definitions
    dag_00_data_generator.py          # Generates oversampled synthetic data
    dag_01_batch_ingestion.py         # Loads SDI CSVs/XLSX into PostgreSQL staging
    dag_02_transform_sdi.py           # Transforms SDI staging to DuckDB star schema
    dag_03_query_layer.py             # SDI queries + CSV exports, then starts the INV chain
    dag_04_inv_ingestion.py           # Phase 2: loads INV source files into PostgreSQL staging
    dag_04_inv_daily.py               # Phase 2: @daily DAG that starts dag_04 (daily snapshot extract)
    dag_05_inv_transform.py           # Phase 2: transforms INV staging to the DuckDB INV star schema
    dag_06_inv_rekey_kpis.py          # Phase 2: re-keys INV facts, builds KPI views, exports CSV + Parquet
  scripts/
    generate_data.py                  # Data generation logic (oversampling)
    pipeline_controller_api.py        # FastAPI automation controller
    profile_all_csvs.py               # Profiles the 7 baseline source files
    build_inv_sources.py              # Phase 2: builds linked INV source files in data/inv/<wave>
    inv_source_checks.py              # Phase 2: source file checks for files 02 / 03 / 04
    inv_chain.py                      # Phase 2: shared helpers for the dag_03 -> dag_06 chain
    repair_dup_lot_days.py            # Phase 2: one-off repair for the same lot twice on one day
    backfill_inv_file_sizes.py        # Phase 2: one-off backfill of file sizes for Grafana
    check_shared_dims.py              # Phase 2: read-only check that DimMedicine / DimDate match in SDI and INV
    verify_dag04.py                   # Phase 2: read-only checks for dag_04
    verify_dag05.py                   # Phase 2: read-only checks for dag_05
    verify_dag06.py                   # Phase 2: read-only checks for dag_06
    verify_inv_chain.py               # Phase 2: read-only checks for the INV chain
    verify_step6.py                   # Phase 2: read-only checks for the daily DAG and Parquet export
  sql/
    staging/
      create_staging_tables.sql       # SQL script for SDI staging table creation
  grafana/
    provisioning/
      dashboards/default.yml          # Auto-loads the dashboard JSON files
      datasources/postgres.yml        # PostgreSQL staging datasource
    dashboards/                       # Grafana dashboard JSON files
      batch_ingestion.json
      storage.json
      query_performance.json
      streaming_ingestion.json
  powerbi/
    SDI.pbix                          # Power BI report: SDI pages + INV pages
  conf.json                           # Sample DAG run config {"batch_folder": "baseline"}
  docker-compose.yml                  # Full stack: Airflow, PostgreSQL, Grafana, API
  Dockerfile                          # Custom Airflow image with dependencies
  requirements.txt                    # Python dependencies
report/
  Phase.1.Report.pdf                  # Phase 1 project report without BI
  Phase.1.BI.Report.pdf               # Phase 1 Power BI (SDI) report
  Phase.2.Report.pdf                  # Phase 2 Power BI (INV) report
  Oversampling.Report.pdf             # Explains the oversampling process
dashboards_pdfs/
  phase1-dashboards.pdf               # Phase 1 dashboard exports
excel/
  SDI.xlsx                            # SDI data mart Excel file
  SDI.Excel.BI.xlsx                   # SDI BI workbook
  Sdi_Dashboard.jpeg                  # SDI dashboard image
  StarSchema.jpeg                     # SDI star schema diagram
video/
  DriveVideoLink.txt                  # Link to video
```

Created at runtime and not in the repo: `clarity-pharma-dwh/data/` (source files, `data/inv/<wave>/`, exports), `clarity-pharma-dwh/duckdb/` (the DuckDB file) and `logs/`.

## Tech Stack

| Component       | Technology        | Purpose                        |
|-----------------|-------------------|--------------------------------|
| Orchestration   | Apache Airflow 2.8| ETL pipeline scheduling        |
| Staging DB      | PostgreSQL 15     | ODS / staging layer            |
| OLAP DB         | DuckDB            | Star schema (fact constellation)|
| Monitoring      | Grafana 10.2      | DE dashboards                  |
| BI              | Power BI Desktop  | SDI and INV business dashboards|
| API Controller  | FastAPI            | Pipeline automation            |
| Containerization| Docker Compose     | Full stack deployment          |

## Prerequisites

- Docker Desktop installed and running
- At least 8 GB RAM allocated to Docker
- Ports 8080, 8000, 3000, 5433, 5434 available
- Power BI Desktop (Windows) to open `powerbi/SDI.pbix`

## How to Run

### 1. Clone the Repository

```bash
git clone https://github.com/khadijaasajid/clarity-pharma-dwh.git
cd clarity-pharma-dwh
```

### 2. Start All Services

```bash
cd clarity-pharma-dwh
docker compose up -d --build
```

Wait about 2 minutes for all services to initialize.

### 3. Verify Services Are Running

| Service              | URL                          | Credentials   |
|----------------------|------------------------------|---------------|
| Airflow Webserver    | http://localhost:8080         | admin / admin |
| Pipeline Controller  | http://localhost:8000/docs    | (none)        |
| Grafana Dashboards   | http://localhost:3000         | admin / admin |

### 4. Turn On the Inventory Chain (Phase 2)

The INV DAGs run after SDI only when the Airflow Variable `run_inv` is `true`. It is off (missing counts as false) until you set it:

```bash
docker compose exec airflow-scheduler airflow variables set run_inv true
```

Set it back to `false` to run SDI only. SDI is never affected by the switch: the hand-over task in dag_03 cannot fail dag_03.

### 5. Run the Full Pipeline

Open the Pipeline Controller Swagger UI at http://localhost:8000/docs and hit the **POST /pipeline/reset-and-automate** endpoint. This will:

1. Wipe the SDI staging tables, metrics, and DuckDB
2. Load baseline data immediately (2023 to 2025)
3. Generate and load batch_1 after 3 minutes (H1 2026: Jan to Jun)
4. Generate and load batch_2 after 5 minutes (H2 2026: Jul to Dec)

Each wave follows the full DAG chain. With `run_inv` on, the inventory mart is built for the same wave right after SDI:

```
dag_00 (generate) -> dag_01 (ingest) -> dag_02 (transform) -> dag_03 (query)
                                                                  |
                                                     (run_inv = true)
                                                                  |
                     dag_04 (INV ingest) -> dag_05 (INV transform) -> dag_06 (re-key + KPIs)
```

Note: the reset deletes the whole DuckDB file, which also holds the INV mart. The INV staging tables in PostgreSQL are not dropped, so the chain rebuilds the INV mart from them as each wave runs again.

Each INV DAG can also be triggered on its own from the Airflow UI with `{"batch_folder": "baseline"}`, then `batch_1`, then `batch_2` (in that order). A manual run does that one DAG and stops; only runs started by the chain hand on to the next DAG.

### 6. Monitor Progress

- **Airflow UI** (localhost:8080): Watch DAG runs in real time
- **Pipeline Status**: GET http://localhost:8000/pipeline/status
- **Grafana** (localhost:3000): See dashboards update as data flows in

### 7. Verify Phase 2 (optional, read-only)

Run these when no DAG is running. They open DuckDB and PostgreSQL read-only and change nothing. Exit code 0 means PASS.

```bash
docker compose exec airflow-scheduler python /opt/airflow/scripts/verify_dag04.py
docker compose exec airflow-scheduler python /opt/airflow/scripts/verify_dag05.py
docker compose exec airflow-scheduler python /opt/airflow/scripts/verify_dag06.py
docker compose exec airflow-scheduler python /opt/airflow/scripts/verify_inv_chain.py
docker compose exec airflow-scheduler python /opt/airflow/scripts/verify_step6.py
docker compose exec airflow-scheduler python /opt/airflow/scripts/check_shared_dims.py
```

### 8. Stop Everything

```bash
docker compose down
```

## Pipeline Architecture

```
Baseline Data (CSV/XLSX)
        |
  dag_00: Data Generator (oversampling for batch_1 and batch_2)
        |
  dag_01: Batch Ingestion (FileSensor -> PostgreSQL staging)
        |
  dag_02: Transform SDI (PostgreSQL -> DuckDB star schema)
        |
  dag_03: Query Layer (analytical queries + CSV exports)
        |
        |  trigger_inventory_chain (only when run_inv = true)
        |
  dag_04: INV Ingestion (build data/inv/<wave> -> FileSensor -> source checks -> PostgreSQL staging)
        |
  dag_05: INV Transform (PostgreSQL -> DuckDB INV star schema)
        |
  dag_06: INV Re-key + KPIs (re-key facts -> views -> KPI queries -> CSV + Parquet exports)

  dag_04_inv_daily_extract (@daily) -> dag_04 -> dag_05 -> dag_06
```

### Phase 2 DAGs

| DAG | Tasks | What it does |
|-----|-------|--------------|
| `dag_04_inv_ingestion` | prepare_inv_folder → wait_for_inv_files → run_source_checks → prepare_staging → load_inv_manufacturing / load_inv_deliveries / load_inv_warehouse_snapshot → post_load_checks → storage_metrics → trigger_dag_05 | Loads source files 02, 03 and 04 into `inv_manufacturing`, `inv_deliveries` and `inv_warehouse_snapshot`. Insert only (ON CONFLICT DO NOTHING), so re-running a wave inserts 0 rows. Bad rows go to `rejected_rows`. |
| `dag_05_inv_transform` | check_inputs → create_inv_schema → load_dimensions → load_fact_replenishment → load_fact_inventory_snapshot → load_fact_stock_position → dq_checks → trigger_dag_06 | Builds the INV dimensions and facts in the same DuckDB file as SDI. Waits until SDI is idle before writing to DuckDB. |
| `dag_06_inv_rekey_kpis` | check_inputs → rekey_facts → build_views → run_kpi_queries → export_csvs → export_parquet | Re-matches MedicineSK / DateSK after each dag_02 rebuild, builds 5 Power BI views, runs 10 timed KPI queries, exports CSVs to `data/exports/inv/` and Parquet partitioned by snapshot month to `data/exports/inv/parquet/`. |
| `dag_04_inv_daily_extract` | pick_wave → trigger_dag_04 | Runs @daily (catchup off). Starts dag_04 for the oldest wave not yet loaded, or the latest wave again. Skips the day if an SDI or INV DAG is already running. |

## SDI Star Schema (Phase 1)

- **FactPharmacySales**: pharmacy transaction facts
- **FactHospitalDemand**: hospital demand and fulfillment facts
- **DimMedicine**: medicine dimension (SCD Type 2 for price changes)
- **DimPharmacy**: pharmacy dimension
- **DimHospital**: hospital dimension
- **DimLocation**: location dimension
- **DimDate**: date dimension (role playing)
- **DimSalesProfile**: junk dimension

## INV Star Schema (Phase 2)

Facts:

- **FactInventorySnapshot**: periodic snapshot, one row per lot per day
- **FactStockPosition**: aggregated snapshot, one row per warehouse x medicine x day, with stock status, days of cover, reorder point and overstock threshold
- **FactReplenishment**: transactional, one row per shipment line (on time, in full, shelf life at receipt)

Dimensions (each has an Unknown row with SK 0):

- **DimWarehouse**: warehouse dimension
- **DimStorageZone**: storage zone, snowflaked off DimWarehouse
- **DimProductionBatch**: manufacturing batch dimension
- **DimCarrier**: carrier dimension
- **DimInventoryProfile**: junk dimension for snapshot flags
- **DimDeliveryProfile**: junk dimension for delivery flags
- **DimStockStatus**: 5 seeded bands: Stocked out, Critical, Reorder, Healthy, Overstock
- **DimMedicine** and **DimDate**: conformed, shared with SDI (read only)

Because dag_02 rebuilds DimMedicine and DimDate on every run, each INV fact also stores the natural values (MedicineID and the real dates). dag_06 uses them to re-match the keys after every SDI run, so the INV facts never point at the wrong medicine version or date.

Power BI views built by dag_06: `vw_inv_stock_position`, `vw_inv_expiry_risk`, `vw_inv_warehouse_ops`, `vw_inv_replenishment`, `vw_inv_monthly_kpis`.

## Grafana Dashboards

1. **Batch Ingestion**: Tracks batches processed, row counts, throughput, load times
2. **Storage and Staging**: Shows table sizes, row counts, date coverage in PostgreSQL
3. **Query Performance**: Monitors query execution times, success rates, row counts
4. **Streaming Ingestion**: Records, data quality violations, throughput and latency for streaming data

Phase 2 appends its load metrics to the Phase 1 metric CSVs (`ingestion_metrics`, `validation_metrics`, `storage_metrics`, same columns) and writes its own metric tables to PostgreSQL and CSV: `inv_load_reconciliation`, `inv_staging_check_metrics`, `inv_source_check_metrics`, `inv_transform_metrics`, `inv_dwh_check_metrics`, `inv_rekey_metrics` and `inv_query_performance_log`.

## Power BI Dashboards

`powerbi/SDI.pbix` contains these pages:

1. **SDI - Sales and Demand Analysis**
2. **SDI - Fast and Slow Moving Medicines**
3. **SDI - Expiry Risk Analysis**
4. **Inventory management**
5. **INV - Stockout vs Overstock**

The findings for each dashboard are written up in `report/Phase.1.BI.Report.pdf` (SDI) and `report/Phase.2.Report.pdf` (INV).

## Notes

- All currency values are in PKR (Pakistani Rupees) at 280 PKR per USD
- Baseline data is not included in the repo due to size limits. It is generated when the pipeline runs.
- Date format in source CSVs is dd/mm/yyyy
- SCD Type 2 is applied on DimMedicine for price changes on MED010 and MED025 in batch_2
- Phase 2 never changes Phase 1 tables or DAG logic. All INV code uses CREATE IF NOT EXISTS and insert-only loads (no DROP, TRUNCATE or table replace).
- `build_inv_sources.py` reads dag_00's output without changing it and writes linked INV source files to `data/inv/<wave>/`, so lots, batches, shipments and medicines match across files 02, 03 and 04.
- Near-expiry is one threshold: 180 days or fewer of shelf life left. At-risk value is stock with 1 to 90 days left (expired stock excluded).
