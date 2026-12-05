# Clarity Pharma Data Warehouse

Pharmaceutical supply chain data warehouse built with Apache Airflow, PostgreSQL, DuckDB, Grafana and Power BI. It has two data marts on a shared star schema (fact constellation):

- **Phase 1: Sales and Demand Intelligence (SDI)** for pharmacy sales and hospital demand.
- **Phase 2: Inventory, Expiry and Replenishment (INV)** for warehouse stock, near-expiry risk, FEFO and supplier deliveries. It lives in the same DuckDB file and shares DimMedicine and DimDate with SDI.

## Group Members

| Name | Student ID |
|------|-----------|
|  Khadija Sajid    | 36229      |
|  Syeda Rumaisa Javed    | 36227     |

## Project Structure

```
clarity-pharma-dwh/                   # All pipeline code
  dags/
    dag_00_data_generator.py          # Generates oversampled synthetic data
    dag_01_batch_ingestion.py         # SDI: loads CSVs/XLSX into PostgreSQL staging
    dag_02_transform_sdi.py           # SDI: staging to DuckDB star schema
    dag_03_query_layer.py             # SDI: queries + CSV exports, then starts the INV chain
    dag_04_inv_ingestion.py           # INV: loads source files into PostgreSQL staging
    dag_04_inv_daily.py               # INV: @daily DAG that starts dag_04
    dag_05_inv_transform.py           # INV: staging to DuckDB INV star schema
    dag_06_inv_rekey_kpis.py          # INV: re-keys facts, KPI views, CSV + Parquet exports
  scripts/
    generate_data.py                  # Data generation logic (oversampling)
    pipeline_controller_api.py        # FastAPI automation controller
    profile_all_csvs.py               # Profiles the 7 baseline source files
    build_inv_sources.py              # INV: builds linked source files in data/inv/<wave>
    inv_source_checks.py              # INV: source file checks
    inv_chain.py                      # INV: helpers for the dag_03 -> dag_06 chain
    repair_dup_lot_days.py            # INV: one-off repair of duplicate lot-days
    backfill_inv_file_sizes.py        # INV: one-off file size backfill for Grafana
    check_shared_dims.py              # Checks DimMedicine / DimDate match in SDI and INV
    verify_dag04.py, verify_dag05.py, verify_dag06.py,
    verify_inv_chain.py, verify_step6.py   # Read-only checks for the INV pipeline
  sql/staging/create_staging_tables.sql    # SDI staging tables
  grafana/
    provisioning/                     # Auto-loaded datasource and dashboard configs
    dashboards/
      batch_ingestion.json            # Batch Ingestion (SDI + Inventory)
      Storage_Dashboard.json          # Storage (SDI + Inventory)
      Query_Dashboard.json            # Query Performance (SDI + Inventory)
      streaming_ingestion.json        # Streaming Ingestion
  powerbi/
    SDI_INV.pbix                      # Power BI report: SDI + INV pages
  conf.json                           # Sample DAG run config
  docker-compose.yml                  # Full stack: Airflow, PostgreSQL, Grafana, API
  Dockerfile                          # Custom Airflow image
  requirements.txt                    # Python dependencies
report/
  Phase.1.Report.pdf                  # Phase 1 report without BI
  Phase.1.BI.Report.pdf               # Phase 1 Power BI (SDI) report
  Phase.2.Report.pdf                  # Phase 2 Power BI (INV) report
  Oversampling.Report.pdf             # Explains the oversampling process
dashboards_pdfs/
  phase1-dashboards.pdf               # SDI dashboard exports
  phase2_dashboards.pdf               # INV dashboard exports
excel/
  SDI.xlsx, SDI.Excel.BI.xlsx         # SDI data mart and BI workbooks
  Phase.2.DWH.Excel.xlsx              # INV data mart workbook
  Phase.2.BI.Excel.xlsx               # INV BI workbook
  StarSchema.jpeg, Sdi_Dashboard.jpeg # SDI star schema and dashboard images
video/DriveVideoLink.txt              # Link to video
members_info.txt                      # Group members
```

## Tech Stack

| Component       | Technology        | Purpose                        |
|-----------------|-------------------|--------------------------------|
| Orchestration   | Apache Airflow 2.8| ETL pipeline scheduling        |
| Staging DB      | PostgreSQL 15     | ODS / staging layer            |
| OLAP DB         | DuckDB            | Star schema (fact constellation)|
| Monitoring      | Grafana 10.2      | DE dashboards                  |
| BI              | Power BI Desktop  | SDI and INV dashboards         |
| API Controller  | FastAPI            | Pipeline automation            |
| Containerization| Docker Compose     | Full stack deployment          |

## Prerequisites

- Docker Desktop with at least 8 GB RAM
- Ports 8080, 8000, 3000, 5433, 5434 available
- Power BI Desktop to open `powerbi/SDI_INV.pbix`

## How to Run

```bash
git clone https://github.com/khadijaasajid/clarity-pharma-dwh.git
cd clarity-pharma-dwh/clarity-pharma-dwh
docker compose up -d --build
```

Wait about 2 minutes for all services to start.

| Service              | URL                          | Credentials   |
|----------------------|------------------------------|---------------|
| Airflow Webserver    | http://localhost:8080         | admin / admin |
| Pipeline Controller  | http://localhost:8000/docs    | (none)        |
| Grafana Dashboards   | http://localhost:3000         | admin / admin |

**Turn on the inventory chain** (off by default). Set it to `false` to run SDI only:

```bash
docker compose exec airflow-scheduler airflow variables set run_inv true
```

**Run the pipeline:** in the Pipeline Controller (http://localhost:8000/docs), call **POST /pipeline/reset-and-automate**. It wipes the SDI staging tables, metrics and DuckDB, then loads baseline (2023 to 2025) immediately, batch_1 (H1 2026) after 3 minutes and batch_2 (H2 2026) after 5 more minutes. The INV staging tables are kept, so the chain rebuilds the INV mart for each wave.

```
dag_00 (generate) -> dag_01 (ingest) -> dag_02 (transform) -> dag_03 (query)
                                                                  |  run_inv = true
                     dag_04 (INV ingest) -> dag_05 (INV transform) -> dag_06 (re-key + KPIs)

dag_04_inv_daily_extract (@daily) -> dag_04 -> dag_05 -> dag_06
```

INV DAGs can also be triggered alone from Airflow with `{"batch_folder": "baseline"}`, then `batch_1`, then `batch_2`.

**Monitor** in Airflow (localhost:8080), at GET http://localhost:8000/pipeline/status, and in Grafana (localhost:3000).

**Verify INV** (read-only, run when no DAG is running):

```bash
docker compose exec airflow-scheduler python /opt/airflow/scripts/verify_dag06.py
```

`verify_dag04.py`, `verify_dag05.py`, `verify_inv_chain.py`, `verify_step6.py` and `check_shared_dims.py` run the same way.

**Stop:** `docker compose down`

## Phase 2 DAGs

| DAG | What it does |
|-----|--------------|
| `dag_04_inv_ingestion` | Builds `data/inv/<wave>`, runs source checks, and loads files 02, 03 and 04 into `inv_manufacturing`, `inv_deliveries` and `inv_warehouse_snapshot`. Insert only; bad rows go to `rejected_rows`. |
| `dag_05_inv_transform` | Builds the INV dimensions and facts in DuckDB, then runs data quality checks. |
| `dag_06_inv_rekey_kpis` | Re-matches MedicineSK / DateSK after each dag_02 rebuild, builds 5 Power BI views, runs 10 timed KPI queries, and exports CSVs and month-partitioned Parquet to `data/exports/inv/`. |
| `dag_04_inv_daily_extract` | Runs @daily and starts dag_04 for the next wave not yet loaded. Skips the day if another DAG is running. |

## SDI Star Schema (Phase 1)

- **Facts:** FactPharmacySales, FactHospitalDemand
- **Dimensions:** DimMedicine (SCD Type 2 for price changes), DimPharmacy, DimHospital, DimLocation, DimDate (role playing), DimSalesProfile (junk)

## INV Star Schema (Phase 2)

- **Facts:** FactInventorySnapshot (lot x day), FactStockPosition (warehouse x medicine x day), FactReplenishment (shipment line)
- **Dimensions:** DimWarehouse, DimStorageZone (snowflaked off DimWarehouse), DimProductionBatch, DimCarrier, DimInventoryProfile (junk), DimDeliveryProfile (junk), DimStockStatus (Stocked out, Critical, Reorder, Healthy, Overstock)
- **Shared with SDI:** DimMedicine, DimDate
- **Views for Power BI:** `vw_inv_stock_position`, `vw_inv_expiry_risk`, `vw_inv_warehouse_ops`, `vw_inv_replenishment`, `vw_inv_monthly_kpis`

## Grafana Dashboards

SDI is shown in blue and Inventory in amber.

1. **Batch Ingestion**: batches, rows, throughput, load times and success rate for SDI and Inventory, plus inventory data checks, rejected rows and KPI query times
2. **Storage**: row counts, date coverage, storage size and DuckDB star schema rows by table
3. **Query Performance**: queries run, success and error rates, execution times by mart
4. **Streaming Ingestion**: records, data quality violations, throughput and latency for streaming data

## Power BI Dashboards

`powerbi/SDI_INV.pbix` has 7 pages:

| SDI | INV |
|-----|-----|
| Sales and Demand Analysis | Inventory Management |
| Fast and Slow Moving Medicines | Stockout vs Overstock |
| Expiry Risk Analysis | Near-Expiry Risk |
| | FEFO & Replenishment |

Findings are written up in `report/Phase.1.BI.Report.pdf` (SDI) and `report/Phase.2.Report.pdf` (INV).
