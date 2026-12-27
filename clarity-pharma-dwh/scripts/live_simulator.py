"""
24/7 live simulator (Phase 4)
=============================
Acts like a small live pharma company. Five threads run at the same time and
keep writing new data to PostgreSQL, until you stop them:

  manufacturing   starts medicine batches, tests them, releases or rejects them
  shipments       sends released batches to warehouses, and stock to pharmacies
  stock           saves how many packs every warehouse has, every 30 seconds
  sales           sells packs in the pharmacies, about one sale a second
  sensors         temperature and humidity of cold rooms and trucks, every 5 seconds

The five streams are linked: a batch that is released gets shipped, a delivery
adds stock, a sale takes stock away, and low stock starts a new delivery or batch.
Time is shortened, so there is something to see: a batch takes 1 to 2 minutes,
a delivery 1 to 3 minutes. Quantities are small for the same reason.

Commands (from the project folder, with Docker running):
  docker exec clarity-pipeline-api python live_simulator.py start
  docker exec clarity-pipeline-api python live_simulator.py status
  docker exec clarity-pipeline-api python live_simulator.py stop

What it touches:
  * Only its own tables, in their own schema "sim" of the staging database.
    The tables of the three marts, the DuckDB file and the data folder are not used.
  * Nothing is ever deleted. After a stop, start carries on where it stopped.
  * It stops by itself when its tables reach 1 GB. To go on after that:
    live_simulator.py start --max-mb 2000
"""

import argparse
import logging
import math
import os
import random
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

import psycopg2
from psycopg2.extras import execute_values

DB = os.environ.get("STAGING_DB_CONN", "postgresql+psycopg2://staging:staging@postgres-staging:5432/staging"
                    ).replace("postgresql+psycopg2://", "postgresql://")
LOG_FILE = "/tmp/live_simulator.log"
LOCK_KEY = 411024                       # makes sure only one simulator runs at a time
DEFAULT_MAX_MB = 1000
PKR_PER_USD = 280
STREAMS = ["manufacturing", "shipments", "stock", "sales", "sensors"]

# ── The company. Names and prices come from the project's own dataset ──
# MedicineID: (name, retail price in USD, needs a cold room, how often it is bought)
MEDICINES = {
    "MED001": ("Metformin", 2.90, False, 5), "MED003": ("Sitagliptin", 19.14, False, 3),
    "MED010": ("Amlodipine", 3.17, False, 4), "MED015": ("Atorvastatin", 5.41, False, 4),
    "MED019": ("Salbutamol", 11.22, False, 3), "MED020": ("Budesonide", 17.82, False, 2),
    "MED007": ("Insulin Glargine", 50.16, True, 3), "MED009": ("Semaglutide", 121.44, True, 1),
}
COLD_WAREHOUSE = "WH006"
WAREHOUSES = {"WH001": "Northeast", "WH002": "Midwest", "WH003": "Southern", "WH004": "Western",
              "WH005": "Southeast", COLD_WAREHOUSE: "Cold Chain Hub"}
# PharmacyID: (name, its warehouse for normal medicines). Cold medicines come from WH006.
PHARMACIES = {
    "PHR005": ("Clarity Medical Center Pharmacy 05", "WH001"), "PHR019": ("WellSpring Pharmacy 19", "WH001"),
    "PHR002": ("Clarity Medical Center Pharmacy 02", "WH002"), "PHR047": ("Community Care Pharmacy 47", "WH002"),
    "PHR010": ("Clarity Medical Center Pharmacy 10", "WH003"), "PHR018": ("WellSpring Pharmacy 18", "WH003"),
    "PHR012": ("Clarity Medical Center Pharmacy 12", "WH004"), "PHR014": ("WellSpring Pharmacy 14", "WH004"),
    "PHR052": ("Community Care Pharmacy 52", "WH005"), "PHR021": ("WellSpring Pharmacy 21", "WH005"),
}
PLANTS = ["PLT01", "PLT02", "PLT03", "PLT04"]
TRUCKS = [f"TRUCK-{i:02d}" for i in range(1, 10)]
COLD_TRUCKS = [f"COLD-TRUCK-{i:02d}" for i in range(1, 5)]
ZONES = [f"{w}-AMB-01" for w in WAREHOUSES if w != COLD_WAREHOUSE] + ["WH006-COLD-01", "WH006-COLD-02"]

WAREHOUSE_TARGET = {False: 700, True: 350}      # packs of one medicine in all warehouses together
MAX_BATCHES = 5                                 # batches being made or tested at the same time
PHARMACY_REORDER = 20                           # a pharmacy with fewer packs gets a delivery

DDL = """
CREATE SCHEMA IF NOT EXISTS sim;
CREATE SEQUENCE IF NOT EXISTS sim.batch_seq;
CREATE SEQUENCE IF NOT EXISTS sim.shipment_seq;
CREATE SEQUENCE IF NOT EXISTS sim.sale_seq;

CREATE TABLE IF NOT EXISTS sim.batches (
  "BatchID" TEXT PRIMARY KEY DEFAULT 'SIM-B-' || lpad(nextval('sim.batch_seq')::text, 7, '0'),
  "MedicineID" TEXT NOT NULL, "MedicineName" TEXT NOT NULL, "PlantID" TEXT NOT NULL, "WarehouseID" TEXT NOT NULL,
  "PlannedPacks" INTEGER NOT NULL, "ReleasedPacks" INTEGER,
  "Status" TEXT NOT NULL,              -- In production, Quality check, Released, Shipped, Rejected
  "StartedAt" TIMESTAMPTZ NOT NULL DEFAULT now(), "MadeAt" TIMESTAMPTZ NOT NULL,
  "TestedAt" TIMESTAMPTZ NOT NULL, "ReleasedAt" TIMESTAMPTZ);
CREATE INDEX IF NOT EXISTS ix_sim_batches_open ON sim.batches ("Status")
  WHERE "Status" IN ('In production', 'Quality check', 'Released');
CREATE INDEX IF NOT EXISTS ix_sim_batches_started ON sim.batches ("StartedAt");
CREATE INDEX IF NOT EXISTS ix_sim_batches_released ON sim.batches ("ReleasedAt");

CREATE TABLE IF NOT EXISTS sim.shipments (
  "ShipmentID" TEXT PRIMARY KEY DEFAULT 'SIM-S-' || lpad(nextval('sim.shipment_seq')::text, 8, '0'),
  "FromID" TEXT NOT NULL, "ToID" TEXT NOT NULL, "BatchID" TEXT, "MedicineID" TEXT NOT NULL,
  "MedicineName" TEXT NOT NULL, "Packs" INTEGER NOT NULL, "DamagedPacks" INTEGER NOT NULL DEFAULT 0,
  "VehicleID" TEXT NOT NULL, "Status" TEXT NOT NULL,       -- On the road, Delivered
  "DispatchedAt" TIMESTAMPTZ NOT NULL DEFAULT now(), "PromisedAt" TIMESTAMPTZ NOT NULL,
  "ArrivesAt" TIMESTAMPTZ NOT NULL, "DeliveredAt" TIMESTAMPTZ);
CREATE UNIQUE INDEX IF NOT EXISTS ux_sim_vehicle_busy ON sim.shipments ("VehicleID") WHERE "Status" = 'On the road';
CREATE INDEX IF NOT EXISTS ix_sim_shipments_dispatched ON sim.shipments ("DispatchedAt");
CREATE INDEX IF NOT EXISTS ix_sim_shipments_delivered ON sim.shipments ("DeliveredAt");

CREATE TABLE IF NOT EXISTS sim.stock (                     -- packs on the shelf right now
  "LocationID" TEXT, "MedicineID" TEXT, "MedicineName" TEXT NOT NULL,
  "OpeningPacks" INTEGER NOT NULL, "Packs" INTEGER NOT NULL CHECK ("Packs" >= 0),
  PRIMARY KEY ("LocationID", "MedicineID"));

CREATE TABLE IF NOT EXISTS sim.stock_snapshots (
  "SnapshotAt" TIMESTAMPTZ, "WarehouseID" TEXT, "MedicineID" TEXT, "Packs" INTEGER NOT NULL,
  PRIMARY KEY ("SnapshotAt", "WarehouseID", "MedicineID"));

CREATE TABLE IF NOT EXISTS sim.sales (
  "SaleID" TEXT PRIMARY KEY DEFAULT 'SIM-SALE-' || lpad(nextval('sim.sale_seq')::text, 9, '0'),
  "SoldAt" TIMESTAMPTZ NOT NULL DEFAULT now(), "PharmacyID" TEXT NOT NULL, "PharmacyName" TEXT NOT NULL,
  "MedicineID" TEXT NOT NULL, "MedicineName" TEXT NOT NULL, "Packs" INTEGER NOT NULL,
  "UnitPricePKR" NUMERIC(12,2) NOT NULL, "DiscountPct" INTEGER NOT NULL,
  "NetSalesPKR" NUMERIC(14,2) NOT NULL, "PaymentMethod" TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS ix_sim_sales_time ON sim.sales ("SoldAt");

CREATE TABLE IF NOT EXISTS sim.sensor_readings (
  "ReadAt" TIMESTAMPTZ NOT NULL, "DeviceID" TEXT, "AssetType" TEXT NOT NULL, "ShipmentID" TEXT,
  "TemperatureC" NUMERIC(5,2) NOT NULL, "HumidityPct" NUMERIC(5,2) NOT NULL,
  "MinTempC" SMALLINT NOT NULL, "MaxTempC" SMALLINT NOT NULL, "OutOfRange" BOOLEAN NOT NULL,
  PRIMARY KEY ("ReadAt", "DeviceID"));

CREATE TABLE IF NOT EXISTS sim.events_per_minute (         -- how much every stream wrote
  "Minute" TIMESTAMPTZ, "Stream" TEXT, "Events" INTEGER NOT NULL, PRIMARY KEY ("Minute", "Stream"));
CREATE TABLE IF NOT EXISTS sim.streams (
  "Stream" TEXT PRIMARY KEY, "LastBeat" TIMESTAMPTZ NOT NULL, "Events" BIGINT NOT NULL,
  "Errors" INTEGER NOT NULL DEFAULT 0, "LastError" TEXT);
CREATE TABLE IF NOT EXISTS sim.control (                   -- one row: is it running, should it stop
  "Id" INTEGER PRIMARY KEY CHECK ("Id" = 1), "Status" TEXT NOT NULL, "StopRequested" BOOLEAN NOT NULL,
  "StartedAt" TIMESTAMPTZ, "LastBeat" TIMESTAMPTZ, "StoppedAt" TIMESTAMPTZ, "StopReason" TEXT);
INSERT INTO sim.control ("Id", "Status", "StopRequested") VALUES (1, 'Stopped', false) ON CONFLICT DO NOTHING;
"""

STOP = threading.Event()
log = logging.getLogger("simulator")


def connect(name):
    return psycopg2.connect(DB, connect_timeout=10, application_name=f"live_simulator_{name}",
                            options="-c synchronous_commit=off -c lock_timeout=10s -c statement_timeout=30s")


def now():
    return datetime.now(timezone.utc)


def after(seconds):
    return now() + timedelta(seconds=seconds)


# ══════════════════════════════════════════════
# The five streams. Each function does one round of work and returns
# how many events it wrote. One round = one transaction.
# ══════════════════════════════════════════════
def manufacturing(cur):
    events = 0
    # 1. batches that are made go to the quality check
    cur.execute("""UPDATE sim.batches SET "Status" = 'Quality check'
                   WHERE "Status" = 'In production' AND "MadeAt" <= now()""")
    events += cur.rowcount
    # 2. tested batches are released (about 96%) or rejected
    cur.execute("""SELECT "BatchID", "PlannedPacks" FROM sim.batches
                   WHERE "Status" = 'Quality check' AND "TestedAt" <= now()""")
    for batch, planned in cur.fetchall():
        ok = random.random() < 0.96
        packs = round(planned * random.uniform(0.95, 1.0)) if ok else 0
        cur.execute("""UPDATE sim.batches SET "Status" = %s, "ReleasedPacks" = %s, "ReleasedAt" = now()
                       WHERE "BatchID" = %s""", ("Released" if ok else "Rejected", packs, batch))
        events += 1
    # 3. start a batch of the medicine that is shortest, if it is below its target
    cur.execute("""SELECT COUNT(*) FROM sim.batches WHERE "Status" IN ('In production', 'Quality check')""")
    open_batches = cur.fetchone()[0]
    if open_batches >= MAX_BATCHES:
        return events
    cur.execute("""
        SELECT "MedicineID", loc, SUM(packs) FROM (
          SELECT "MedicineID", "LocationID" AS loc, "Packs" AS packs FROM sim.stock WHERE "LocationID" LIKE 'WH%'
          UNION ALL SELECT "MedicineID", "WarehouseID", COALESCE("ReleasedPacks", "PlannedPacks") FROM sim.batches
            WHERE "Status" IN ('In production', 'Quality check', 'Released')
          UNION ALL SELECT "MedicineID", "ToID", "Packs" FROM sim.shipments
            WHERE "Status" = 'On the road' AND "ToID" LIKE 'WH%') x GROUP BY 1, 2""")
    per_place = {}
    for med, place, packs in cur.fetchall():
        per_place.setdefault(med, {})[place] = int(packs)
    fill = {m: sum(p.values()) / WAREHOUSE_TARGET[MEDICINES[m][2]] for m, p in per_place.items()}
    med = min(fill, key=fill.get)
    if fill[med] < (1 if open_batches else 1.2):            # the plants are never idle for long
        made = random.uniform(60, 120)
        cur.execute("""INSERT INTO sim.batches ("MedicineID", "MedicineName", "PlantID", "WarehouseID",
                         "PlannedPacks", "Status", "MadeAt", "TestedAt")
                       VALUES (%s, %s, %s, %s, %s, 'In production', %s, %s)""",
                    (med, MEDICINES[med][0], random.choice(PLANTS), min(per_place[med], key=per_place[med].get),
                     random.randrange(100, 161, 10), after(made), after(made + random.uniform(15, 30))))
        events += 1
    return events


def shipments(cur):
    events = 0
    # 1. trucks that have arrived: the packs go into stock
    cur.execute("""SELECT "ShipmentID", "ToID", "MedicineID", "Packs" FROM sim.shipments
                   WHERE "Status" = 'On the road' AND "ArrivesAt" <= now()""")
    for ship, to, med, packs in cur.fetchall():
        damaged = random.randint(1, 3) if random.random() < 0.05 else 0
        cur.execute("""UPDATE sim.shipments SET "Status" = 'Delivered', "DeliveredAt" = now(), "DamagedPacks" = %s
                       WHERE "ShipmentID" = %s""", (damaged, ship))
        cur.execute('UPDATE sim.stock SET "Packs" = "Packs" + %s WHERE "LocationID" = %s AND "MedicineID" = %s',
                    (packs - damaged, to, med))
        events += 1

    cur.execute("""SELECT "VehicleID" FROM sim.shipments WHERE "Status" = 'On the road'""")
    busy = {r[0] for r in cur.fetchall()}

    def send(from_id, to, med, packs, batch=None):
        free = [t for t in (COLD_TRUCKS if MEDICINES[med][2] else TRUCKS) if t not in busy]
        if not free:
            return False
        truck = random.choice(free)
        if batch:
            cur.execute("""UPDATE sim.batches SET "Status" = 'Shipped' WHERE "BatchID" = %s""", (batch,))
        else:
            cur.execute("""UPDATE sim.stock SET "Packs" = "Packs" - %s
                           WHERE "LocationID" = %s AND "MedicineID" = %s AND "Packs" >= %s""",
                        (packs, from_id, med, packs))
            if cur.rowcount == 0:
                return False
        trip = random.uniform(60, 150)
        late = random.uniform(15, 40) if random.random() < 0.08 else 0
        cur.execute("""INSERT INTO sim.shipments ("FromID", "ToID", "BatchID", "MedicineID", "MedicineName", "Packs",
                         "VehicleID", "Status", "PromisedAt", "ArrivesAt")
                       VALUES (%s, %s, %s, %s, %s, %s, %s, 'On the road', %s, %s)""",
                    (from_id, to, batch, med, MEDICINES[med][0], packs, truck, after(trip + 5), after(trip + late)))
        busy.add(truck)
        return True

    # 2. released batches go from the plant to their warehouse
    cur.execute("""SELECT "PlantID", "WarehouseID", "MedicineID", "ReleasedPacks", "BatchID" FROM sim.batches
                   WHERE "Status" = 'Released' ORDER BY "ReleasedAt" LIMIT 2""")
    for row in cur.fetchall():
        events += send(*row)
    # 3. pharmacies that run low get a delivery from their warehouse, the emptiest one first
    cur.execute("""
        SELECT s."LocationID", s."MedicineID" FROM sim.stock s
        WHERE s."LocationID" LIKE 'PHR%%' AND s."Packs" < %s AND NOT EXISTS (
          SELECT 1 FROM sim.shipments h WHERE h."Status" = 'On the road'
            AND h."ToID" = s."LocationID" AND h."MedicineID" = s."MedicineID")
        ORDER BY s."Packs", random() LIMIT 6""", (PHARMACY_REORDER,))
    sent = 0
    for pharmacy, med in cur.fetchall():
        warehouse = COLD_WAREHOUSE if MEDICINES[med][2] else PHARMACIES[pharmacy][1]
        if sent < 1 and send(warehouse, pharmacy, med, random.randrange(35, 61, 5)):
            sent += 1
    return events + sent


def stock(cur):
    cur.execute("""INSERT INTO sim.stock_snapshots SELECT now(), "LocationID", "MedicineID", "Packs"
                   FROM sim.stock WHERE "LocationID" LIKE 'WH%'""")
    return cur.rowcount


def sales(cur):
    for _ in range(5):                                      # an empty shelf: the next customer tries
        pharmacy = random.choice(list(PHARMACIES))
        med = random.choices(list(MEDICINES), [m[3] for m in MEDICINES.values()])[0]
        packs = random.choices([1, 2, 3, 4, 5], [30, 28, 20, 12, 10])[0]
        cur.execute("""UPDATE sim.stock SET "Packs" = "Packs" - %s
                       WHERE "LocationID" = %s AND "MedicineID" = %s AND "Packs" >= %s""",
                    (packs, pharmacy, med, packs))
        if cur.rowcount == 0:
            continue
        name, usd = MEDICINES[med][:2]
        price = round(usd * PKR_PER_USD, 2)
        discount = random.choice([5, 10, 15]) if random.random() < 0.15 else 0
        cur.execute("""INSERT INTO sim.sales ("PharmacyID", "PharmacyName", "MedicineID", "MedicineName", "Packs",
                         "UnitPricePKR", "DiscountPct", "NetSalesPKR", "PaymentMethod")
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                    (pharmacy, PHARMACIES[pharmacy][0], med, name, packs, price, discount,
                     round(packs * price * (1 - discount / 100), 2),
                     random.choices(["Card", "Cash", "Insurance claim", "Digital wallet"], [36, 28, 28, 8])[0]))
        return 1
    return 0


class Sensor:
    """One temperature logger. Now and then a cooling problem pushes it out of range for about a minute."""

    def __init__(self, cold):
        self.low, self.high, self.normal, self.noise = (2, 8, 5.0, 0.12) if cold else (15, 25, 20.0, 0.18)
        self.normal += random.uniform(-0.8, 0.8)
        self.temp, self.humidity = self.normal, random.uniform(42, 55)
        self.target, self.problem_until = self.normal, 0.0

    def read(self):
        t = time.monotonic()
        if t > self.problem_until:
            self.target = self.normal
            if random.random() < 0.002:
                self.problem_until = t + random.uniform(45, 90)
                self.target = random.choice([self.high + random.uniform(1.5, 4), self.high + random.uniform(1.5, 4),
                                             self.low - random.uniform(1.0, 2.5)])
        self.temp += (self.target - self.temp) * 0.2 + random.gauss(0, self.noise)
        self.humidity = min(64, max(35, self.humidity + random.gauss(0, 0.4)))
        temp = round(self.temp, 2)
        return temp, round(self.humidity, 2), self.low, self.high, not self.low <= temp <= self.high


SENSORS = {}


def sensors(cur):
    cur.execute("""SELECT "VehicleID", "ShipmentID" FROM sim.shipments WHERE "Status" = 'On the road'""")
    trucks = cur.fetchall()
    at = now()
    rows = [(at, zone, "Warehouse zone", None) for zone in ZONES] + [(at, v, "Truck", s) for v, s in trucks]
    # a truck that is parked starts its next trip with a fresh sensor
    for device in set(SENSORS) - {r[1] for r in rows}:
        SENSORS.pop(device)
    full = [r + SENSORS.setdefault(r[1], Sensor("COLD" in r[1])).read() for r in rows]
    execute_values(cur, "INSERT INTO sim.sensor_readings VALUES %s", full)
    return len(full)


def sales_pause():
    """About one sale a second by day, half of that at night (Pakistan time)."""
    hour = (now() + timedelta(hours=5)).hour
    rate = 0.55 + 0.6 * max(0.0, math.sin(math.pi * (hour - 6) / 18))
    return min(4.0, max(0.15, random.expovariate(rate)))


WORK = {"manufacturing": (manufacturing, lambda: 2), "shipments": (shipments, lambda: 2), "stock": (stock, lambda: 30),
        "sales": (sales, sales_pause), "sensors": (sensors, lambda: 5)}


# ══════════════════════════════════════════════
# Running
# ══════════════════════════════════════════════
def run_stream(name):
    """The body of one thread. After a database problem it waits, connects again and goes on."""
    work, pause = WORK[name]
    con, fails, note = None, 0, None
    while not STOP.is_set():
        t0 = time.monotonic()
        try:
            if con is None:
                con = connect(name)
            with con, con.cursor() as cur:                  # one transaction: all of the round or none of it
                n = work(cur)
                cur.execute("""INSERT INTO sim.streams VALUES (%s, now(), %s, %s, %s) ON CONFLICT ("Stream") DO UPDATE
                               SET "LastBeat" = now(), "Events" = streams."Events" + EXCLUDED."Events",
                                   "Errors" = streams."Errors" + EXCLUDED."Errors",
                                   "LastError" = COALESCE(EXCLUDED."LastError", streams."LastError")""",
                            (name, n, fails, note))
                if n:
                    cur.execute("""INSERT INTO sim.events_per_minute VALUES (date_trunc('minute', now()), %s, %s)
                                   ON CONFLICT ("Minute", "Stream") DO UPDATE
                                   SET "Events" = events_per_minute."Events" + EXCLUDED."Events" """, (name, n))
            fails, note = 0, None
        except Exception as e:
            cause = e.__context__ or e                      # the first problem, not the closed connection after it
            fails, note = fails + 1, f"{type(cause).__name__}: {cause}".strip()[:300]
            log.warning("%s: %s (try %d, going on)", name, note, fails)
            if con is not None:
                con.close()
                con = None
            STOP.wait(min(30, 2 ** fails))
            continue
        STOP.wait(max(0.05, pause() - (time.monotonic() - t0)))
    if con is not None:
        con.close()


def take_lock(con):
    with con.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,))
        return cur.fetchone()[0]


def open_locked():
    """A connection that holds the 'only one simulator' lock, or None if another one has it."""
    con = connect("main")
    con.autocommit = True
    if take_lock(con):
        return con
    con.close()
    return None


def size_mb(cur):
    cur.execute("""SELECT COALESCE(SUM(pg_total_relation_size(c.oid)), 0) / 1048576.0 FROM pg_class c
                   JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'sim' AND c.relkind = 'r'""")
    return float(cur.fetchone()[0])


def prepare(con):
    """Creates the tables and the opening stock. Does nothing where they exist already."""
    with con.cursor() as cur:
        cur.execute(DDL)
        rows = []
        for med, (name, _, cold, _) in MEDICINES.items():
            places = [COLD_WAREHOUSE] if cold else [w for w in WAREHOUSES if w != COLD_WAREHOUSE]
            for w in places:
                packs = random.randint(250, 350) if cold else random.randint(90, 180)
                rows.append((w, med, name, packs, packs))
            for p in PHARMACIES:
                packs = random.randint(16, 75)
                rows.append((p, med, name, packs, packs))
        execute_values(cur, "INSERT INTO sim.stock VALUES %s ON CONFLICT DO NOTHING", rows)


def run(max_mb):
    con = open_locked()
    if con is None:
        log.error("The simulator is already running.")
        return 1
    prepare(con)
    with con.cursor() as cur:
        used = size_mb(cur)
        if used >= max_mb:
            log.error("Its tables use %.0f MB, the limit is %d MB. To go on: start --max-mb %d",
                      used, max_mb, int(used) + 1000)
            return 1
        cur.execute("""UPDATE sim.control SET "Status" = 'Running', "StopRequested" = false, "StartedAt" = now(),
                       "LastBeat" = now(), "StoppedAt" = NULL, "StopReason" = NULL""")
    threads = [threading.Thread(target=run_stream, args=(n,), name=n, daemon=True) for n in STREAMS]
    for t in threads:
        t.start()
    log.info("Running: %s", ", ".join(STREAMS))

    reason, next_size = None, time.monotonic() + 60
    while reason is None and not STOP.is_set():
        STOP.wait(2)
        try:
            if con is None:
                con = open_locked()
                if con is None:
                    reason = "another simulator took over"
                    break
                log.info("Connected to the database again")
            with con.cursor() as cur:
                cur.execute('UPDATE sim.control SET "LastBeat" = now() RETURNING "StopRequested"')
                if cur.fetchone()[0]:
                    reason = "stopped by the stop command"
                elif time.monotonic() > next_size:
                    next_size = time.monotonic() + 60
                    if size_mb(cur) >= max_mb:
                        reason = f"its tables reached the limit of {max_mb} MB"
        except psycopg2.Error as e:
            log.warning("main: %s (trying again)", str(e).strip()[:200])
            if con is not None:
                con.close()
                con = None
            STOP.wait(5)
    STOP.set()
    for t in threads:
        t.join(timeout=40)
    reason = reason or "stopped from outside"
    log.info("Stopped: %s", reason)
    if con is not None and reason != "another simulator took over":
        with con.cursor() as cur:
            cur.execute("""UPDATE sim.control SET "Status" = 'Stopped', "StoppedAt" = now(), "StopReason" = %s""",
                        (reason,))
        con.close()                                         # gives the lock back
    return 0


# ══════════════════════════════════════════════
# Commands
# ══════════════════════════════════════════════
def is_running():
    con = open_locked()
    if con is None:
        return True
    con.close()
    return False


def start(max_mb):
    """Starts the simulator in the background and waits until all five streams have written something."""
    if is_running():
        print("The simulator is already running.")
        return 0
    with open(LOG_FILE, "a") as out:
        where = out.tell()
        child = subprocess.Popen([sys.executable, os.path.abspath(__file__), "run", "--max-mb", str(max_mb)],
                                 stdin=subprocess.DEVNULL, stdout=out, stderr=out, start_new_session=True)
    con = connect("start")
    con.autocommit = True
    working = []
    for _ in range(30):
        time.sleep(1)
        if child.poll() is not None:
            break
        with con.cursor() as cur:
            cur.execute("SELECT to_regclass('sim.streams') IS NOT NULL")
            if cur.fetchone()[0]:
                cur.execute("""SELECT "Stream" FROM sim.streams WHERE "LastBeat" >=
                               (SELECT "StartedAt" FROM sim.control WHERE "Status" = 'Running')""")
                working = [r[0] for r in cur.fetchall()]
        if len(working) == len(STREAMS):
            print("The simulator is running. All 5 streams are writing data.")
            return 0
    con.close()
    with open(LOG_FILE) as f:
        f.seek(where)
        print("The simulator did not start properly." if child.poll() is not None else
              f"Only {len(working)} of 5 streams are writing so far.")
        print(f.read()[-1500:])
    return 1


def stop():
    if not is_running():
        print("The simulator is not running.")
        return 0
    with connect("stop") as con, con.cursor() as cur:
        cur.execute('UPDATE sim.control SET "StopRequested" = true')
    for _ in range(60):
        time.sleep(1)
        if not is_running():
            print("The simulator has stopped. Its data is kept, and start carries on from here.")
            return 0
    print("It has not stopped yet. Try the status command in a minute.")
    return 1


def status():
    running = is_running()
    with connect("status") as con, con.cursor() as cur:
        cur.execute("SELECT to_regclass('sim.control') IS NOT NULL")
        if not cur.fetchone()[0]:
            print("The simulator has never been started.")
            return 0
        cur.execute('SELECT "StopReason" FROM sim.control')
        reason = cur.fetchone()[0]
        print("Running" if running else f"Not running ({reason or 'it ended without the stop command'})")
        cur.execute("""SELECT "Stream", "Events", EXTRACT(EPOCH FROM now() - "LastBeat")::int, "Errors", "LastError"
                       FROM sim.streams ORDER BY 1""")
        for name, events, ago, errors, last in cur.fetchall():
            print(f"  {name:<14} {events:>10,} events, last sign of life {ago:,} s ago"
                  + (f"\n{'':17}went on after {errors} errors, the last one: {last.splitlines()[0]}" if errors else ""))
        print(f"  Size of its tables: {size_mb(cur):.0f} MB")
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="24/7 live simulator")
    ap.add_argument("command", choices=["start", "stop", "status", "run"],
                    help="run = like start, but in this window (Ctrl+C stops it)")
    ap.add_argument("--max-mb", type=int, default=DEFAULT_MAX_MB, help="stop when its tables reach this size")
    a = ap.parse_args()
    try:
        if a.command == "run":
            import signal
            logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%d/%m %H:%M:%S")
            for s in (signal.SIGINT, signal.SIGTERM):
                signal.signal(s, lambda *_: STOP.set())
            sys.exit(run(a.max_mb))
        sys.exit({"start": lambda: start(a.max_mb), "stop": stop, "status": status}[a.command]())
    except psycopg2.OperationalError as e:
        print(f"Cannot reach the staging database. Is Docker running? {str(e).strip()}")
        sys.exit(1)
