"""
MTA Route Information API  (FastAPI + Microsoft SQL Server)

أول ما السيرفر يشتغل:
  1) يتصل بـ SQL Server ويعمل الداتابيز لو مش موجودة
  2) لو أي feed لسه ما اتحملش: يحمّله، يحوّله CSV، ويحطه في SQL Server
  3) الـ endpoints بتقرأ من SQL Server (مش من الذاكرة)

المتطلبات:
    pip install fastapi uvicorn requests pyodbc
    + تثبيت Microsoft ODBC Driver for SQL Server (17 أو 18)

التشغيل:
    python route.py

إعدادات SQL Server عن طريق environment variables (أو القيم الافتراضية تحت):
    MSSQL_SERVER      (default: localhost)      مثال instance: localhost\\SQLEXPRESS
    MSSQL_PORT        (اختياري - ما تستخدمهوش مع named instance)
    MSSQL_DATABASE    (default: mta)
    MSSQL_USER        (لو فاضي -> Windows Authentication)
    MSSQL_PASSWORD
    MSSQL_DRIVER      (default: ODBC Driver 18 for SQL Server)
    MSSQL_TRUST_CERT  (default: yes)
    MSSQL_FAST_EXECUTEMANY (default: 1)
"""

import csv
import os
import threading
import zipfile
from contextlib import asynccontextmanager
from itertools import groupby
from pathlib import Path

import pyodbc
import requests
from fastapi import FastAPI, HTTPException

# ==========================================
# CONFIGURATION
# ==========================================

DATA_DIR = Path("mta_data")
ZIP_DIR = DATA_DIR / "zips"
CSV_DIR = DATA_DIR / "csv"

MSSQL_SERVER = os.getenv("MSSQL_SERVER", "localhost")
MSSQL_PORT = os.getenv("MSSQL_PORT", "")
MSSQL_USER = os.getenv("MSSQL_USER", "")
MSSQL_PASSWORD = os.getenv("MSSQL_PASSWORD", "")
MSSQL_DRIVER = os.getenv("MSSQL_DRIVER", "ODBC Driver 18 for SQL Server")
MSSQL_TRUST_CERT = os.getenv("MSSQL_TRUST_CERT", "yes")
FAST_EXECUTEMANY = os.getenv("MSSQL_FAST_EXECUTEMANY", "1") == "1"
DB_NAME = os.getenv("MSSQL_DATABASE", "mta")

FEEDS = {
    "SUBWAY": "https://rrgtfsfeeds.s3.amazonaws.com/gtfs_supplemented.zip",
    "LIRR": "https://rrgtfsfeeds.s3.amazonaws.com/gtfslirr.zip",
    "MNR": "https://rrgtfsfeeds.s3.amazonaws.com/gtfsmnr.zip",
}

# Source groups from your Excel file
SOURCE_GROUPS = {
    "NUMBERED": {"1", "2", "3", "4", "5", "6", "7", "GS"},
    "ACE": {"A", "C", "E"},
    "BDFM": {"B", "D", "F", "M"},
    "G": {"G"},
    "JZ": {"J", "Z"},
    "NQRW": {"N", "Q", "R", "W"},
    "L": {"L"},
    "STATEN_ISLAND": {"SI"},
    "LIRR": None,
    "MNR": None,
}

CHUNK_SIZE = 20_000

# أنواع الأعمدة الرقمية (أي عمود تاني = NVARCHAR(MAX)، وأعمدة *_id = NVARCHAR(191) عشان الـ Index)
TYPE_OVERRIDES = {
    "stop_sequence": "INT",
    "direction_id": "INT",
    "route_type": "INT",
    "stop_lat": "FLOAT",
    "stop_lon": "FLOAT",
    "shape_pt_lat": "FLOAT",
    "shape_pt_lon": "FLOAT",
    "shape_pt_sequence": "INT",
}

# Indexes بعد التحميل
INDEX_DEFS = {
    "agency": [("feed", "agency_id")],
    "routes": [("feed", "route_id")],
    "stops": [("feed", "stop_id")],
    "trips": [("feed", "trip_id"), ("feed", "route_id")],
    "stop_times": [("feed", "trip_id"), ("feed", "stop_id")],
    "calendar": [("feed", "service_id")],
    "calendar_dates": [("feed", "service_id")],
    "shapes": [("feed", "shape_id")],
}

load_lock = threading.Lock()

# ==========================================
# DATABASE HELPERS
# ==========================================


def q(name):
    """Quote لاسم جدول/عمود في SQL Server"""
    return "[" + name.replace("]", "]]") + "]"


def odbc_escape(value):
    return "{" + value.replace("}", "}}") + "}"


def build_connection_string(database):
    server = MSSQL_SERVER
    if MSSQL_PORT:
        server = f"{server},{MSSQL_PORT}"

    parts = [
        f"DRIVER={{{MSSQL_DRIVER}}}",
        f"SERVER={server}",
        f"DATABASE={database}",
        f"TrustServerCertificate={MSSQL_TRUST_CERT}",
    ]

    if MSSQL_USER:
        parts.append(f"UID={odbc_escape(MSSQL_USER)}")
        parts.append(f"PWD={odbc_escape(MSSQL_PASSWORD)}")
    else:
        parts.append("Trusted_Connection=yes")

    return ";".join(parts)


def get_connection(database=None, autocommit=False):
    return pyodbc.connect(
        build_connection_string(database or DB_NAME),
        autocommit=autocommit,
    )


def fetch_all_dicts(cur):
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def fetch_one_dict(cur):
    row = cur.fetchone()
    if row is None:
        return None
    cols = [c[0] for c in cur.description]
    return dict(zip(cols, row))


def iter_dicts(cur, size=5000):
    """Streaming: بيقرأ النتيجة على دفعات بدل ما يحمّلها كلها"""
    cols = [c[0] for c in cur.description]
    while True:
        rows = cur.fetchmany(size)
        if not rows:
            break
        for row in rows:
            yield dict(zip(cols, row))


def init_database():
    # CREATE DATABASE لازم autocommit
    conn = get_connection(database="master", autocommit=True)
    try:
        cur = conn.cursor()
        cur.execute(
            f"IF DB_ID(?) IS NULL CREATE DATABASE {q(DB_NAME)}",
            (DB_NAME,),
        )
        cur.close()
    finally:
        conn.close()

    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            IF OBJECT_ID(N'dbo.feed_status', N'U') IS NULL
            CREATE TABLE dbo.feed_status (
                feed NVARCHAR(50) NOT NULL PRIMARY KEY,
                loaded_at DATETIME2 NOT NULL
            )
            """
        )
        conn.commit()
        cur.close()
    finally:
        conn.close()


def column_type(col):
    if col in TYPE_OVERRIDES:
        return TYPE_OVERRIDES[col]
    if col == "feed" or col.endswith("_id"):
        return "NVARCHAR(191)"
    if col.endswith("_time"):
        return "NVARCHAR(16)"  # GTFS بيسمح بأوقات زي 25:10:00
    return "NVARCHAR(MAX)"


def make_converter(col):
    """بيحوّل قيمة الـ CSV (نص) للنوع المناسب للعمود"""
    col_type = column_type(col)

    if col_type == "INT":

        def conv(v):
            if v is None:
                return None
            try:
                return int(v)
            except ValueError:
                try:
                    return int(float(v))
                except ValueError:
                    return None

        return conv

    if col_type == "FLOAT":

        def conv(v):
            if v is None:
                return None
            try:
                return float(v)
            except ValueError:
                return None

        return conv

    return lambda v: v


def table_columns(conn, table):
    cur = conn.cursor()
    cur.execute(
        """
        SELECT c.name
        FROM sys.columns c
        JOIN sys.tables t ON c.object_id = t.object_id
        WHERE t.name = ? AND SCHEMA_NAME(t.schema_id) = 'dbo'
        ORDER BY c.column_id
        """,
        (table,),
    )
    cols = [r[0] for r in cur.fetchall()]
    cur.close()
    return cols


def ensure_table(conn, table, header):
    cols = table_columns(conn, table)
    cur = conn.cursor()

    if not cols:
        defs = ", ".join(
            f"{q(c)} {column_type(c)} NULL" for c in ["feed"] + header
        )
        cur.execute(f"CREATE TABLE dbo.{q(table)} ({defs})")
    else:
        for c in header:
            if c not in cols:
                cur.execute(
                    f"ALTER TABLE dbo.{q(table)} "
                    f"ADD {q(c)} {column_type(c)} NULL"
                )

    conn.commit()
    cur.close()


def create_indexes(conn):
    for table, index_list in INDEX_DEFS.items():
        cols = table_columns(conn, table)
        if not cols:
            continue

        for index_cols in index_list:
            if not all(c in cols for c in index_cols):
                continue

            index_name = f"idx_{table}_" + "_".join(index_cols)

            cur = conn.cursor()
            cur.execute(
                "SELECT 1 FROM sys.indexes "
                "WHERE name = ? AND object_id = OBJECT_ID(?)",
                (index_name, f"dbo.{q(table)}"),
            )
            exists = cur.fetchone() is not None

            if not exists:
                cur.execute(
                    f"CREATE INDEX {q(index_name)} ON dbo.{q(table)} "
                    f"({', '.join(q(c) for c in index_cols)})"
                )
            cur.close()

    conn.commit()


# ==========================================
# DOWNLOAD + ZIP -> CSV
# ==========================================


def download_feed(feed_name, force=False):
    ZIP_DIR.mkdir(parents=True, exist_ok=True)
    zip_path = ZIP_DIR / f"{feed_name.lower()}.zip"

    if zip_path.exists() and not force:
        return zip_path

    print(f"[{feed_name}] Downloading...")

    with requests.get(FEEDS[feed_name], timeout=180, stream=True) as response:
        response.raise_for_status()
        with open(zip_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                f.write(chunk)

    return zip_path


def extract_to_csv(feed_name, zip_path):
    out_dir = CSV_DIR / feed_name.lower()
    out_dir.mkdir(parents=True, exist_ok=True)

    result = {}

    with zipfile.ZipFile(zip_path) as zf:
        for name in zf.namelist():
            if not name.lower().endswith(".txt"):
                continue

            table = Path(name).stem.lower()
            data = zf.read(name)

            if data.startswith(b"\xef\xbb\xbf"):
                data = data[3:]

            csv_path = out_dir / f"{table}.csv"
            csv_path.write_bytes(data)
            result[table] = csv_path

    return result


# ==========================================
# CSV -> SQL SERVER
# ==========================================


def load_csv_into_db(conn, feed_name, table, csv_path):
    with open(csv_path, "r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f)

        try:
            header = [h.strip() for h in next(reader)]
        except StopIteration:
            return 0

        header = [h for h in header if h]
        ensure_table(conn, table, header)

        columns = ["feed"] + header
        converters = [make_converter(c) for c in header]

        sql = (
            f"INSERT INTO dbo.{q(table)} ({', '.join(q(c) for c in columns)}) "
            f"VALUES ({', '.join(['?'] * len(columns))})"
        )

        total = 0
        batch = []

        cur = conn.cursor()
        cur.fast_executemany = FAST_EXECUTEMANY

        cur.execute(f"DELETE FROM dbo.{q(table)} WHERE feed = ?", (feed_name,))

        for row in reader:
            if not row:
                continue

            row = row[: len(header)] + [""] * (len(header) - len(row))

            values = []
            for conv, v in zip(converters, row):
                v = v.strip()
                values.append(conv(v if v != "" else None))

            batch.append([feed_name] + values)

            if len(batch) >= CHUNK_SIZE:
                cur.executemany(sql, batch)
                total += len(batch)
                batch.clear()

        if batch:
            cur.executemany(sql, batch)
            total += len(batch)

        conn.commit()
        cur.close()

    return total


def is_feed_loaded(feed_name):
    conn = get_connection()
    try:
        cur = conn.cursor()
        cur.execute("SELECT 1 FROM feed_status WHERE feed = ?", (feed_name,))
        loaded = cur.fetchone() is not None
        cur.close()
        return loaded
    finally:
        conn.close()


def mark_feed_loaded(conn, feed_name):
    cur = conn.cursor()
    cur.execute(
        """
        IF EXISTS (SELECT 1 FROM feed_status WHERE feed = ?)
            UPDATE feed_status SET loaded_at = SYSDATETIME() WHERE feed = ?
        ELSE
            INSERT INTO feed_status (feed, loaded_at) VALUES (?, SYSDATETIME())
        """,
        (feed_name, feed_name, feed_name),
    )
    conn.commit()
    cur.close()


def import_feed(feed_name, force_download=False):
    zip_path = download_feed(feed_name, force=force_download)
    csv_files = extract_to_csv(feed_name, zip_path)

    conn = get_connection()
    try:
        # لو التحميل وقف في النص، الـ feed مش هيتعلّم إنه loaded
        cur = conn.cursor()
        cur.execute("DELETE FROM feed_status WHERE feed = ?", (feed_name,))
        conn.commit()
        cur.close()

        for table, csv_path in csv_files.items():
            count = load_csv_into_db(conn, feed_name, table, csv_path)
            print(f"[{feed_name}] {table}: {count:,} rows")

        create_indexes(conn)
        mark_feed_loaded(conn, feed_name)
    finally:
        conn.close()


def initialize_data(force=False):
    with load_lock:
        init_database()

        for feed_name in FEEDS:
            if not force and is_feed_loaded(feed_name):
                print(f"[{feed_name}] already in SQL Server, skipping.")
                continue

            import_feed(feed_name, force_download=force)

        print("All MTA feeds are ready in SQL Server.")


@asynccontextmanager
async def lifespan(app: FastAPI):
    initialize_data()
    yield


app = FastAPI(
    title="MTA Route Information API",
    version="3.0.0",
    lifespan=lifespan,
)

# ==========================================
# SOURCE NORMALIZATION
# ==========================================


def normalize_source(source):
    source = source.strip().upper().replace("-", "_")

    aliases = {
        "STATEN ISLAND": "STATEN_ISLAND",
        "SI": "STATEN_ISLAND",
        "SUBWAY": "NUMBERED",
        "METRO_NORTH": "MNR",
        "LONG_ISLAND": "LIRR",
    }

    return aliases.get(source, source)


def get_feed(source):
    if source in ("LIRR", "MNR"):
        return source

    return "SUBWAY"


# ==========================================
# ROUTE DETAILS (from SQL Server)
# ==========================================


def get_route_details(source, route_id):
    source = normalize_source(source)
    route_id = route_id.strip().upper()

    if source not in SOURCE_GROUPS:
        raise HTTPException(status_code=400, detail=f"Unknown source: {source}")

    allowed = SOURCE_GROUPS[source]

    if allowed is not None and route_id not in allowed:
        raise HTTPException(
            status_code=404,
            detail=f"Route {route_id} does not belong to {source}",
        )

    feed_name = get_feed(source)

    try:
        conn = get_connection()
    except pyodbc.Error as e:
        raise HTTPException(status_code=503, detail=f"Database unavailable: {e}")

    try:
        cur = conn.cursor()

        cur.execute(
            "SELECT TOP 1 * FROM routes WHERE feed = ? AND route_id = ?",
            (feed_name, route_id),
        )
        route = fetch_one_dict(cur)

        if not route:
            raise HTTPException(
                status_code=404,
                detail=f"Route {route_id} not found in {feed_name}",
            )

        # agency
        agency = None
        agency_id = route.get("agency_id")

        if agency_id is not None:
            cur.execute(
                "SELECT TOP 1 agency_name FROM agency "
                "WHERE feed = ? AND agency_id = ?",
                (feed_name, agency_id),
            )
        else:
            cur.execute(
                "SELECT TOP 1 agency_name FROM agency WHERE feed = ?",
                (feed_name,),
            )

        row = cur.fetchone()
        if row:
            agency = row[0]

        # trips
        cur.execute(
            "SELECT * FROM trips WHERE feed = ? AND route_id = ?",
            (feed_name, route["route_id"]),
        )
        trips = {t["trip_id"]: t for t in fetch_all_dicts(cur)}

        # --------------------------------------
        # BUILD ROUTE TRIP PATTERNS
        # --------------------------------------

        patterns = {}

        cur.execute(
            """
            SELECT st.trip_id, st.stop_id, st.stop_sequence,
                   st.arrival_time, st.departure_time,
                   s.stop_name, s.stop_lat, s.stop_lon
            FROM trips t
            JOIN stop_times st
              ON st.feed = t.feed AND st.trip_id = t.trip_id
            JOIN stops s
              ON s.feed = st.feed AND s.stop_id = st.stop_id
            WHERE t.feed = ? AND t.route_id = ?
            ORDER BY st.trip_id, st.stop_sequence
            """,
            (feed_name, route["route_id"]),
        )

        for trip_id, rows in groupby(iter_dicts(cur), key=lambda r: r["trip_id"]):
            rows = list(rows)
            trip = trips.get(trip_id, {})

            direction = trip.get("direction_id")
            headsign = trip.get("trip_headsign")
            stop_ids = tuple(r["stop_id"] for r in rows)

            pattern_key = (direction, headsign, stop_ids)

            if pattern_key in patterns:
                continue

            patterns[pattern_key] = {
                "trip_id": trip_id,
                "direction_id": direction,
                "destination": headsign,
                "stations_count": len(rows),
                "stations": [
                    {
                        "stop_id": r["stop_id"],
                        "station_name": r["stop_name"],
                        "latitude": r["stop_lat"],
                        "longitude": r["stop_lon"],
                        "stop_sequence": r["stop_sequence"],
                        "arrival_time": r["arrival_time"],
                        "departure_time": r["departure_time"],
                    }
                    for r in rows
                ],
            }

        cur.close()

        return {
            "source": source,
            "feed": feed_name,
            "route_id": route["route_id"],
            "route_short_name": route.get("route_short_name"),
            "route_long_name": route.get("route_long_name"),
            "route_desc": route.get("route_desc"),
            "route_type": route.get("route_type"),
            "route_color": route.get("route_color"),
            "route_text_color": route.get("route_text_color"),
            "agency": agency,
            "total_trips": len(trips),
            "total_patterns": len(patterns),
            "directions": list(patterns.values()),
        }
    finally:
        conn.close()


# ==========================================
# API ENDPOINTS
# ==========================================


@app.get("/")
def home():
    return {
        "message": "MTA Route Information API",
        "version": "3.0.0",
        "documentation": "/docs",
    }


@app.get("/api/sources")
def get_sources():
    return {
        "sources": {
            source: sorted(routes) if routes else "All routes in feed"
            for source, routes in SOURCE_GROUPS.items()
        }
    }


@app.get("/api/routes/{source}/{route_id}")
def route_information(source: str, route_id: str):
    return get_route_details(source, route_id)


@app.get("/api/status")
def status():
    """بيعرض حالة كل feed وعدد الصفوف في الجداول الأساسية"""
    try:
        conn = get_connection()
    except pyodbc.Error as e:
        raise HTTPException(status_code=503, detail=f"Database unavailable: {e}")

    try:
        cur = conn.cursor()

        cur.execute("SELECT feed, loaded_at FROM feed_status")
        loaded = {r["feed"]: str(r["loaded_at"]) for r in fetch_all_dicts(cur)}

        counts = {}
        for table in ("routes", "stops", "trips", "stop_times"):
            cur.execute(
                f"SELECT feed, COUNT(*) AS n FROM dbo.{q(table)} GROUP BY feed"
            )
            counts[table] = {r["feed"]: r["n"] for r in fetch_all_dicts(cur)}

        cur.close()
        return {"loaded_at": loaded, "row_counts": counts}
    finally:
        conn.close()


@app.post("/api/refresh")
def refresh_data():
    """بيعيد تحميل كل الـ feeds من الإنترنت ويحدّث SQL Server (ممكن ياخد وقت)"""
    initialize_data(force=True)

    return {
        "status": "success",
        "message": "All GTFS feeds refreshed in SQL Server",
    }


# ==========================================
# RUN
# ==========================================

if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="127.0.0.1", port=8000)
