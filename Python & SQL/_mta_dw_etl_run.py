#!/usr/bin/env python3
"""Build the MTA star-schema warehouse and export BI-ready tables.

Prerequisites:
  1) route.py has loaded the static GTFS tables into SQL Server database `mta`.
  2) mta_pipeline_fixed.py has collected timestamped CSV snapshots under ./data.
  3) SQL Server + ODBC Driver 17/18 are available.

Run:
  python mta_dw_etl.py --all
  python mta_dw_etl.py --all --data-dir data --export-dir bi_exports

Connection:
  Set MTA_SQL_URL exactly as described in mta_pipeline.py, or use the default
  localhost + Windows Authentication + database mta connection.

This script rebuilds the current scheduled-stop fact and the historical
real-time facts from the saved CSV snapshot files. It does not overwrite the
operational dbo tables loaded by route.py / mta_pipeline.py.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Iterable
from zoneinfo import ZoneInfo

import pandas as pd
from sqlalchemy import create_engine, inspect, text

LOG = logging.getLogger("mta_dw")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

FEED_NAMES = {
    "SUBWAY": "MTA Subway",
    "LIRR": "Long Island Rail Road",
    "MNR": "Metro-North Railroad",
    "MTA_ALERTS": "MTA Service Alerts",
    "ELEVATOR_OUTAGES": "Elevator / Escalator Outages",
}
NY_TZ = ZoneInfo("America/New_York")
UTC = timezone.utc


def default_sql_url() -> str:
    return (
        os.environ.get("MTA_SQL_URL")
        or "mssql+pyodbc://@localhost/mta"
        "?driver=ODBC+Driver+18+for+SQL+Server"
        "&trusted_connection=yes&TrustServerCertificate=yes"
    )


def execute_schema(engine, sql_path: Path) -> None:
    """Execute a SQL Server script split into GO batches."""
    content = sql_path.read_text(encoding="utf-8-sig")
    batches = re.split(r"(?im)^\s*GO\s*(?:--.*)?$", content)
    with engine.begin() as conn:
        for batch in batches:
            batch = batch.strip()
            if batch:
                conn.exec_driver_sql(batch)
    LOG.info("Warehouse schema and BI views are ready.")


def table_exists(engine, table: str, schema: str = "dbo") -> bool:
    return inspect(engine).has_table(table, schema=schema)


def read_source(engine, table: str) -> pd.DataFrame:
    if not table_exists(engine, table, "dbo"):
        LOG.warning("Source dbo.%s does not exist; treating it as empty.", table)
        return pd.DataFrame()
    return pd.read_sql(text(f"SELECT * FROM dbo.[{table}]"), engine)


def txt(v):
    if pd.isna(v):
        return None
    s = str(v).strip()
    return s if s else None


def as_int(v):
    if pd.isna(v) or v is None or str(v).strip() == "":
        return None
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def as_float(v):
    if pd.isna(v) or v is None or str(v).strip() == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def parse_gtfs_date(v):
    """Parse YYYYMMDD (GTFS) or ISO date; reject obviously corrupted 1970 dates."""
    if v is None or pd.isna(v):
        return None
    s = str(v).strip()
    try:
        if re.fullmatch(r"\d{8}", s):
            d = datetime.strptime(s, "%Y%m%d").date()
        else:
            d = pd.to_datetime(s, errors="coerce").date()
            if pd.isna(d):
                return None
        # The old pipeline accidentally interpreted YYYYMMDD as epoch seconds.
        # Dates in 1970 are not accepted as service dates for this 2026 project.
        if d.year < 2000 or d.year > 2100:
            return None
        return d
    except Exception:
        return None


def parse_datetime_utc(v):
    if v is None or pd.isna(v) or str(v).strip() == "":
        return None
    try:
        ts = pd.to_datetime(v, errors="coerce", utc=True)
        if pd.isna(ts):
            return None
        return ts.tz_convert("UTC").tz_localize(None).to_pydatetime()
    except Exception:
        return None


def to_service_seconds(v):
    """Parse GTFS HH:MM:SS. Hours may exceed 23 (e.g. 25:10:00)."""
    if v is None or pd.isna(v):
        return None
    s = str(v).strip()
    m = re.fullmatch(r"(\d{1,3}):(\d{2}):(\d{2})", s)
    if not m:
        return None
    h, minute, second = map(int, m.groups())
    if minute > 59 or second > 59:
        return None
    return h * 3600 + minute * 60 + second


def service_seconds_to_utc(service_date, seconds):
    if service_date is None or seconds is None or pd.isna(seconds):
        return None
    try:
        local_naive = datetime.combine(service_date, time.min) + timedelta(seconds=int(seconds))
        local_aware = local_naive.replace(tzinfo=NY_TZ)
        return local_aware.astimezone(UTC).replace(tzinfo=None)
    except Exception:
        return None


def snapshot_files(data_dir: Path, dataset: str) -> list[Path]:
    folder = data_dir / dataset
    if not folder.exists():
        return []
    return sorted(folder.glob(f"{dataset}_*.csv"))


def read_snapshot_files(data_dir: Path, dataset: str) -> pd.DataFrame:
    files = snapshot_files(data_dir, dataset)
    frames = []
    for path in files:
        try:
            frame = pd.read_csv(path, dtype="string", low_memory=False)
            if "snapshot_id" not in frame.columns:
                m = re.search(r"_(\d{8}T\d{6}Z)\.csv$", path.name)
                frame["snapshot_id"] = m.group(1) if m else None
            frame["_source_file"] = path.name
            frames.append(frame)
        except Exception as exc:
            LOG.exception("Could not read %s: %s", path, exc)
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def _truncate_frame_to_table_limits(engine, table: str, frame: pd.DataFrame) -> pd.DataFrame:
    """Defensively truncate string values to the actual dw.[table] column limits.

    Prevents SQL Server 'String data, right truncation' (HY000) from killing the
    whole batch when a GTFS free-text field (e.g. route_desc, stop_desc) is longer
    than the column. Columns defined as NVARCHAR(MAX) (CHARACTER_MAXIMUM_LENGTH=-1)
    are left untouched. If the metadata lookup fails, the frame is returned as-is.
    """
    try:
        cols = pd.read_sql(
            text(
                "SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH "
                "FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA = 'dw' AND TABLE_NAME = :t"
            ),
            engine,
            params={"t": table},
        )
    except Exception:
        return frame
    if cols.empty:
        return frame
    frame = frame.copy()
    for _, r in cols.iterrows():
        col = r["COLUMN_NAME"]
        if col not in frame.columns:
            continue
        max_len = r["CHARACTER_MAXIMUM_LENGTH"]
        if pd.isna(max_len) or int(max_len) < 0:
            continue  # NVARCHAR(MAX) / unlimited
        dtype = str(r["DATA_TYPE"]).lower()
        limit = int(max_len) // 2 if dtype in ("nvarchar", "nchar") else int(max_len)
        if limit <= 0:
            continue
        frame[col] = frame[col].map(
            lambda v, lim=limit: v[:lim] if isinstance(v, str) and len(v) > lim else v
        )
    return frame


def insert_new_dimension(engine, table: str, frame: pd.DataFrame, natural_cols: list[str]) -> None:
    """Append natural keys not already present. Dimension surrogate keys are identity columns."""
    if frame.empty:
        return
    frame = frame.dropna(subset=natural_cols).drop_duplicates(subset=natural_cols).copy()
    if frame.empty:
        return
    existing = pd.read_sql(text(f"SELECT {', '.join('[' + c + ']' for c in natural_cols)} FROM dw.[{table}]"), engine)
    existing_keys = set(map(tuple, existing[natural_cols].astype(object).where(pd.notna(existing), None).itertuples(index=False, name=None)))
    mask = [tuple(row) not in existing_keys for row in frame[natural_cols].itertuples(index=False, name=None)]
    new_rows = frame.loc[mask].copy()
    if new_rows.empty:
        return
    # Safety net: never let one over-long string abort the whole dimension load.
    new_rows = _truncate_frame_to_table_limits(engine, table, new_rows)
    new_rows.to_sql(table, engine, schema="dw", if_exists="append", index=False, chunksize=2000, method=None)
    LOG.info("dw.%s: inserted %s new dimension rows", table, f"{len(new_rows):,}")


def load_dimension_lookups(engine) -> dict:
    lookups = {}
    for table, key, natural in [
        ("DimFeed", "feed_key", ["feed_code"]),
        ("DimAgency", "agency_key", ["feed_key", "agency_id"]),
        ("DimRoute", "route_key", ["feed_key", "route_id"]),
        ("DimStation", "station_key", ["feed_key", "stop_id"]),
        ("DimService", "service_key", ["feed_key", "service_id"]),
        ("DimTrip", "trip_key", ["feed_key", "trip_id"]),
        ("DimDate", "date_key", ["date_key"]),
        ("DimTime", "time_key", ["time_key"]),
        ("DimRealtimeSource", "source_key", ["source_name"]),
        ("DimAlertType", "alert_type_key", ["cause", "effect"]),
    ]:
        # FIX: for DimDate/DimTime the key IS the natural key, so
        # "SELECT date_key, date_key" created duplicate columns and
        # lookups["DimDate"]["date_key"] returned a DataFrame (no .tolist()).
        # Deduplicate the SELECT list so each column is selected once.
        cols = [key] + [c for c in natural if c != key]
        df = pd.read_sql(text(f"SELECT {', '.join(cols)} FROM dw.[{table}]"), engine)
        # Belt-and-suspenders: drop any duplicate columns just in case.
        lookups[table] = df.loc[:, ~df.columns.duplicated()]
    return lookups


def make_key_map(frame: pd.DataFrame, natural_cols: list[str], key_col: str) -> dict:
    if frame.empty:
        return {}
    result = {}
    for row in frame[natural_cols + [key_col]].itertuples(index=False, name=None):
        nat = tuple(None if pd.isna(v) else v for v in row[:-1])
        result[nat] = int(row[-1])
    return result


def load_static_dimensions(engine) -> tuple[dict, dict[str, pd.DataFrame]]:
    static = {t: read_source(engine, t) for t in ["agency", "routes", "stops", "trips", "stop_times", "calendar", "calendar_dates", "shapes"]}
    feed_codes = set()
    for frame in static.values():
        if not frame.empty and "feed" in frame.columns:
            feed_codes.update(str(x).strip() for x in frame["feed"].dropna().unique())
    feed_codes.update(["SUBWAY", "LIRR", "MNR", "MTA_ALERTS", "ELEVATOR_OUTAGES"])
    feed_rows = pd.DataFrame([
        {"feed_code": c, "feed_name": FEED_NAMES.get(c, c), "feed_category": "REALTIME" if c in {"MTA_ALERTS", "ELEVATOR_OUTAGES"} else "STATIC"}
        for c in sorted(feed_codes)
    ])
    insert_new_dimension(engine, "DimFeed", feed_rows, ["feed_code"])
    feed_map = make_key_map(pd.read_sql(text("SELECT feed_key, feed_code FROM dw.DimFeed"), engine), ["feed_code"], "feed_key")

    # Agency dimension
    agency = static["agency"]
    if not agency.empty and "feed" in agency.columns:
        cols = [c for c in ["agency_id", "agency_name", "agency_url", "agency_timezone", "agency_lang", "agency_phone"] if c in agency.columns]
        a = agency[["feed"] + cols].copy().rename(columns={"feed": "feed_code"})
        a["feed_key"] = a["feed_code"].map(lambda x: feed_map.get((txt(x),)))
        a = a[a["feed_key"].notna()].copy()
        if "agency_id" not in a.columns:
            a["agency_id"] = "__DEFAULT__"
        a["agency_id"] = a["agency_id"].fillna("__DEFAULT__").astype(str)
        for c in ["agency_name", "agency_url", "agency_timezone", "agency_lang", "agency_phone"]:
            if c not in a.columns:
                a[c] = None
        a = a[["feed_key", "agency_id", "agency_name", "agency_url", "agency_timezone", "agency_lang", "agency_phone"]]
        insert_new_dimension(engine, "DimAgency", a, ["feed_key", "agency_id"])

    agency_lookup_df = pd.read_sql(text("SELECT agency_key, feed_key, agency_id FROM dw.DimAgency"), engine)
    agency_map = make_key_map(agency_lookup_df, ["feed_key", "agency_id"], "agency_key")

    # Route dimension
    routes = static["routes"]
    if not routes.empty and "feed" in routes.columns and "route_id" in routes.columns:
        cols = [c for c in ["route_id", "agency_id", "route_short_name", "route_long_name", "route_desc", "route_type", "route_color", "route_text_color", "route_url"] if c in routes.columns]
        r = routes[["feed"] + cols].copy().rename(columns={"feed": "feed_code"})
        r["feed_key"] = r["feed_code"].map(lambda x: feed_map.get((txt(x),)))
        r["agency_key"] = r.apply(lambda x: agency_map.get((x["feed_key"], txt(x.get("agency_id")))), axis=1)
        r = r[r["feed_key"].notna() & r["route_id"].notna()].copy()
        for c in ["route_short_name", "route_long_name", "route_desc", "route_type", "route_color", "route_text_color", "route_url"]:
            if c not in r.columns:
                r[c] = None
        r["route_type"] = r["route_type"].map(as_int)
        r = r[["feed_key", "route_id", "agency_key", "route_short_name", "route_long_name", "route_desc", "route_type", "route_color", "route_text_color", "route_url"]]
        insert_new_dimension(engine, "DimRoute", r, ["feed_key", "route_id"])

    route_lookup_df = pd.read_sql(text("SELECT route_key, feed_key, route_id FROM dw.DimRoute"), engine)
    route_map = make_key_map(route_lookup_df, ["feed_key", "route_id"], "route_key")

    # Station dimension
    stops = static["stops"]
    if not stops.empty and "feed" in stops.columns and "stop_id" in stops.columns:
        cols = [c for c in ["stop_id", "stop_code", "stop_name", "stop_desc", "stop_lat", "stop_lon", "zone_id", "location_type", "parent_station", "wheelchair_boarding", "platform_code"] if c in stops.columns]
        s = stops[["feed"] + cols].copy().rename(columns={"feed": "feed_code"})
        s["feed_key"] = s["feed_code"].map(lambda x: feed_map.get((txt(x),)))
        s = s[s["feed_key"].notna() & s["stop_id"].notna()].copy()
        for c in ["stop_code", "stop_name", "stop_desc", "stop_lat", "stop_lon", "zone_id", "location_type", "parent_station", "wheelchair_boarding", "platform_code"]:
            if c not in s.columns:
                s[c] = None
        s["stop_lat"] = s["stop_lat"].map(as_float)
        s["stop_lon"] = s["stop_lon"].map(as_float)
        s["location_type"] = s["location_type"].map(as_int)
        s["wheelchair_boarding"] = s["wheelchair_boarding"].map(as_int)
        s = s[["feed_key", "stop_id", "stop_code", "stop_name", "stop_desc", "stop_lat", "stop_lon", "zone_id", "location_type", "parent_station", "wheelchair_boarding", "platform_code"]]
        insert_new_dimension(engine, "DimStation", s, ["feed_key", "stop_id"])

    # Service dimension
    cal = static["calendar"]
    if not cal.empty and "feed" in cal.columns and "service_id" in cal.columns:
        cols = [c for c in ["service_id", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday", "start_date", "end_date"] if c in cal.columns]
        sv = cal[["feed"] + cols].copy().rename(columns={"feed": "feed_code"})
        sv["feed_key"] = sv["feed_code"].map(lambda x: feed_map.get((txt(x),)))
        sv = sv[sv["feed_key"].notna() & sv["service_id"].notna()].copy()
        for c in ["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"]:
            if c not in sv.columns:
                sv[c] = None
            sv[c] = sv[c].map(as_int)
        for c in ["start_date", "end_date"]:
            if c not in sv.columns:
                sv[c] = None
            sv[c] = sv[c].map(parse_gtfs_date)
        sv = sv[["feed_key", "service_id", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday", "start_date", "end_date"]]
        insert_new_dimension(engine, "DimService", sv, ["feed_key", "service_id"])

    service_lookup_df = pd.read_sql(text("SELECT service_key, feed_key, service_id FROM dw.DimService"), engine)
    service_map = make_key_map(service_lookup_df, ["feed_key", "service_id"], "service_key")

    # Trip dimension
    trips = static["trips"]
    if not trips.empty and "feed" in trips.columns and "trip_id" in trips.columns:
        cols = [c for c in ["trip_id", "route_id", "service_id", "trip_headsign", "direction_id", "block_id", "shape_id"] if c in trips.columns]
        t = trips[["feed"] + cols].copy().rename(columns={"feed": "feed_code"})
        t["feed_key"] = t["feed_code"].map(lambda x: feed_map.get((txt(x),)))
        t["route_key"] = t.apply(lambda x: route_map.get((x["feed_key"], txt(x.get("route_id")))), axis=1)
        t["service_key"] = t.apply(lambda x: service_map.get((x["feed_key"], txt(x.get("service_id")))), axis=1)
        t = t[t["feed_key"].notna() & t["trip_id"].notna()].copy()
        for c in ["trip_headsign", "direction_id", "block_id", "shape_id"]:
            if c not in t.columns:
                t[c] = None
        t["direction_id"] = t["direction_id"].map(as_int)
        t = t[["feed_key", "trip_id", "route_key", "service_key", "trip_headsign", "direction_id", "block_id", "shape_id"]]
        insert_new_dimension(engine, "DimTrip", t, ["feed_key", "trip_id"])

    # Realtime data source dimension
    trip_files = read_snapshot_files(current_data_dir, "trip_updates") if current_data_dir else pd.DataFrame()
    source_values = set()
    if not trip_files.empty and "source" in trip_files.columns:
        source_values.update(str(x).strip() for x in trip_files["source"].dropna().unique())
    source_rows = [{"source_name": name, "normalized_group": name, "source_category": "TRIP_UPDATE"} for name in sorted(source_values)]
    source_rows += [
        {"source_name": "MTA_ALERTS", "normalized_group": "MTA_ALERTS", "source_category": "ALERT"},
        {"source_name": "ELEVATOR_OUTAGES", "normalized_group": "ELEVATOR_OUTAGES", "source_category": "ACCESSIBILITY"},
    ]
    insert_new_dimension(engine, "DimRealtimeSource", pd.DataFrame(source_rows), ["source_name"])

    # Lookup structures used in facts
    lookups = load_dimension_lookups(engine)
    return lookups, static


def load_date_and_time_dimensions(engine, dates: Iterable[date]) -> None:
    valid_dates = sorted({d for d in dates if isinstance(d, date)})
    if valid_dates:
        start = min(valid_dates) - timedelta(days=365)
        end = max(valid_dates) + timedelta(days=365)
        rows = []
        current = start
        while current <= end:
            rows.append({
                "date_key": int(current.strftime("%Y%m%d")),
                "full_date": current,
                "calendar_year": current.year,
                "quarter_num": (current.month - 1) // 3 + 1,
                "month_num": current.month,
                "month_name": current.strftime("%B"),
                "day_num": current.day,
                "day_of_week": current.isoweekday(),
                "day_name": current.strftime("%A"),
                "is_weekend": 1 if current.isoweekday() >= 6 else 0,
            })
            current += timedelta(days=1)
        insert_new_dimension(engine, "DimDate", pd.DataFrame(rows), ["date_key"])
    time_rows = []
    for hour in range(24):
        for minute in range(60):
            if hour < 6:
                period = "Night"
            elif hour < 12:
                period = "Morning"
            elif hour < 17:
                period = "Afternoon"
            elif hour < 21:
                period = "Evening"
            else:
                period = "Night"
            time_rows.append({"time_key": hour * 100 + minute, "time_value": f"{hour:02d}:{minute:02d}", "hour_num": hour, "minute_num": minute, "day_period": period})
    insert_new_dimension(engine, "DimTime", pd.DataFrame(time_rows), ["time_key"])


def load_scheduled_stop_fact(engine, static: dict[str, pd.DataFrame], lookups: dict) -> dict:
    stop_times = static.get("stop_times", pd.DataFrame())
    if stop_times.empty:
        LOG.warning("No static stop_times rows found; FactScheduledStop was not loaded.")
        return {}
    feed_map = make_key_map(lookups["DimFeed"], ["feed_code"], "feed_key")
    route_map = make_key_map(lookups["DimRoute"], ["feed_key", "route_id"], "route_key")
    station_map = make_key_map(lookups["DimStation"], ["feed_key", "stop_id"], "station_key")
    service_map = make_key_map(lookups["DimService"], ["feed_key", "service_id"], "service_key")
    trip_lookup = lookups["DimTrip"]
    trip_map = make_key_map(trip_lookup, ["feed_key", "trip_id"], "trip_key")
    trip_details = pd.read_sql(text("SELECT trip_key, feed_key, route_key, service_key FROM dw.DimTrip"), engine)
    trip_info = {int(r.trip_key): (int(r.feed_key), None if pd.isna(r.route_key) else int(r.route_key), None if pd.isna(r.service_key) else int(r.service_key)) for r in trip_details.itertuples(index=False)}

    columns = ["feed", "trip_id", "stop_id", "stop_sequence", "arrival_time", "departure_time", "shape_dist_traveled", "timepoint"]
    available = [c for c in columns if c in stop_times.columns]
    if not {"feed", "trip_id", "stop_id", "stop_sequence"}.issubset(available):
        LOG.error("dbo.stop_times is missing required columns; cannot build FactScheduledStop.")
        return {}

    with engine.begin() as conn:
        conn.execute(text("DELETE FROM dw.FactScheduledStop"))
    inserted = 0
    sched_lookup = {}

    # The GTFS stop_times table can be large; process it in bounded chunks.
    for start in range(0, len(stop_times), 100_000):
        chunk = stop_times.iloc[start:start + 100_000][available].copy()
        rows = []
        for row in chunk.itertuples(index=False, name=None):
            item = dict(zip(available, row))
            feed_key = feed_map.get((txt(item.get("feed")),))
            trip_key = trip_map.get((feed_key, txt(item.get("trip_id")))) if feed_key is not None else None
            station_key = station_map.get((feed_key, txt(item.get("stop_id")))) if feed_key is not None else None
            seq = as_int(item.get("stop_sequence"))
            if feed_key is None or trip_key is None or station_key is None or seq is None:
                continue
            feed_route_service = trip_info.get(trip_key, (feed_key, None, None))
            arr_text, dep_text = txt(item.get("arrival_time")), txt(item.get("departure_time"))
            arr_sec, dep_sec = to_service_seconds(arr_text), to_service_seconds(dep_text)
            rows.append({
                "feed_key": feed_key,
                "route_key": feed_route_service[1],
                "trip_key": trip_key,
                "station_key": station_key,
                "service_key": feed_route_service[2],
                "stop_sequence": seq,
                "arrival_time_text": arr_text,
                "departure_time_text": dep_text,
                "arrival_seconds": arr_sec,
                "departure_seconds": dep_sec,
                "shape_dist_traveled": as_float(item.get("shape_dist_traveled")),
                "timepoint": as_int(item.get("timepoint")),
            })
            # For real-time comparison, retain one scheduled stop time per trip + station.
            k = (feed_key, txt(item.get("trip_id")), txt(item.get("stop_id")))
            if k not in sched_lookup:
                sched_lookup[k] = (arr_sec, dep_sec)
        if rows:
            frame = pd.DataFrame(rows).drop_duplicates(subset=["trip_key", "stop_sequence"])
            frame.to_sql("FactScheduledStop", engine, schema="dw", if_exists="append", index=False, chunksize=5000, method=None)
            inserted += len(frame)
        LOG.info("Scheduled stop processing: %s / %s source rows", min(start + 100_000, len(stop_times)), len(stop_times))
    LOG.info("dw.FactScheduledStop rebuilt: %s rows", f"{inserted:,}")
    return sched_lookup


def feed_for_trip_source(source: str) -> str:
    s = (source or "").strip().upper()
    if s == "LIRR":
        return "LIRR"
    if s == "MNR":
        return "MNR"
    return "SUBWAY"


def date_time_keys(ts: datetime | None) -> tuple[int | None, int | None]:
    if ts is None:
        return None, None
    return int(ts.strftime("%Y%m%d")), int(ts.strftime("%H%M"))


def collect_candidate_dates(data_dir: Path) -> list[date]:
    dates = []
    for dataset in ["trip_updates", "alerts", "elevator_outages"]:
        df = read_snapshot_files(data_dir, dataset)
        if df.empty:
            continue
        for col in ["feed_timestamp", "collected_at", "active_start", "active_end"]:
            if col in df.columns:
                for val in df[col].dropna().head(200000):
                    ts = parse_datetime_utc(val)
                    if ts:
                        dates.append(ts.date())
        if dataset == "trip_updates" and "start_date" in df.columns:
            dates.extend(d for d in df["start_date"].map(parse_gtfs_date) if d)
    return dates


def load_trip_update_fact(engine, data_dir: Path, lookups: dict, sched_lookup: dict) -> int:
    df = read_snapshot_files(data_dir, "trip_updates")
    if df.empty:
        LOG.warning("No trip_updates snapshot CSVs found; FactTripUpdate was not loaded.")
        return 0
    feed_map = make_key_map(lookups["DimFeed"], ["feed_code"], "feed_key")
    trip_map = make_key_map(lookups["DimTrip"], ["feed_key", "trip_id"], "trip_key")
    route_map = make_key_map(lookups["DimRoute"], ["feed_key", "route_id"], "route_key")
    station_map = make_key_map(lookups["DimStation"], ["feed_key", "stop_id"], "station_key")
    source_map = make_key_map(lookups["DimRealtimeSource"], ["source_name"], "source_key")
    date_set = set(lookups["DimDate"]["date_key"].astype(int).tolist())
    time_set = set(lookups["DimTime"]["time_key"].astype(int).tolist())

    for c in ["source", "trip_id", "stop_id"]:
        if c not in df.columns:
            LOG.error("trip_updates snapshots are missing required field '%s'.", c)
            return 0
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM dw.FactTripUpdate"))

    output = []
    seen = set()
    for row in df.to_dict(orient="records"):
        source_name = txt(row.get("source")) or "UNKNOWN"
        source_key = source_map.get((source_name,))
        source = source_name
        feed_code = feed_for_trip_source(source)
        feed_key = feed_map.get((feed_code,))
        trip_id, stop_id = txt(row.get("trip_id")), txt(row.get("stop_id"))
        trip_key = trip_map.get((feed_key, trip_id)) if feed_key is not None else None
        route_id = txt(row.get("route_id"))
        route_key = route_map.get((feed_key, route_id)) if feed_key is not None and route_id else None
        station_key = station_map.get((feed_key, stop_id)) if feed_key is not None else None
        feed_ts = parse_datetime_utc(row.get("feed_timestamp"))
        collected = parse_datetime_utc(row.get("collected_at"))
        arrival = parse_datetime_utc(row.get("arrival_time"))
        departure = parse_datetime_utc(row.get("departure_time"))
        service_date = parse_gtfs_date(row.get("start_date"))
        date_key, time_key = date_time_keys(feed_ts)
        if date_key not in date_set:
            date_key = None
        if time_key not in time_set:
            time_key = None
        dedup_key = (source_name, trip_id, stop_id, feed_ts)
        if dedup_key in seen:
            continue
        seen.add(dedup_key)
        scheduled_arr, scheduled_dep = (None, None)
        if feed_key is not None:
            scheduled_arr, scheduled_dep = sched_lookup.get((feed_key, trip_id, stop_id), (None, None))
        scheduled_arr_utc = service_seconds_to_utc(service_date, scheduled_arr)
        scheduled_dep_utc = service_seconds_to_utc(service_date, scheduled_dep)
        arr_delay = int((arrival - scheduled_arr_utc).total_seconds()) if arrival and scheduled_arr_utc else None
        dep_delay = int((departure - scheduled_dep_utc).total_seconds()) if departure and scheduled_dep_utc else None
        if source_key is None:
            continue
        output.append({
            "source_key": source_key,
            "feed_key": feed_key,
            "route_key": route_key,
            "trip_key": trip_key,
            "station_key": station_key,
            "date_key": date_key,
            "time_key": time_key,
            "source_name": source_name,
            "trip_id": trip_id,
            "stop_id": stop_id,
            "service_date": service_date,
            "feed_timestamp_utc": feed_ts,
            "collected_at_utc": collected,
            "arrival_time_utc": arrival,
            "departure_time_utc": departure,
            "scheduled_arrival_utc": scheduled_arr_utc,
            "scheduled_departure_utc": scheduled_dep_utc,
            "arrival_delay_seconds": arr_delay,
            "departure_delay_seconds": dep_delay,
            "snapshot_id": txt(row.get("snapshot_id")),
            "update_count": 1,
        })
        if len(output) >= 5000:
            pd.DataFrame(output).to_sql("FactTripUpdate", engine, schema="dw", if_exists="append", index=False, chunksize=2000, method=None)
            output.clear()
    if output:
        pd.DataFrame(output).to_sql("FactTripUpdate", engine, schema="dw", if_exists="append", index=False, chunksize=2000, method=None)
    count = int(pd.read_sql(text("SELECT COUNT(*) AS n FROM dw.FactTripUpdate"), engine).iloc[0]["n"])
    LOG.info("dw.FactTripUpdate rebuilt from snapshots: %s rows", f"{count:,}")
    return count


def load_alert_fact(engine, data_dir: Path, lookups: dict) -> int:
    df = read_snapshot_files(data_dir, "alerts")
    if df.empty:
        LOG.warning("No alerts snapshot CSVs found; FactServiceAlert was not loaded.")
        return 0
    source_map = make_key_map(lookups["DimRealtimeSource"], ["source_name"], "source_key")
    feed_map = make_key_map(lookups["DimFeed"], ["feed_code"], "feed_key")
    alert_type_map = make_key_map(lookups["DimAlertType"], ["cause", "effect"], "alert_type_key")
    route_df = lookups["DimRoute"].merge(lookups["DimFeed"], on="feed_key", how="left")
    station_df = lookups["DimStation"].merge(lookups["DimFeed"], on="feed_key", how="left")
    route_counts = route_df.groupby("route_id")["route_key"].nunique().to_dict() if not route_df.empty else {}
    station_counts = station_df.groupby("stop_id")["station_key"].nunique().to_dict() if not station_df.empty else {}
    route_any = {str(r.route_id): int(r.route_key) for r in route_df.itertuples(index=False) if route_counts.get(r.route_id) == 1}
    station_any = {str(r.stop_id): int(r.station_key) for r in station_df.itertuples(index=False) if station_counts.get(r.stop_id) == 1}
    source_key = source_map.get(("MTA_ALERTS",))
    feed_key = feed_map.get(("MTA_ALERTS",))
    if source_key is None:
        LOG.warning("DimRealtimeSource does not contain MTA_ALERTS; alert fact skipped.")
        return 0
    time_lookup = set(lookups["DimTime"]["time_key"].astype(int).tolist())
    date_lookup = set(lookups["DimDate"]["date_key"].astype(int).tolist())

    with engine.begin() as conn:
        conn.execute(text("DELETE FROM dw.FactServiceAlert"))
    output, seen = [], set()
    for row in df.to_dict(orient="records"):
        alert_id = txt(row.get("alert_id"))
        if not alert_id:
            continue
        route_id, stop_id = txt(row.get("route_id")), txt(row.get("stop_id"))
        feed_ts = parse_datetime_utc(row.get("feed_timestamp"))
        collected = parse_datetime_utc(row.get("collected_at"))
        active_start = parse_datetime_utc(row.get("active_start"))
        active_end = parse_datetime_utc(row.get("active_end"))
        date_key, time_key = date_time_keys(feed_ts)
        if date_key not in date_lookup:
            date_key = None
        if time_key not in time_lookup:
            time_key = None
        cause, effect = txt(row.get("cause")) or "UNKNOWN", txt(row.get("effect")) or "UNKNOWN"
        alert_type_key = alert_type_map.get((cause, effect))
        k = (alert_id, route_id, stop_id, feed_ts)
        if k in seen:
            continue
        seen.add(k)
        output.append({
            "source_key": source_key,
            "feed_key": feed_key,
            "route_key": route_any.get(route_id) if route_id else None,
            "station_key": station_any.get(stop_id) if stop_id else None,
            "alert_type_key": alert_type_key,
            "date_key": date_key,
            "time_key": time_key,
            "alert_id": alert_id,
            "route_id": route_id,
            "stop_id": stop_id,
            "feed_timestamp_utc": feed_ts,
            "active_start_utc": active_start,
            "active_end_utc": active_end,
            "header_text": txt(row.get("header_text")),
            "description_text": txt(row.get("description_text")),
            "snapshot_id": txt(row.get("snapshot_id")),
            "collected_at_utc": collected,
            "alert_count": 1,
        })
        if len(output) >= 3000:
            pd.DataFrame(output).to_sql("FactServiceAlert", engine, schema="dw", if_exists="append", index=False, chunksize=1000, method=None)
            output.clear()
    if output:
        pd.DataFrame(output).to_sql("FactServiceAlert", engine, schema="dw", if_exists="append", index=False, chunksize=1000, method=None)
    count = int(pd.read_sql(text("SELECT COUNT(*) AS n FROM dw.FactServiceAlert"), engine).iloc[0]["n"])
    LOG.info("dw.FactServiceAlert rebuilt from snapshots: %s rows", f"{count:,}")
    return count


def load_accessibility_stage(engine, data_dir: Path) -> int:
    df = read_snapshot_files(data_dir, "elevator_outages")
    if df.empty:
        LOG.warning("No elevator_outages snapshot CSVs found; staging table left unchanged.")
        return 0
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM dw.StageAccessibilityOutage"))
    output = []
    for row in df.to_dict(orient="records"):
        source_file = txt(row.pop("_source_file", None))
        snapshot_id = txt(row.get("snapshot_id"))
        collected = parse_datetime_utc(row.get("collected_at"))
        payload = json.dumps({k: (None if pd.isna(v) else str(v)) for k, v in row.items()}, ensure_ascii=False)
        row_hash = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        output.append({
            "snapshot_id": snapshot_id,
            "collected_at_utc": collected,
            "source_file": source_file,
            "row_hash": row_hash,
            "payload_json": payload,
        })
        if len(output) >= 3000:
            pd.DataFrame(output).to_sql("StageAccessibilityOutage", engine, schema="dw", if_exists="append", index=False, chunksize=1000, method=None)
            output.clear()
    if output:
        pd.DataFrame(output).to_sql("StageAccessibilityOutage", engine, schema="dw", if_exists="append", index=False, chunksize=1000, method=None)
    count = int(pd.read_sql(text("SELECT COUNT(*) AS n FROM dw.StageAccessibilityOutage"), engine).iloc[0]["n"])
    LOG.info("dw.StageAccessibilityOutage rebuilt: %s rows", f"{count:,}")
    return count


def export_bi_tables(engine, export_dir: Path) -> None:
    export_dir.mkdir(parents=True, exist_ok=True)
    tables = [
        ("dw", "DimFeed"), ("dw", "DimAgency"), ("dw", "DimRoute"),
        ("dw", "DimStation"), ("dw", "DimService"), ("dw", "DimTrip"),
        ("dw", "DimDate"), ("dw", "DimTime"), ("dw", "DimRealtimeSource"),
        ("dw", "DimAlertType"), ("dw", "FactScheduledStop"),
        ("dw", "FactTripUpdate"), ("dw", "FactServiceAlert"),
        ("dw", "StageAccessibilityOutage"),
    ]
    views = ["vw_BI_ScheduledStops", "vw_BI_TripUpdates", "vw_BI_LatestTripUpdates", "vw_BI_ServiceAlerts"]
    for schema, table in tables:
        try:
            df = pd.read_sql(text(f"SELECT * FROM [{schema}].[{table}]"), engine)
            df.to_csv(export_dir / f"{table}.csv", index=False, encoding="utf-8-sig")
            LOG.info("Exported %s rows -> %s", f"{len(df):,}", table)
        except Exception as exc:
            LOG.exception("Export failed for %s: %s", table, exc)
    for view in views:
        try:
            df = pd.read_sql(text(f"SELECT * FROM dw.[{view}]"), engine)
            df.to_csv(export_dir / f"{view}.csv", index=False, encoding="utf-8-sig")
            LOG.info("Exported %s rows -> %s", f"{len(df):,}", view)
        except Exception as exc:
            LOG.exception("View export failed for %s: %s", view, exc)


def main():
    parser = argparse.ArgumentParser(description="Build MTA Data Warehouse and BI exports")
    parser.add_argument("--data-dir", default="data", help="Folder containing timestamped CSV snapshots")
    parser.add_argument("--export-dir", default="bi_exports", help="Output folder for Power BI / Tableau CSV files")
    parser.add_argument("--all", action="store_true", help="Create schema, load dimensions/facts, and export BI tables")
    parser.add_argument("--init-only", action="store_true", help="Create DW tables and views only")
    args = parser.parse_args()
    if not args.all and not args.init_only:
        parser.error("Choose --all or --init-only")

    global current_data_dir
    current_data_dir = Path(args.data_dir)
    engine = create_engine(default_sql_url(), fast_executemany=True)
    try:
        sql_path = Path(__file__).resolve().parent / "MTA_DW_Schema.sql"
        execute_schema(engine, sql_path)
        if args.init_only:
            return

        # Build static dimensions, followed by date/time dimensions and snapshots.
        lookups, static = load_static_dimensions(engine)
        all_dates = collect_candidate_dates(current_data_dir)
        for name in ["calendar"]:
            frame = static.get(name, pd.DataFrame())
            if not frame.empty:
                for col in ["start_date", "end_date"]:
                    if col in frame.columns:
                        all_dates.extend(d for d in frame[col].map(parse_gtfs_date) if d)
        load_date_and_time_dimensions(engine, all_dates)

        # Re-read lookups after date/time dimension population.
        lookups = load_dimension_lookups(engine)

        # Add AlertType dimension members before loading FactServiceAlert.
        alerts = read_snapshot_files(current_data_dir, "alerts")
        if not alerts.empty:
            for c in ["cause", "effect"]:
                if c not in alerts.columns:
                    alerts[c] = "UNKNOWN"
                alerts[c] = alerts[c].fillna("UNKNOWN").map(lambda x: txt(x) or "UNKNOWN")
            alert_types = alerts[["cause", "effect"]].drop_duplicates()
            insert_new_dimension(engine, "DimAlertType", alert_types, ["cause", "effect"])

        # Load static stop-level fact before real-time facts (used for delay derivation).
        sched_lookup = load_scheduled_stop_fact(engine, static, lookups)
        lookups = load_dimension_lookups(engine)
        load_trip_update_fact(engine, current_data_dir, lookups, sched_lookup)
        load_alert_fact(engine, current_data_dir, lookups)
        load_accessibility_stage(engine, current_data_dir)
        export_bi_tables(engine, Path(args.export_dir))
        LOG.info("MTA DW build complete. BI exports are in: %s", Path(args.export_dir).resolve())
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
