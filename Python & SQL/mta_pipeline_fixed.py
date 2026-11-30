#!/usr/bin/env python3
"""
MTA live data pipeline: collect -> clean -> deduplicate -> full refresh SQL Server.

Install:
    pip install requests pandas gtfs-realtime-bindings sqlalchemy pyodbc
    (+ "ODBC Driver 18 for SQL Server" installed on your machine)

Usage:
    # Collect 10 snapshots, one every 60 seconds, save CSVs to ./data
    python mta_pipeline.py collect --runs 10 --interval 60

    # Collect, then load straight into SQL Server when finished
    python mta_pipeline.py collect --runs 10 --interval 60 --load

    # Full-refresh SQL Server using the newest saved CSV snapshots
    python mta_pipeline.py load

    # Keep running automatically: refresh every hour
    python mta_pipeline.py run --interval 3600

SQL Server connection (set once, or pass --sql-url):
    SQL login:
      MTA_SQL_URL="mssql+pyodbc://USER:PASSWORD@SERVER/DATABASE?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes"
    Windows login:
      MTA_SQL_URL="mssql+pyodbc://@SERVER/DATABASE?driver=ODBC+Driver+18+for+SQL+Server&trusted_connection=yes&TrustServerCertificate=yes"
    (URL-encode special characters in the password, e.g. @ -> %40)

All datetimes are saved as UTC (naive). Convert in SQL Server with:
    col AT TIME ZONE 'UTC' AT TIME ZONE 'Eastern Standard Time'
"""
import argparse
import logging
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests
from google.transit import gtfs_realtime_pb2

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("mta")

BASE = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/"

TRIP_FEEDS = {
    "Numbered_Lines_1234567S": "nyct%2Fgtfs",
    "ACE": "nyct%2Fgtfs-ace",
    "Bdf_subwayM": "nyct%2Fgtfs-bdf_subwaym",
    "G": "nyct%2Fgtfs-g",
    "JZ": "nyct%2Fgtfs-jz",
    "NQRW": "nyct%2Fgtfs-nqrw",
    "L": "nyct%2Fgtfs-l",
    "Staten_Island_Railway": "nyct%2Fgtfs-si",
    "LIRR": "lirr%2Fgtfs-lirr",
    "MNR": "mnr%2Fgtfs-mnr",
}
ALERTS_URL = BASE + "camsys%2Fall-alerts"
ELEVATOR_URL = BASE + "nyct%2Fnyct_ene.xml"  # live outages

DATASETS = ["trip_updates", "alerts", "elevator_outages"]
DATE_COLS = {
    "arrival_time", "departure_time", "feed_timestamp",
    "active_start", "active_end", "collected_at", "start_date",
}
LONG_TEXT_COLS = {"header_text", "description_text"}


# ----------------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------------
def http_get(url, retries=3, timeout=15):
    """GET with timeout and simple retry. Returns bytes."""
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(url, timeout=timeout)
            r.raise_for_status()
            return r.content
        except requests.RequestException:
            if attempt == retries:
                raise
            time.sleep(2 * attempt)


def to_utc_naive(df, cols):
    """Epoch seconds -> naive UTC datetime (SQL Server DATETIME2 friendly)."""
    for c in cols:
        df[c] = pd.to_datetime(
            pd.to_numeric(df[c], errors="coerce"), unit="s", utc=True
        ).dt.tz_localize(None)
    return df


def clean_text(series):
    return (
        series.astype("string")
        .str.replace(r"\s+", " ", regex=True)
        .str.strip()
        .replace("", pd.NA)
    )


# ----------------------------------------------------------------------------
# Trip updates (subway, LIRR, Metro-North)
# ----------------------------------------------------------------------------
def parse_trip_updates(content, source):
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(content)
    rows = []
    for e in feed.entity:
        if not e.HasField("trip_update"):
            continue
        tu = e.trip_update
        for u in tu.stop_time_update:
            rows.append({
                "source": source,
                "route_id": tu.trip.route_id,
                "trip_id": tu.trip.trip_id,
                "start_date": tu.trip.start_date,
                "stop_id": u.stop_id,
                "arrival_time": u.arrival.time or None,
                "departure_time": u.departure.time or None,
                "feed_timestamp": feed.header.timestamp,
            })
    return pd.DataFrame(rows)


def clean_trip_updates(df):
    if df.empty:
        return df
    df = df.copy()
    for c in ("source", "route_id", "trip_id", "stop_id"):
        df[c] = clean_text(df[c])
    df = df.dropna(subset=["trip_id", "stop_id"])
    df = df[df["arrival_time"].notna() | df["departure_time"].notna()]
    # GTFS start_date is a service date in YYYYMMDD format, NOT Unix epoch seconds.
    # Keep it as a proper date. Only the realtime event/feed fields are epoch timestamps.
    df["start_date"] = pd.to_datetime(
        df["start_date"].astype("string"), format="%Y%m%d", errors="coerce"
    )
    df = to_utc_naive(df, ["arrival_time", "departure_time", "feed_timestamp"])
    return df.drop_duplicates(subset=["source", "trip_id", "stop_id", "feed_timestamp"])


# ----------------------------------------------------------------------------
# Service alerts
# ----------------------------------------------------------------------------
def pick_text(translated):
    if not translated.translation:
        return None
    for t in translated.translation:
        if t.language == "en":
            return t.text
    return translated.translation[0].text


def parse_alerts(content):
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(content)
    rows = []
    for e in feed.entity:
        if not e.HasField("alert"):
            continue
        a = e.alert
        ap = a.active_period[0] if a.active_period else None
        common = {
            "alert_id": e.id,
            "cause": (gtfs_realtime_pb2.Alert.Cause.Name(a.cause)
                      if a.HasField("cause") else "UNKNOWN"),
            "effect": (gtfs_realtime_pb2.Alert.Effect.Name(a.effect)
                       if a.HasField("effect") else "UNKNOWN"),
            "header_text": pick_text(a.header_text),
            "description_text": pick_text(a.description_text),
            "active_start": (ap.start or None) if ap else None,
            "active_end": (ap.end or None) if ap else None,
            "feed_timestamp": feed.header.timestamp,
        }
        targets = [(i.route_id or None, i.stop_id or None)
                   for i in a.informed_entity] or [(None, None)]
        for route_id, stop_id in targets:
            rows.append({**common, "route_id": route_id, "stop_id": stop_id})
    return pd.DataFrame(rows)


def clean_alerts(df):
    if df.empty:
        return df
    df = df.copy()
    for c in ("alert_id", "route_id", "stop_id", "cause", "effect",
              "header_text", "description_text"):
        df[c] = clean_text(df[c])
    df = to_utc_naive(df, ["active_start", "active_end", "feed_timestamp"])
    return df.drop_duplicates(subset=["alert_id", "route_id", "stop_id", "feed_timestamp"])


# ----------------------------------------------------------------------------
# Elevator / escalator outages (XML)
# ----------------------------------------------------------------------------
def parse_elevator(content):
    root = ET.fromstring(content)
    rows = []
    for el in root:
        rec = dict(el.attrib)
        for sub in el:
            rec[sub.tag] = (sub.text or "").strip() or None
        rows.append(rec)
    return pd.DataFrame(rows)


def clean_elevator(df):
    if df.empty:
        return df
    df = df.copy()
    df.columns = [re.sub(r"[^0-9a-z]+", "_", c.lower()).strip("_") for c in df.columns]
    for c in df.columns:
        df[c] = clean_text(df[c]).str.slice(0, 1000)
    return df.drop_duplicates()


# ----------------------------------------------------------------------------
# Collect
# ----------------------------------------------------------------------------
def collect_once():
    """Fetch + clean every dataset once. A failing feed is logged and skipped."""
    result = {}

    trips = []
    for source, path in TRIP_FEEDS.items():
        try:
            df = clean_trip_updates(parse_trip_updates(http_get(BASE + path), source))
            if not df.empty:
                trips.append(df)
        except Exception as e:
            log.error("Trip feed %s failed: %s", source, e)
    result["trip_updates"] = pd.concat(trips, ignore_index=True) if trips else pd.DataFrame()

    for name, url, parse, clean in (
        ("alerts", ALERTS_URL, parse_alerts, clean_alerts),
        ("elevator_outages", ELEVATOR_URL, parse_elevator, clean_elevator),
    ):
        try:
            result[name] = clean(parse(http_get(url)))
        except Exception as e:
            log.error("%s failed: %s", name, e)
            result[name] = pd.DataFrame()
    return result


def collect(args):
    out = Path(args.out_dir)
    try:
        for i in range(1, args.runs + 1):
            t0 = time.monotonic()
            now = datetime.now(timezone.utc)
            snap = now.strftime("%Y%m%dT%H%M%SZ")
            log.info("Run %d/%d (snapshot %s)", i, args.runs, snap)

            for name, df in collect_once().items():
                if df.empty:
                    log.warning("  %s: no rows, nothing saved", name)
                    continue
                df["snapshot_id"] = snap
                df["collected_at"] = now.replace(tzinfo=None)
                path = out / name / f"{name}_{snap}.csv"
                path.parent.mkdir(parents=True, exist_ok=True)
                df.to_csv(path, index=False)
                log.info("  %s: %d rows -> %s", name, len(df), path)

            if i < args.runs:
                time.sleep(max(0, args.interval - (time.monotonic() - t0)))
    except KeyboardInterrupt:
        log.info("Stopped by user.")

    if args.load:
        load(args)


# ----------------------------------------------------------------------------
# Load to SQL Server - FULL REFRESH
# ----------------------------------------------------------------------------
def sql_dtypes(dataset, df):
    from sqlalchemy.dialects.mssql import DATETIME2
    from sqlalchemy.types import NVARCHAR

    width = 1000 if dataset == "elevator_outages" else 255
    dtypes = {}
    for c in df.columns:
        if c in DATE_COLS:
            dtypes[c] = DATETIME2
        elif c in LONG_TEXT_COLS:
            dtypes[c] = NVARCHAR(None)  # NVARCHAR(MAX)
        else:
            dtypes[c] = NVARCHAR(width)
    return dtypes


def get_sql_url(args):
    # Same default SQL Server setup used by route.py:
    # localhost + Windows Authentication + database mta + ODBC Driver 18.
    return (
        args.sql_url
        or os.environ.get("MTA_SQL_URL")
        or "mssql+pyodbc://@localhost/mta"
        "?driver=ODBC+Driver+18+for+SQL+Server"
        "&trusted_connection=yes"
        "&TrustServerCertificate=yes"
    )


def load(args):
    """
    Full-refresh only the LIVE tables owned by this pipeline.

    Safety rule:
      - If the new dataset is empty, the old SQL data is NOT deleted.
      - If the INSERT fails, the DELETE is rolled back.
      - Only after a successful clean dataset is ready do we replace the
        old contents of that table.

    route.py's static GTFS tables are NOT touched.
    """
    from sqlalchemy import create_engine, text as sql_text

    url = get_sql_url(args)
    engine = create_engine(url, fast_executemany=True)

    out = Path(args.out_dir)
    total = 0

    for ds in DATASETS:
        files = sorted((out / ds).glob(f"{ds}_*.csv"))
        if not files:
            log.warning("No CSV snapshot found for '%s'. Old SQL data kept.", ds)
            continue

        # Only the newest successful snapshot is used.
        f = files[-1]
        df = pd.read_csv(f, dtype=str)

        if df.empty:
            log.warning("Latest '%s' snapshot is empty. Old SQL data kept.", ds)
            continue

        # Defensive cleaning before database load.
        for c in DATE_COLS & set(df.columns):
            df[c] = pd.to_datetime(df[c], errors="coerce")

        if ds == "trip_updates":
            key = [
                c for c in
                ["source", "trip_id", "stop_id", "feed_timestamp"]
                if c in df.columns
            ]
            if key:
                df = df.drop_duplicates(subset=key)
        elif ds == "alerts":
            key = [
                c for c in
                ["alert_id", "route_id", "stop_id", "feed_timestamp"]
                if c in df.columns
            ]
            if key:
                df = df.drop_duplicates(subset=key)
        else:
            df = df.drop_duplicates()

        if df.empty:
            log.warning(
                "After cleaning/deduplication '%s' is empty. Old SQL data kept.",
                ds,
            )
            continue

        # DELETE + INSERT are in one SQL transaction.
        # If INSERT fails, SQL Server rolls back the DELETE too.
        with engine.begin() as conn:
            conn.execute(
                sql_text(
                    f"IF OBJECT_ID(N'dbo.{ds}', N'U') IS NULL "
                    f"BEGIN "
                    f"CREATE TABLE dbo.{ds} ("
                    f"__pipeline_bootstrap NVARCHAR(10) NULL"
                    f") "
                    f"END"
                )
            )

            # If the table was only bootstrapped above, pandas will create
            # the real table on first load. Otherwise append to the existing
            # table after clearing it.
            columns_exist = conn.execute(
                sql_text(
                    "SELECT COUNT(*) FROM sys.columns "
                    "WHERE object_id = OBJECT_ID(:table_name)"
                ),
                {"table_name": f"dbo.{ds}"},
            ).scalar_one()

            # Drop the bootstrap table if it contains only the placeholder.
            col_names = [
                r[0]
                for r in conn.execute(
                    sql_text(
                        "SELECT name FROM sys.columns "
                        "WHERE object_id = OBJECT_ID(:table_name) "
                        "ORDER BY column_id"
                    ),
                    {"table_name": f"dbo.{ds}"},
                ).fetchall()
            ]

            if col_names == ["__pipeline_bootstrap"]:
                conn.execute(sql_text(f"DROP TABLE dbo.{ds}"))
                df.to_sql(
                    ds,
                    conn,
                    if_exists="replace",
                    index=False,
                    chunksize=1000,
                    dtype=sql_dtypes(ds, df),
                )
            else:
                conn.execute(sql_text(f"DELETE FROM dbo.{ds}"))

                # Existing table schema is reused.
                df.to_sql(
                    ds,
                    conn,
                    if_exists="append",
                    index=False,
                    chunksize=1000,
                    dtype=sql_dtypes(ds, df),
                )

        total += len(df)
        log.info(
            "FULL REFRESH %s: %d clean unique rows loaded from %s",
            ds,
            len(df),
            f.name,
        )

    log.info("Full refresh complete. %d rows loaded into SQL Server.", total)


# ----------------------------------------------------------------------------
# Automatic hourly runner
# ----------------------------------------------------------------------------
def run_hourly(args):
    """
    Continuously run:
      Collect -> Clean -> Deduplicate -> CSV -> Full SQL Refresh

    Default interval is 3600 seconds = 1 hour.
    """
    log.info(
        "MTA automatic pipeline started. Refresh interval: %d seconds.",
        args.interval,
    )

    while True:
        cycle_start = time.monotonic()

        try:
            now = datetime.now(timezone.utc)
            snap = now.strftime("%Y%m%dT%H%M%SZ")
            out = Path(args.out_dir)

            log.info("========== STARTING MTA REFRESH %s ==========", snap)

            collected = collect_once()

            successful = 0
            for name, df in collected.items():
                if df.empty:
                    log.warning(
                        "%s returned no rows. Its old SQL data will NOT be touched.",
                        name,
                    )
                    continue

                df = df.copy()
                df["snapshot_id"] = snap
                df["collected_at"] = now.replace(tzinfo=None)

                path = out / name / f"{name}_{snap}.csv"
                path.parent.mkdir(parents=True, exist_ok=True)
                df.to_csv(path, index=False)

                log.info(
                    "%s: %d clean rows saved to %s",
                    name,
                    len(df),
                    path,
                )
                successful += 1

            # Do not perform a database refresh if the entire collection failed.
            if successful == 0:
                raise RuntimeError(
                    "All MTA live feeds returned no usable data; "
                    "SQL Server was not changed."
                )

            load(args)

            elapsed = time.monotonic() - cycle_start
            sleep_for = max(0, args.interval - elapsed)

            log.info(
                "========== REFRESH FINISHED in %.1f sec. "
                "Next refresh in %.1f sec. ==========",
                elapsed,
                sleep_for,
            )

            time.sleep(sleep_for)

        except KeyboardInterrupt:
            log.info("Automatic pipeline stopped by user.")
            break

        except Exception:
            # Never kill the hourly process because one cycle failed.
            # Existing SQL data remains available.
            log.exception(
                "Refresh cycle failed. Existing SQL Server data was kept."
            )

            elapsed = time.monotonic() - cycle_start
            sleep_for = max(0, args.interval - elapsed)
            log.info(
                "Retrying after %.1f seconds.",
                sleep_for,
            )
            time.sleep(sleep_for)


# ----------------------------------------------------------------------------
def main():
    p = argparse.ArgumentParser(description="MTA live data pipeline")
    sub = p.add_subparsers(dest="cmd", required=True)

    def common(sp):
        sp.add_argument(
            "--out-dir",
            default="data",
            help="CSV folder (default: data)"
        )
        sp.add_argument(
            "--sql-url",
            help="SQLAlchemy URL (or set MTA_SQL_URL)"
        )

    c = sub.add_parser("collect", help="collect, clean, save CSVs")
    common(c)
    c.add_argument(
        "--runs",
        type=int,
        default=1,
        help="how many snapshots to take"
    )
    c.add_argument(
        "--interval",
        type=int,
        default=60,
        help="seconds between snapshots"
    )
    c.add_argument(
        "--load",
        action="store_true",
        help="full-refresh SQL Server after collection"
    )
    c.set_defaults(func=collect)

    l = sub.add_parser(
        "load",
        help="full-refresh SQL Server using the newest CSV snapshots"
    )
    common(l)
    l.set_defaults(func=load)

    r = sub.add_parser(
        "run",
        help="automatic collect + clean + deduplicate + SQL full refresh"
    )
    common(r)
    r.add_argument(
        "--interval",
        type=int,
        default=3600,
        help="seconds between refreshes (default: 3600 = 1 hour)"
    )
    r.set_defaults(func=run_hourly)

    args = p.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
