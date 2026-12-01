#!/usr/bin/env python3
"""
MTA RAW REALTIME DATA INGESTION

Purpose:
    Download MTA GTFS-Realtime / XML feeds and save the source responses
    WITHOUT cleaning or deduplication.

Two outputs are kept:

1) raw_source/
   The original response bytes exactly as downloaded.
   - GTFS-Realtime: .pb
   - Elevator/Escalator feed: .xml

2) raw_parsed/
   The same response parsed only so it can be inspected in CSV form.
   Parsing is NOT cleaning:
       - no null removal
       - no text normalization
       - no datetime conversion
       - no deduplication
       - no filtering of rows

This is useful for documentation:
    Raw source -> Raw parsed sample -> Data Cleaning -> Final data
"""

from pathlib import Path
from datetime import datetime, timezone
import time

import pandas as pd
import requests
import xml.etree.ElementTree as ET
from google.transit import gtfs_realtime_pb2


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
ELEVATOR_URL = BASE + "nyct%2Fnyct_ene.xml"

BASE_DIR = Path("mta_raw_data") / "realtime"


def http_get(url: str, retries: int = 3, timeout: int = 30) -> bytes:
    last_error = None

    for attempt in range(1, retries + 1):
        try:
            response = requests.get(url, timeout=timeout)
            response.raise_for_status()
            return response.content
        except requests.RequestException as exc:
            last_error = exc
            if attempt < retries:
                time.sleep(2 * attempt)

    raise last_error


def save_raw_bytes(data: bytes, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)


def parse_trip_updates_raw(content: bytes, source: str) -> pd.DataFrame:
    """
    Parse protobuf only.
    IMPORTANT: no cleaning, filtering, type conversion, or deduplication.
    """
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(content)

    rows = []

    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue

        trip_update = entity.trip_update

        for stop_update in trip_update.stop_time_update:
            rows.append({
                "source": source,
                "route_id": trip_update.trip.route_id,
                "trip_id": trip_update.trip.trip_id,
                "start_date": trip_update.trip.start_date,
                "stop_id": stop_update.stop_id,
                "arrival_time": (
                    stop_update.arrival.time
                    if stop_update.HasField("arrival")
                    else None
                ),
                "departure_time": (
                    stop_update.departure.time
                    if stop_update.HasField("departure")
                    else None
                ),
                "feed_timestamp": feed.header.timestamp,
            })

    return pd.DataFrame(rows)


def parse_alerts_raw(content: bytes) -> pd.DataFrame:
    """
    Parse protobuf only.
    IMPORTANT: no cleaning, filtering, type conversion, or deduplication.
    """
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(content)

    rows = []

    for entity in feed.entity:
        if not entity.HasField("alert"):
            continue

        alert = entity.alert

        active_period = alert.active_period[0] if alert.active_period else None

        header_text = None
        if alert.header_text.translation:
            header_text = alert.header_text.translation[0].text

        description_text = None
        if alert.description_text.translation:
            description_text = alert.description_text.translation[0].text

        targets = [
            (item.route_id or None, item.stop_id or None)
            for item in alert.informed_entity
        ]

        if not targets:
            targets = [(None, None)]

        for route_id, stop_id in targets:
            rows.append({
                "alert_id": entity.id,
                "cause": (
                    gtfs_realtime_pb2.Alert.Cause.Name(alert.cause)
                    if alert.HasField("cause")
                    else None
                ),
                "effect": (
                    gtfs_realtime_pb2.Alert.Effect.Name(alert.effect)
                    if alert.HasField("effect")
                    else None
                ),
                "header_text": header_text,
                "description_text": description_text,
                "active_start": (
                    active_period.start
                    if active_period and active_period.HasField("start")
                    else None
                ),
                "active_end": (
                    active_period.end
                    if active_period and active_period.HasField("end")
                    else None
                ),
                "feed_timestamp": feed.header.timestamp,
                "route_id": route_id,
                "stop_id": stop_id,
            })

    return pd.DataFrame(rows)


def parse_elevator_raw(content: bytes) -> pd.DataFrame:
    """
    Parse XML only.
    IMPORTANT: no cleaning, normalization, truncation, or deduplication.
    """
    root = ET.fromstring(content)

    rows = []

    for element in root:
        record = dict(element.attrib)

        for child in element:
            record[child.tag] = child.text

        rows.append(record)

    return pd.DataFrame(rows)


def save_snapshot(dataset: str, raw_bytes: bytes, parsed_df: pd.DataFrame,
                  extension: str) -> None:
    now = datetime.now(timezone.utc)
    snapshot = now.strftime("%Y%m%dT%H%M%SZ")

    raw_dir = BASE_DIR / "raw_source" / dataset
    parsed_dir = BASE_DIR / "raw_parsed" / dataset

    raw_path = raw_dir / f"{dataset}_{snapshot}.{extension}"
    csv_path = parsed_dir / f"{dataset}_{snapshot}.csv"

    save_raw_bytes(raw_bytes, raw_path)

    parsed_dir.mkdir(parents=True, exist_ok=True)
    parsed_df.to_csv(csv_path, index=False)

    print(f"  RAW source : {raw_path}")
    print(f"  RAW parsed : {csv_path}")
    print(f"  Rows       : {len(parsed_df):,}")


def collect_once() -> None:
    print("\n========== RAW REALTIME SNAPSHOT ==========")

    # Trip updates
    for source, path in TRIP_FEEDS.items():
        try:
            url = BASE + path
            content = http_get(url)

            df = parse_trip_updates_raw(content, source)

            # Snapshot metadata is added only to the filename/path.
            # The actual parsed source fields are not cleaned.
            save_snapshot(
                f"trip_updates_{source}",
                content,
                df,
                "pb",
            )

        except Exception as exc:
            print(f"[ERROR] Trip feed {source}: {exc}")

    # Alerts
    try:
        content = http_get(ALERTS_URL)
        df = parse_alerts_raw(content)
        save_snapshot("alerts", content, df, "pb")
    except Exception as exc:
        print(f"[ERROR] Alerts: {exc}")

    # Elevator / escalator outages
    try:
        content = http_get(ELEVATOR_URL)
        df = parse_elevator_raw(content)
        save_snapshot("elevator_outages", content, df, "xml")
    except Exception as exc:
        print(f"[ERROR] Elevator outages: {exc}")


def main() -> None:
    collect_once()

    print("\nRAW REALTIME INGESTION COMPLETE.")
    print("No cleaning, deduplication, SQL loading, or data modeling was performed.")


if __name__ == "__main__":
    main()
