#!/usr/bin/env python3
"""
MTA RAW STATIC DATA INGESTION

Purpose:
    Download the original MTA GTFS Static feeds and extract their files
    WITHOUT cleaning, transformation, deduplication, modeling, or SQL loading.

Output:
    mta_raw_data/
        static/
            subway/
                raw_source.zip
                agency.txt
                routes.txt
                stops.txt
                trips.txt
                stop_times.txt
                ...
            lirr/
                raw_source.zip
                ...
            mnr/
                raw_source.zip
                ...

The extracted files are copied byte-for-byte from the ZIP archive
except for the ZIP container itself. No row/column cleaning is performed.
"""

from pathlib import Path
import zipfile
import requests

BASE_DIR = Path("mta_raw_data") / "static"

FEEDS = {
    "subway": "https://rrgtfsfeeds.s3.amazonaws.com/gtfs_supplemented.zip",
    "lirr": "https://rrgtfsfeeds.s3.amazonaws.com/gtfslirr.zip",
    "mnr": "https://rrgtfsfeeds.s3.amazonaws.com/gtfsmnr.zip",
}


def download(url: str, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)

    with requests.get(url, timeout=180, stream=True) as response:
        response.raise_for_status()
        with destination.open("wb") as f:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    f.write(chunk)


def extract_raw(zip_path: Path, output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)

    with zipfile.ZipFile(zip_path, "r") as zf:
        for member in zf.infolist():
            if member.is_dir():
                continue

            # Keep the original filename/content from the feed.
            target = output_dir / Path(member.filename).name
            target.write_bytes(zf.read(member))


def main() -> None:
    for name, url in FEEDS.items():
        feed_dir = BASE_DIR / name
        zip_path = feed_dir / "raw_source.zip"

        print(f"\n[{name.upper()}] Downloading raw GTFS feed...")
        download(url, zip_path)

        print(f"[{name.upper()}] Extracting raw files...")
        extract_raw(zip_path, feed_dir)

        print(f"[{name.upper()}] RAW data saved to: {feed_dir}")

    print("\nRAW STATIC INGESTION COMPLETE.")
    print("No cleaning, deduplication, transformation, modeling, or SQL was performed.")


if __name__ == "__main__":
    main()
