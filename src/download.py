"""Download monthly trip files and the zone lookup into data/landing.

    python src/download.py --month 2024-01 2024-02 2024-03
"""
from __future__ import annotations

import argparse
import shutil
import urllib.error
import urllib.request
from pathlib import Path

from config import LANDING, Month

BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
ZONES_FILE = "taxi_zone_lookup.csv"


def fetch(url: str, target: Path, force: bool = False) -> bool:
    """Download url to target. Return False if the file was already there.

    The data goes to a temporary name first and is renamed only when complete, so
    an interrupted download can never be mistaken for a finished file.
    """
    if target.exists() and not force:
        return False
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(target.name + ".part")
    request = urllib.request.Request(url, headers={"User-Agent": "nyc-taxi-lakehouse"})
    try:
        with urllib.request.urlopen(request, timeout=60) as response, partial.open("wb") as file:
            shutil.copyfileobj(response, file)
            expected = response.headers.get("Content-Length")
        if expected and partial.stat().st_size != int(expected):
            raise OSError(f"{url}: got {partial.stat().st_size} of {expected} bytes")
        partial.replace(target)
    finally:
        partial.unlink(missing_ok=True)
    return True


def download_month(month: Month, landing: Path = LANDING, force: bool = False) -> Path:
    target = landing / month.file_name
    try:
        downloaded = fetch(f"{BASE_URL}/trip-data/{month.file_name}", target, force)
    except urllib.error.HTTPError as error:
        if error.code in (403, 404):
            raise SystemExit(f"{month}: no file on the TLC site. It may not be published yet.") from error
        raise
    size = target.stat().st_size / 1e6
    print(f"{month}: {'downloaded' if downloaded else 'already there'} ({size:.0f} MB)")
    return target


def main() -> None:
    parser = argparse.ArgumentParser(description="Download TLC yellow taxi files.")
    parser.add_argument("--month", nargs="+", type=Month.parse, required=True, metavar="YYYY-MM")
    parser.add_argument("--force", action="store_true", help="download again, even if the file exists")
    args = parser.parse_args()

    fetch(f"{BASE_URL}/misc/{ZONES_FILE}", LANDING / ZONES_FILE, args.force)
    for month in args.month:
        download_month(month, force=args.force)


if __name__ == "__main__":
    main()
