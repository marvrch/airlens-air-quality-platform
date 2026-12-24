"""AirLens local ingestion: fetch 3 air quality APIs, land JSON, upload to the lakehouse."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from databricks.sdk import WorkspaceClient

import argparse
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from dotenv import load_dotenv

import requests

load_dotenv()

OPENWEATHER_KEY =  os.environ.get("OPENWEATHER_KEY" , "")
WAQI_TOKEN = os.environ.get("WAQI_TOKEN" , "")
OPENAQ_KEY  = os.environ.get("OPENAQ_KEY", "")
DATABRICKS_HOST = os.environ.get("DATABRICKS_HOST", "")


VOLUME_ROOT = "/Volumes/airlens/core/landing"
LOCAL_LANDING = Path(__file__).parent / "landing"


CITIES = [
    ("Delhi", "IN", 28.6139, 77.2090),
    ("Mumbai", "IN", 19.0760, 72.8777),
    ("Bengaluru", "IN", 12.9716, 77.5946),
    ("Kolkata", "IN", 22.5726, 88.3639),
    ("Chennai", "IN", 13.0827, 80.2707),
    ("Hyderabad", "IN", 17.3850, 78.4867),
    ("Beijing", "CN", 39.9042, 116.4074),
    ("Shanghai", "CN", 31.2304, 121.4737),
    ("Tokyo", "JP", 35.6762, 139.6503),
    ("Jakarta", "ID", -6.2088, 106.8456),
    ("Bangkok", "TH", 13.7563, 100.5018),
    ("Dubai", "AE", 25.2048, 55.2708),
    ("London", "GB", 51.5074, -0.1278),
    ("Paris", "FR", 48.8566, 2.3522),
    ("Berlin", "DE", 52.5200, 13.4050),
    ("New York", "US", 40.7128, -74.0060),
    ("Los Angeles", "US", 34.0522, -118.2437),
    ("Mexico City", "MX", 19.4326, -99.1332),
    ("Sao Paulo", "BR", -23.5505, -46.6333),
    ("Lagos", "NG", 6.5244, 3.3792),
]


def fetch_with_backoff(
        url: str, 
        params:Mapping[str, str | int | float] | None = None, 
        headers: Mapping[str, str] | None = None, 
        max_retries: int = 4, 
        delay: float= 2 
    ):
    """Fetch JSON with exponential backoff for network errors, HTTP 429, and 5xx.

    Other HTTP errors fail immediately. max_retries counts total attempts,
    including the first request.
    """
    for attempt in range(1, max_retries+1):
        try:
            resp = requests.get(url=url, params=params, headers=headers, timeout=30)

        except(requests.exceptions.ConnectionError, requests.exceptions.Timeout) as exc:
            reason = type(exc).__name__

        else:

            if resp.status_code != 429 and resp.status_code < 500:
                resp.raise_for_status() # 401/403 just stop right here
                return resp.json()

            reason = f"HTTP {resp.status_code}"

        if attempt < max_retries:
            print(f"{reason}: attempt {attempt}/{max_retries}, retry in {delay}s")
            time.sleep(delay)
            delay *= 2

    raise RuntimeError(f"gave up after {max_retries} retries: {url}") from None


def land(source: str, city: str, payload: dict[str, Any], run_id: str) -> Path:
    """Save an API response with its run, source, city, and UTC fetch timestamp.

    Return the JSON path relative to LOCAL_LANDING, using the
    source/YYYY-MM-DD directory layout.
    """
    now = datetime.now(timezone.utc)

    data = {
        "run_id" : run_id,
        "source" : source,
        "city" : city,
        "fetched_at_utc" : now.isoformat(),
        "payload": payload
    }
    day = now.strftime("%Y-%m-%d")
    rel = Path(source) / day / f"{city.lower().replace(" ", "_")}_{int(now.timestamp())}.json"
    path = LOCAL_LANDING / rel

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data))

    return rel


def fetch_openweather(run_id: str) -> int:
    """Fetch pollution and weather for each city into one JSON envelope.

    Return the number of cities processed.
    """
    n = 0
    for city, country, lat, lon in CITIES:
        pollution = fetch_with_backoff(
            url="https://api.openweathermap.org/data/2.5/air_pollution",
            params={
                "lat" : lat,
                "lon" : lon,
                "appid" : OPENWEATHER_KEY
            },
            delay=4)    
        weather = fetch_with_backoff(
            url="https://api.openweathermap.org/data/2.5/weather",
            params={
                "lat" : lat,
                "lon" : lon,
                "appid" : OPENWEATHER_KEY,
                "units" : "metric"
            },
            delay=4)
        
        land(
            source="openweather",
            city=city,
            payload={
                "pollution" : pollution,
                 "weather" : weather},
            run_id=run_id
        )

        n+=1
        time.sleep(2) 

    return n


def fetch_waqi(run_id: str) -> int:
    """Land WAQI responses and return the number of cities processed.

    Preserve API-level error envelopes in raw storage; Silver filters
    unsuccessful responses.
    """
    n = 0
    for city, country, lat, lon in CITIES:
        data = fetch_with_backoff(
            url=f"https://api.waqi.info/feed/geo:{lat};{lon}/",
            params={"token" : WAQI_TOKEN}
            )
        
        land(
            source="waqi",
            city=city,
            payload=data,
            run_id=run_id
        )

        n+=1
        time.sleep(1)
    
    return n


def fetch_openaq(run_id: str) -> int:
    """Land up to five OpenAQ locations within 25 km of each query city.

    Return the number of cities processed. This endpoint supplies station
    metadata rather than pollutant measurements.
    """
    n = 0
    headers={"X-API-Key" : OPENAQ_KEY}

    for city, country, lat, lon in CITIES:
        data = fetch_with_backoff(
            url="https://api.openaq.org/v3/locations",
            headers=headers,
            params={
                "coordinates" : f"{lat},{lon}",
                "radius" : 25000,
                "limit" : 5
            }
        )
        land(
            source="openaq",
            city=city,
            payload=data,
            run_id=run_id)
        
        n+=1
        time.sleep(1)
    return n


def upload_landing(
    files: Iterable[str] | None = None,
    client: WorkspaceClient | None = None,
    ) -> int:
    """Upload relative landing paths to the Volume and return the file count.

    files=None uploads all local JSON files. Supply a client for unattended
    Airflow execution; omitting it uses interactive browser authentication.
    """
    if client is None:
        from databricks.sdk import WorkspaceClient

        client = WorkspaceClient(
            host=DATABRICKS_HOST,
            auth_type="external-browser",
        )

    if files is None:
        files = [
            path.relative_to(LOCAL_LANDING).as_posix()
            for path in sorted(LOCAL_LANDING.rglob("*.json"))
        ]

    uploaded = 0
    for relative in files:
        path = LOCAL_LANDING / relative
        target = f"{VOLUME_ROOT}/{relative}"
        with path.open("rb") as handle:
            client.files.upload(
                file_path=target,
                contents=handle,
                overwrite=True,
            )
        uploaded += 1
        if uploaded % 10 == 0:
            print(f"uploaded {uploaded} files...")

    print(f"Uploaded {uploaded} files to {VOLUME_ROOT}")
    return uploaded


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-upload", action="store_true", help="fetch only, skip the Volume upload")
    ap.add_argument("--sources", default="openweather,waqi,openaq")
    args = ap.parse_args()

    if not DATABRICKS_HOST and not args.no_upload:
        sys.exit("set DATABRICKS_HOST or pass --no-upload")

    run_id = str(uuid.uuid4())[:8]
    sources = [s.strip() for s in args.sources.split(",")]
    print(f"run {run_id}: {len(CITIES)} cities, source: {', '.join(sources)}")

    fetchers = {
        "openweather" : fetch_openweather,
        "waqi" : fetch_waqi,
        "openaq" : fetch_openaq
    }

    for s in sources:
        try:
            n = fetchers[s](run_id)
        except requests.exceptions.RequestException as exc:
            detail = type(exc).__name__

            if exc.response is not None:
                detail += f" (HTTP {exc.response.status_code})"

            raise RuntimeError(f"{s} : {detail}") from None

        print(f"{s}: {n} cities landed locally")

    if args.no_upload:
        print(f"done (local only). Inspect {LOCAL_LANDING}")
    else:
        total = upload_landing()
        print(f"run {run_id} complete: {total} files uploaded to {VOLUME_ROOT}")

