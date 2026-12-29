import base64
import gzip
import json
import logging
import os
import shutil
import tempfile
import urllib.request
from pathlib import Path

import psycopg
from dotenv import load_dotenv

from schedule_uploader import parse_database_connection_string


BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

USERNAME = os.getenv("NR_USERNAME")
PASSWORD = os.getenv("NR_PASSWORD")
DATABASE_CONNECTION = os.getenv("NeonConnection")

SMART_URL = (
    "https://publicdatafeeds.networkrail.co.uk/ntrod/"
    "SupportingFileAuthenticate?type=SMART"
)
UPLOAD_BATCH_SIZE = 1000
FIELD_MAPPING = (
    ("FROMBERTH", "from_berth"),
    ("TOBERTH", "to_berth"),
    ("STANOX", "stanox_id"),
    ("STEPTYPE", "step_type"),
    ("TD", "td_area"),
    ("TOLINE", "to_line"),
    ("FROMLINE", "from_line"),
    ("ROUTE", "route"),
    ("EVENT", "event"),
    ("STANME", "stanme"),
    ("BERTHOFFSET", "offset"),
    ("PLATFORM", "platform"),
)
INTEGER_FIELDS = {"BERTHOFFSET", "PLATFORM"}
INSERT_SQL = """
    INSERT INTO public.berth_mapping (
        from_berth,
        to_berth,
        stanox_id,
        step_type,
        td_area,
        to_line,
        from_line,
        route,
        event,
        stanme,
        "offset",
        platform
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
)


def download_smart_dataset(username, password):
    token = base64.b64encode(
        f"{username}:{password}".encode("utf-8")
    ).decode("ascii")
    request = urllib.request.Request(
        SMART_URL,
        headers={"User-Agent": "railway-td-smart-uploader"},
    )
    request.add_unredirected_header("Authorization", f"Basic {token}")

    with tempfile.NamedTemporaryFile(
        prefix="railway-smart-",
        suffix=".download",
        delete=False,
    ) as temporary_file:
        download_path = Path(temporary_file.name)

    downloaded = False
    try:
        logging.info("Downloading the latest Network Rail SMART dataset...")
        with urllib.request.urlopen(request, timeout=120) as response:
            with download_path.open("wb") as destination:
                shutil.copyfileobj(response, destination)
        downloaded = True
    finally:
        if not downloaded and download_path.exists():
            download_path.unlink()

    return download_path


def iter_smart_rows(dataset_path):
    with dataset_path.open("rb") as source:
        is_gzip = source.read(2) == b"\x1f\x8b"

    opener = gzip.open if is_gzip else open
    with opener(dataset_path, "rt", encoding="utf-8-sig") as source:
        payload = json.load(source)

    if not isinstance(payload, dict):
        raise ValueError("SMART JSON root must be an object")
    records = payload.get("BERTHDATA")
    if not isinstance(records, list):
        raise ValueError("SMART JSON is missing its BERTHDATA array")

    for record_number, record in enumerate(records, start=1):
        if not isinstance(record, dict):
            raise ValueError(
                f"SMART BERTHDATA record {record_number} must be an object"
            )
        row = []
        for source_field, _ in FIELD_MAPPING:
            raw_value = record.get(source_field)
            if isinstance(raw_value, (dict, list)):
                raise ValueError(
                    f"Invalid {source_field} value in SMART record "
                    f"{record_number}: expected a scalar"
                )
            value = str(raw_value).strip() if raw_value is not None else ""
            if not value:
                row.append(None)
            elif source_field in INTEGER_FIELDS:
                try:
                    row.append(int(value))
                except ValueError as exc:
                    raise ValueError(
                        f"Invalid {source_field} value in SMART record "
                        f"{record_number}: {value!r}"
                    ) from exc
            else:
                row.append(value)
        yield tuple(row)


def replace_berth_mapping(connection_string, dataset_path):
    inserted_rows = 0
    batch = []

    conninfo = parse_database_connection_string(connection_string)
    with psycopg.connect(conninfo) as connection:
        with connection.cursor() as cursor:
            cursor.execute("DELETE FROM public.berth_mapping")
            for row in iter_smart_rows(dataset_path):
                batch.append(row)
                if len(batch) >= UPLOAD_BATCH_SIZE:
                    cursor.executemany(INSERT_SQL, batch)
                    inserted_rows += len(batch)
                    batch.clear()

            if batch:
                cursor.executemany(INSERT_SQL, batch)
                inserted_rows += len(batch)

            if inserted_rows == 0:
                raise ValueError(
                    "SMART dataset contains no data rows; "
                    "existing berth mappings were not changed"
                )

    return inserted_rows


def main():
    if not USERNAME or not PASSWORD:
        raise ValueError("Set NR_USERNAME and NR_PASSWORD in your .env file")
    if not DATABASE_CONNECTION:
        raise ValueError("Set NeonConnection in your .env file")

    download_path = download_smart_dataset(USERNAME, PASSWORD)
    try:
        row_count = replace_berth_mapping(
            DATABASE_CONNECTION,
            download_path,
        )
    finally:
        download_path.unlink(missing_ok=True)

    logging.info(
        "Replaced public.berth_mapping with %s rows from the latest SMART dataset",
        row_count,
    )


if __name__ == "__main__":
    main()
