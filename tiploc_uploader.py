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

CORPUS_URL = (
    "https://publicdatafeeds.networkrail.co.uk/ntrod/"
    "SupportingFileAuthenticate?type=CORPUS"
)
UPLOAD_BATCH_SIZE = 1000
FIELD_MAPPING = (
    ("TIPLOC", "tiploc_code"),
    ("UIC", "uic"),
    ("3ALPHA", "three_alpha"),
    ("NLCDESC", "description"),
    ("STANOX", "stanox_code"),
    ("NLCDESC16", "short_description"),
    ("NLC", "nlc"),
)
INSERT_SQL = """
    INSERT INTO public.tiploc_mapping (
        tiploc_code,
        uic,
        three_alpha,
        description,
        stanox_code,
        short_description,
        nlc
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s)
"""

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
)


def download_corpus_dataset(username, password):
    token = base64.b64encode(
        f"{username}:{password}".encode("utf-8")
    ).decode("ascii")
    request = urllib.request.Request(
        CORPUS_URL,
        headers={"User-Agent": "railway-td-tiploc-uploader"},
    )
    request.add_unredirected_header("Authorization", f"Basic {token}")

    with tempfile.NamedTemporaryFile(
        prefix="railway-corpus-",
        suffix=".download",
        delete=False,
    ) as temporary_file:
        download_path = Path(temporary_file.name)

    downloaded = False
    try:
        logging.info("Downloading the latest Network Rail CORPUS dataset...")
        with urllib.request.urlopen(request, timeout=120) as response:
            with download_path.open("wb") as destination:
                shutil.copyfileobj(response, destination)
        downloaded = True
    finally:
        if not downloaded and download_path.exists():
            download_path.unlink()

    return download_path


def iter_tiploc_rows(dataset_path):
    with dataset_path.open("rb") as source:
        is_gzip = source.read(2) == b"\x1f\x8b"

    opener = gzip.open if is_gzip else open
    with opener(dataset_path, "rt", encoding="utf-8-sig") as source:
        payload = json.load(source)

    if not isinstance(payload, dict):
        raise ValueError("CORPUS JSON root must be an object")
    records = payload.get("TIPLOCDATA")
    if not isinstance(records, list):
        raise ValueError("CORPUS JSON is missing its TIPLOCDATA array")

    for record_number, record in enumerate(records, start=1):
        if not isinstance(record, dict):
            raise ValueError(
                f"CORPUS TIPLOCDATA record {record_number} must be an object"
            )

        yield tuple(
            (
                str(record[source_field]).strip()
                if record.get(source_field) is not None
                and str(record[source_field]).strip()
                else None
            )
            for source_field, _ in FIELD_MAPPING
        )


def replace_tiploc_mapping(connection_string, dataset_path):
    inserted_rows = 0
    batch = []

    conninfo = parse_database_connection_string(connection_string)
    with psycopg.connect(conninfo) as connection:
        with connection.cursor() as cursor:
            cursor.execute("DELETE FROM public.tiploc_mapping")
            for row in iter_tiploc_rows(dataset_path):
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
                    "CORPUS dataset contains no data rows; "
                    "existing TIPLOC mappings were not changed"
                )

    return inserted_rows


def main():
    if not USERNAME or not PASSWORD:
        raise ValueError("Set NR_USERNAME and NR_PASSWORD in your .env file")
    if not DATABASE_CONNECTION:
        raise ValueError("Set NeonConnection in your .env file")

    download_path = download_corpus_dataset(USERNAME, PASSWORD)
    try:
        row_count = replace_tiploc_mapping(
            DATABASE_CONNECTION,
            download_path,
        )
    finally:
        download_path.unlink(missing_ok=True)

    logging.info(
        "Replaced public.tiploc_mapping with %s rows from the latest CORPUS dataset",
        row_count,
    )


if __name__ == "__main__":
    main()
