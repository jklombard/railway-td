import base64
import csv
import gzip
import io
import json
import logging
import os
import urllib.request
from datetime import date
from pathlib import Path

from dotenv import load_dotenv


BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

USERNAME = os.getenv("NR_USERNAME")
PASSWORD = os.getenv("NR_PASSWORD")

SCHEDULE_URL = (
    "https://publicdatafeeds.networkrail.co.uk/ntrod/"
    "CifFileAuthenticate?type=CIF_ALL_FULL_DAILY&day=toc-full"
)
NORTHERN_ATOC_CODE = "NT"
OUTPUT_DIR = BASE_DIR / "data"
OUTPUT_FILE = OUTPUT_DIR / "northern_schedule.csv"
STP_RANK = {"P": 1, "N": 2, "O": 2, "C": 3}

CSV_COLUMNS = [
    "CIF_train_uid",
    "atoc_code",
    "headcode",
    "schedule_start_date",
    "schedule_end_date",
    "schedule_days_runs",
    "CIF_stp_indicator",
    "CIF_train_category",
    "CIF_power_type",
    "location_sequence",
    "location_type",
    "tiploc_code",
    "scheduled_arrival_time",
    "scheduled_departure_time",
    "scheduled_pass_time",
    "public_arrival_time",
    "public_departure_time",
    "platform",
    "line",
    "path",
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
)


def schedule_runs_on(schedule, service_date):
    try:
        start = date.fromisoformat(schedule["schedule_start_date"][:10])
        end = date.fromisoformat(schedule["schedule_end_date"][:10])
    except (KeyError, TypeError, ValueError):
        return False

    days = schedule.get("schedule_days_runs")
    return (
        start <= service_date <= end
        and isinstance(days, str)
        and len(days) == 7
        and days[service_date.weekday()] == "1"
    )


def schedule_segment(schedule):
    segment = schedule.get("schedule_segment") or {}
    if isinstance(segment, list):
        return segment[0] if segment else {}
    return segment


def schedule_rows(schedule):
    segment = schedule_segment(schedule)
    locations = segment.get("schedule_location") or []
    headcode = (
        segment.get("signalling_id") or segment.get("CIF_headcode") or ""
    ).strip()
    atoc_code = (
        schedule.get("atoc_code") or segment.get("atoc_code") or ""
    ).strip()

    rows = []
    for sequence, location in enumerate(locations, start=1):
        rows.append(
            {
                "CIF_train_uid": schedule.get("CIF_train_uid"),
                "atoc_code": atoc_code,
                "headcode": headcode,
                "schedule_start_date": schedule.get("schedule_start_date"),
                "schedule_end_date": schedule.get("schedule_end_date"),
                "schedule_days_runs": schedule.get("schedule_days_runs"),
                "CIF_stp_indicator": schedule.get("CIF_stp_indicator"),
                "CIF_train_category": segment.get("CIF_train_category"),
                "CIF_power_type": segment.get("CIF_power_type"),
                "location_sequence": sequence,
                "location_type": location.get("location_type"),
                "tiploc_code": location.get("tiploc_code"),
                "scheduled_arrival_time": (
                    location.get("arrival")
                    or location.get("scheduled_arrival_time")
                ),
                "scheduled_departure_time": (
                    location.get("departure")
                    or location.get("scheduled_departure_time")
                ),
                "scheduled_pass_time": (
                    location.get("pass")
                    or location.get("scheduled_pass_time")
                ),
                "public_arrival_time": (
                    location.get("public_arrival")
                    or location.get("public_arrival_time")
                ),
                "public_departure_time": (
                    location.get("public_departure")
                    or location.get("public_departure_time")
                ),
                "platform": location.get("platform"),
                "line": location.get("line"),
                "path": location.get("path"),
            }
        )
    return rows


def download_northern_schedule(username, password, service_date=None):
    service_date = service_date or date.today()
    token = base64.b64encode(
        f"{username}:{password}".encode("utf-8")
    ).decode("ascii")
    request = urllib.request.Request(
        SCHEDULE_URL,
        headers={"User-Agent": "railway-td-northern-schedule"},
    )
    request.add_unredirected_header("Authorization", f"Basic {token}")

    winning_schedules = {}
    logging.info("Downloading Network Rail's daily schedule...")

    with urllib.request.urlopen(request, timeout=120) as response:
        with gzip.GzipFile(fileobj=response) as compressed:
            with io.TextIOWrapper(compressed, encoding="utf-8") as schedule_file:
                for line_number, line in enumerate(schedule_file, start=1):
                    if not line.strip():
                        continue

                    try:
                        payload = json.loads(line.lstrip("\ufeff"))
                    except json.JSONDecodeError as exc:
                        raise ValueError(
                            f"Invalid schedule JSON on line {line_number}"
                        ) from exc

                    if not isinstance(payload, dict):
                        continue
                    schedule = payload.get("JsonScheduleV1")
                    if not isinstance(schedule, dict):
                        continue
                    if not schedule_runs_on(schedule, service_date):
                        continue

                    train_uid = schedule.get("CIF_train_uid")
                    rank = STP_RANK.get(schedule.get("CIF_stp_indicator"), 0)
                    segment = schedule_segment(schedule)
                    atoc_code = (
                        schedule.get("atoc_code")
                        or segment.get("atoc_code")
                        or ""
                    ).strip().upper()
                    if (
                        not train_uid
                        or not rank
                        or atoc_code != NORTHERN_ATOC_CODE
                    ):
                        continue

                    previous = winning_schedules.get(train_uid)
                    if previous is None or rank >= previous[0]:
                        rows = [] if rank == STP_RANK["C"] else schedule_rows(schedule)
                        winning_schedules[train_uid] = (rank, rows)

    rows = [
        row
        for rank, schedule_rows_for_train in winning_schedules.values()
        if rank != STP_RANK["C"]
        for row in schedule_rows_for_train
    ]

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    with OUTPUT_FILE.open("w", newline="", encoding="utf-8") as csv_file:
        writer = csv.DictWriter(csv_file, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)

    logging.info(
        "Saved %s Northern schedule locations for %s to %s",
        len(rows),
        service_date,
        OUTPUT_FILE,
    )


def main():
    if not USERNAME or not PASSWORD:
        raise ValueError("Set NR_USERNAME and NR_PASSWORD in your .env file")

    download_northern_schedule(USERNAME, PASSWORD)


if __name__ == "__main__":
    main()
