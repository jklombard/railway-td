import base64
import csv
import gzip
import io
import json
import os
import time
import logging
import urllib.request
from pathlib import Path
from datetime import date, datetime, timezone

import stomp
from dotenv import load_dotenv


# Configuration
load_dotenv()

USERNAME = os.getenv("NR_USERNAME")
PASSWORD = os.getenv("NR_PASSWORD")

HOST = "publicdatafeeds.networkrail.co.uk"
PORT = 61618
TOPIC = "/topic/TD_ALL_SIG_AREA"
SCHEDULE_URL = (
    "https://publicdatafeeds.networkrail.co.uk/ntrod/"
    "CifFileAuthenticate?type=CIF_ALL_FULL_DAILY&day=toc-full"
)

OUTPUT_DIR = Path("data")
BATCH_SIZE = 1000
NORTHERN_ATOC_CODE = "NT"
CSV_COLUMNS = [
    "timestamp",
    "message_type",
    "headcode",
    "from_berth",
    "to_berth",
    "CIF_train_uid",
    "atoc_code",
    "schedule_location",
    "scheduled_departure_time",
    "scheduled_arrival_time",
    "CIF_train_category",
    "CIF_power_type",
]
OUTPUT_FILE = OUTPUT_DIR / "northern_movements.csv"
STP_RANK = {"P": 1, "N": 2, "O": 2, "C": 3}

OUTPUT_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s"
)


def _schedule_segment(schedule):
    segment = schedule.get("schedule_segment") or {}
    if isinstance(segment, list):
        return segment[0] if segment else {}
    return segment


def _schedule_runs_on(schedule, service_date):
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


def _schedule_for_headcode(schedule):
    segment = _schedule_segment(schedule)
    locations = segment.get("schedule_location") or []

    departure = next(
        (
            location.get("departure") or location.get("public_departure")
            for location in locations
            if location.get("departure") or location.get("public_departure")
        ),
        None,
    )
    arrival = next(
        (
            location.get("arrival") or location.get("public_arrival")
            for location in reversed(locations)
            if location.get("arrival") or location.get("public_arrival")
        ),
        None,
    )

    return {
        "CIF_train_uid": schedule.get("CIF_train_uid"),
        "atoc_code": (
            schedule.get("atoc_code") or segment.get("atoc_code") or ""
        ).strip(),
        "schedule_location": json.dumps(
            locations, ensure_ascii=True, separators=(",", ":")
        ),
        "scheduled_departure_time": departure,
        "scheduled_arrival_time": arrival,
        "CIF_train_category": segment.get("CIF_train_category"),
        "CIF_power_type": segment.get("CIF_power_type"),
    }


def load_northern_schedules(username, password, service_date=None):
    service_date = service_date or date.today()
    token = base64.b64encode(
        f"{username}:{password}".encode("utf-8")
    ).decode("ascii")
    request = urllib.request.Request(
        SCHEDULE_URL,
        headers={"User-Agent": "railway-td-schedule-lookup"},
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
                    except json.JSONDecodeError:
                        logging.warning(
                            "Skipping invalid schedule JSON on line %s",
                            line_number,
                        )
                        continue

                    if not isinstance(payload, dict):
                        continue

                    schedule = payload.get("JsonScheduleV1")
                    if not isinstance(schedule, dict):
                        continue
                    if not _schedule_runs_on(schedule, service_date):
                        continue

                    train_uid = schedule.get("CIF_train_uid")
                    rank = STP_RANK.get(schedule.get("CIF_stp_indicator"), 0)
                    if train_uid and rank and (
                        train_uid not in winning_schedules
                        or rank >= winning_schedules[train_uid][0]
                    ):
                        winning_schedules[train_uid] = (rank, schedule)

    schedules_by_headcode = {}
    for rank, schedule in winning_schedules.values():
        if rank == STP_RANK["C"]:
            continue

        segment = _schedule_segment(schedule)
        atoc_code = (
            schedule.get("atoc_code") or segment.get("atoc_code") or ""
        ).strip().upper()
        if atoc_code != NORTHERN_ATOC_CODE:
            continue

        headcode = (
            segment.get("signalling_id") or segment.get("CIF_headcode") or ""
        ).strip().upper()
        if headcode:
            schedules_by_headcode.setdefault(
                headcode, _schedule_for_headcode(schedule)
            )

    logging.info(
        "Loaded %s active Northern headcodes for %s",
        len(schedules_by_headcode),
        service_date,
    )
    return schedules_by_headcode


class TDListener(stomp.ConnectionListener):

    def __init__(self, schedules_by_headcode):
        self.records = []
        self.schedules_by_headcode = schedules_by_headcode

    def on_message(self, frame):
        try:
            messages = json.loads(frame.body)

            if isinstance(messages, dict):
                messages = [messages]

            for item in messages:

                for message_type, message in item.items():

                    # Only capture C-Class messages
                    if message_type not in [
                        "CA_MSG",
                        "CB_MSG",
                        "CC_MSG",
                        "CT_MSG"
                    ]:
                        continue

                    headcode = (message.get("descr") or "").strip().upper()
                    schedule = self.schedules_by_headcode.get(headcode)
                    if not schedule:
                        continue

                    timestamp = message.get("time")

                    record = {
                        "timestamp": (
                            datetime.fromtimestamp(int(timestamp) / 1000, tz=timezone.utc)
                            if timestamp else None
                        ),
                        "message_type": message.get("msg_type"),
                        "headcode": headcode,
                        "from_berth": message.get("from"),
                        "to_berth": message.get("to"),
                        **schedule,
                    }

                    self.records.append(record)

                    if len(self.records) >= BATCH_SIZE:
                        self.save_csv()

        except Exception:
            logging.exception("Error processing TD message")

    def save_csv(self):

        if not self.records:
            return

        file_exists = OUTPUT_FILE.exists() and OUTPUT_FILE.stat().st_size > 0
        with OUTPUT_FILE.open("a", newline="", encoding="utf-8") as csv_file:
            writer = csv.DictWriter(csv_file, fieldnames=CSV_COLUMNS)
            if not file_exists:
                writer.writeheader()
            writer.writerows(self.records)

        logging.info(
            "Saved %s records to %s",
            len(self.records),
            OUTPUT_FILE
        )

        self.records.clear()

    def on_error(self, frame):
        logging.error("STOMP error: %s", frame.body)

    def on_disconnected(self):
        logging.warning("Disconnected from Network Rail")


def main():

    if not USERNAME or not PASSWORD:
        raise ValueError(
            "Set NR_USERNAME and NR_PASSWORD in your .env file"
        )

    schedules_by_headcode = load_northern_schedules(USERNAME, PASSWORD)
    listener = TDListener(schedules_by_headcode)

    connection = stomp.Connection(
        [(HOST, PORT)],
        heartbeats=(5000, 5000)
    )

    connection.set_listener("td", listener)

    try:
        logging.info("Connecting to Network Rail...")

        connection.connect(
            username=USERNAME,
            passcode=PASSWORD,
            wait=True
        )

        connection.subscribe(
            destination=TOPIC,
            id="td-subscription",
            ack="auto"
        )

        logging.info("Receiving TD data. Press Ctrl+C to stop.")

        while True:
            time.sleep(1)

            if not connection.is_connected():
                logging.error("Connection lost. Stopping.")
                break

    except KeyboardInterrupt:
        logging.info("Stopping data collection...")

    finally:
        if connection.is_connected():
            connection.disconnect()

        listener.save_csv()

        logging.info("Finished.")


if __name__ == "__main__":
    main()