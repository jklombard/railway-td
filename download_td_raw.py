import csv
import json
import logging
import os
import threading
import time
from pathlib import Path

import psycopg
import stomp
from dotenv import load_dotenv

from schedule_uploader import parse_database_connection_string


BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

USERNAME = os.getenv("NR_USERNAME")
PASSWORD = os.getenv("NR_PASSWORD")
DATABASE_CONNECTION = os.getenv("NeonConnection")

HOST = "publicdatafeeds.networkrail.co.uk"
PORT = 61618
TOPIC = "/topic/TD_ALL_SIG_AREA"
OUTPUT_FILE = BASE_DIR / "data" / "td_movements_enriched.csv"
MOVEMENT_TYPES = {"CA", "CB", "CC"}
CSV_COLUMNS = [
    "time",
    "area_id",
    "msg_type",
    "from",
    "to",
    "descr",
    "stanox",
    "train_uid",
    "origin_tiploc",
    "termination_tiploc",
    "scheduled_arrival_time",
    "scheduled_departure_time",
]
MOVEMENT_LOOKUP_SQL = """
    WITH stanox_candidates AS (
        SELECT DISTINCT stanox_id, 1 AS priority
        FROM public.berth_mapping
        WHERE from_berth = %s
          AND to_berth = %s
          AND td_area = %s
          AND stanox_id IS NOT NULL

        UNION ALL

        SELECT DISTINCT stanox_id, 2 AS priority
        FROM public.berth_mapping AS bm
        WHERE to_berth = %s
          AND td_area = %s
          AND stanox_id IS NOT NULL

        UNION ALL

        SELECT DISTINCT stanox_id, 3 AS priority
        FROM public.berth_mapping
        WHERE from_berth = %s
          AND to_berth = %s
          AND stanox_id IS NOT NULL

        UNION ALL

        SELECT DISTINCT stanox_id, 4 AS priority
        FROM public.berth_mapping
        WHERE to_berth = %s
          AND stanox_id IS NOT NULL
    ),
    candidate_stanox AS (
        SELECT DISTINCT stanox_id
        FROM stanox_candidates
        WHERE priority = (SELECT MIN(priority) FROM stanox_candidates)
    ),
    uk_clock AS (
        SELECT (CURRENT_TIMESTAMP AT TIME ZONE 'Europe/London')::time
           AS local_time
    ),
    matching_schedules AS (
        SELECT
            s.train_uid,
            s.origin_tiploc,
            s.termination_tiploc,
            s.scheduled_arrival_time,
            s.scheduled_departure_time
        FROM public.schedule AS s
        CROSS JOIN uk_clock
        WHERE UPPER(BTRIM(s.headcode)) = %s
          AND s.scheduled_departure_time IS NOT NULL
          AND s.scheduled_arrival_time IS NOT NULL
          AND (
             (
                 s.scheduled_departure_time <= s.scheduled_arrival_time
                 AND uk_clock.local_time BETWEEN
                     s.scheduled_departure_time
                     AND s.scheduled_arrival_time
             )
             OR (
                 s.scheduled_departure_time > s.scheduled_arrival_time
                 AND (
                     uk_clock.local_time >= s.scheduled_departure_time
                     OR uk_clock.local_time <= s.scheduled_arrival_time
                 )
             )
          )
    )
    SELECT
        (
            SELECT STRING_AGG(stanox_id, ';' ORDER BY stanox_id)
            FROM candidate_stanox
        ),
        (
            SELECT STRING_AGG(train_uid, ';' ORDER BY train_uid)
            FROM matching_schedules
        ),
        (
            SELECT STRING_AGG(
                COALESCE(origin_tiploc, ''),
                ';' ORDER BY train_uid
            )
            FROM matching_schedules
        ),
        (
            SELECT STRING_AGG(
                COALESCE(termination_tiploc, ''),
                ';' ORDER BY train_uid
            )
            FROM matching_schedules
        ),
        (
            SELECT STRING_AGG(
                TO_CHAR(scheduled_arrival_time, 'HH24:MI'),
                ';' ORDER BY train_uid
            )
            FROM matching_schedules
        ),
        (
            SELECT STRING_AGG(
                TO_CHAR(scheduled_departure_time, 'HH24:MI'),
                ';' ORDER BY train_uid
            )
            FROM matching_schedules
        )
"""

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
)


def iter_payload_entities(payload):
    if isinstance(payload, dict):
        envelopes = [payload]
    elif isinstance(payload, list):
        envelopes = payload
    else:
        raise ValueError("TD payload must be a JSON object or array")

    for envelope in envelopes:
        if not isinstance(envelope, dict):
            raise ValueError("Each item in a TD payload must be a JSON object")

        if "msg_type" in envelope:
            yield envelope
            continue

        for value in envelope.values():
            entities = value if isinstance(value, list) else [value]
            for entity in entities:
                if not isinstance(entity, dict):
                    raise ValueError("Each TD entity must be a JSON object")
                yield entity


def ensure_csv_schema(output_file):
    if not output_file.exists() or output_file.stat().st_size == 0:
        return

    temp_file = output_file.with_name(output_file.name + ".tmp")
    try:
        with output_file.open(
            "r",
            newline="",
            encoding="utf-8-sig",
        ) as source:
            reader = csv.DictReader(source)
            old_columns = reader.fieldnames
            if old_columns == CSV_COLUMNS:
                return
            if old_columns is None or not set(old_columns).issubset(CSV_COLUMNS):
                raise ValueError(
                    f"Existing CSV at {output_file} has an incompatible header"
                )

            with temp_file.open(
                "w",
                newline="",
                encoding="utf-8",
            ) as destination:
                writer = csv.DictWriter(
                    destination,
                    fieldnames=CSV_COLUMNS,
                )
                writer.writeheader()
                writer.writerows(reader)

        os.replace(temp_file, output_file)
    except Exception:
        if temp_file.exists():
            temp_file.unlink()
        raise


def lookup_movement_details(database, entity):
    headcode = entity.get("descr")
    parameters = (
        entity.get("from") or None,
        entity.get("to") or None,
        entity.get("area_id") or None,
        entity.get("to") or None,
        entity.get("area_id") or None,
        entity.get("from") or None,
        entity.get("to") or None,
        entity.get("to") or None,
        headcode.strip().upper() if isinstance(headcode, str) else None,
    )
    with database.cursor() as cursor:
        cursor.execute(MOVEMENT_LOOKUP_SQL, parameters)
        (
            stanox,
            train_uids,
            origins,
            terminations,
            arrivals,
            departures,
        ) = cursor.fetchone()

    return {
        "stanox": stanox or "",
        "train_uid": train_uids or "",
        "origin_tiploc": origins or "",
        "termination_tiploc": terminations or "",
        "scheduled_arrival_time": arrivals or "",
        "scheduled_departure_time": departures or "",
    }


class TDListener(stomp.ConnectionListener):
    def __init__(self, connection, database, output_file):
        self.connection = connection
        self.database = database
        self.output_file = output_file
        self.write_lock = threading.Lock()
        self.database_lock = threading.Lock()
        self.output_file.parent.mkdir(parents=True, exist_ok=True)
        ensure_csv_schema(self.output_file)
        self.csv_file = self.output_file.open(
            "a",
            newline="",
            encoding="utf-8",
        )
        self.writer = csv.DictWriter(
            self.csv_file,
            fieldnames=CSV_COLUMNS,
        )
        if self.output_file.stat().st_size == 0:
            self.writer.writeheader()
            self.csv_file.flush()

    def on_message(self, frame):
        try:
            raw_payload = (
                frame.body.decode("utf-8")
                if isinstance(frame.body, bytes)
                else frame.body
            )
            payload = json.loads(raw_payload)
            records = []
            for entity in iter_payload_entities(payload):
                msg_type = entity.get("msg_type")
                if msg_type not in MOVEMENT_TYPES:
                    continue

                record = {
                    column: (
                        ""
                        if entity.get(column) is None
                        else entity[column]
                    )
                    for column in CSV_COLUMNS
                }
                with self.database_lock:
                    record.update(
                        lookup_movement_details(self.database, entity)
                    )
                records.append(record)

            with self.write_lock:
                self.writer.writerows(records)
                self.csv_file.flush()

            self.connection.ack(frame.headers["message-id"])
            if records:
                logging.info(
                    "Saved %s CA/CB/CC movements from sequence %s",
                    len(records),
                    frame.headers.get("SequenceNumber"),
                )
        except Exception:
            logging.exception(
                "Could not process TD message sequence=%s; "
                "message left unacknowledged",
                frame.headers.get("SequenceNumber"),
            )

    def on_error(self, frame):
        logging.error("Network Rail STOMP error: %s", frame.body)

    def on_disconnected(self):
        logging.warning("Disconnected from Network Rail TD feed")

    def close(self):
        with self.write_lock:
            self.csv_file.close()


def main():
    if not USERNAME or not PASSWORD:
        raise ValueError("Set NR_USERNAME and NR_PASSWORD in your .env file")
    if not DATABASE_CONNECTION:
        raise ValueError("Set NeonConnection in your .env file")

    database = psycopg.connect(
        parse_database_connection_string(DATABASE_CONNECTION),
        autocommit=True,
    )

    connection = stomp.Connection12(
        [(HOST, PORT)],
        auto_decode=False,
        heartbeats=(5000, 5000),
    )
    listener = TDListener(connection, database, OUTPUT_FILE)
    connection.set_listener("td-raw", listener)

    try:
        logging.info("Connecting to Network Rail TD feed...")
        connection.connect(
            username=USERNAME,
            passcode=PASSWORD,
            wait=True,
        )
        connection.subscribe(
            destination=TOPIC,
            id="td-raw",
            ack="client-individual",
        )
        logging.info(
            "Receiving TD entities; appending to %s. Press Ctrl+C to stop.",
            OUTPUT_FILE,
        )
        while connection.is_connected():
            time.sleep(1)
    except KeyboardInterrupt:
        logging.info("Stopping raw TD download")
    finally:
        if connection.is_connected():
            connection.disconnect()
        listener.close()
        database.close()
        logging.info("Finished.")


if __name__ == "__main__":
    main()
