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
MOVEMENT_TYPES = {"CA", "CB", "CC"}
STANOX_LOOKUP_SQL = """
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
    )
    SELECT stanox_id
    FROM candidate_stanox
    ORDER BY stanox_id
"""
SCHEDULE_LOOKUP_SQL = """
    WITH uk_clock AS (
        SELECT (CURRENT_TIMESTAMP AT TIME ZONE 'Europe/London')::time
            AS local_time
    )
    SELECT
        s.train_uid,
        s.origin_tiploc,
        s.termination_tiploc,
        TO_CHAR(s.scheduled_arrival_time, 'HH24:MI'),
        TO_CHAR(s.scheduled_departure_time, 'HH24:MI'),
        s.toc_code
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
    ORDER BY s.train_uid
"""
HEADCODE_EXISTS_SQL = """
    SELECT EXISTS (
        SELECT 1
        FROM public.schedule
        WHERE UPPER(BTRIM(headcode)) = %s
    )
"""
DELETE_HEADCODE_SQL = """
    DELETE FROM public.td_movements_enriched
    WHERE UPPER(BTRIM(descr)) = %s
"""
DELETE_EXPIRED_MOVEMENTS_SQL = """
    WITH local_clock AS (
        SELECT CURRENT_TIMESTAMP AT TIME ZONE 'Europe/London' AS local_now
    ),
    movement_arrivals AS (
        SELECT
            id,
            TO_TIMESTAMP("time" / 1000.0)
                AT TIME ZONE 'Europe/London' AS movement_local,
            scheduled_departure_time::time AS departure_time,
            scheduled_arrival_time::time AS arrival_time
        FROM public.td_movements_enriched
        WHERE "time" IS NOT NULL
          AND scheduled_departure_time IS NOT NULL
          AND scheduled_arrival_time IS NOT NULL
    ),
    expired_movements AS (
        SELECT movement_arrivals.id
        FROM movement_arrivals
        CROSS JOIN local_clock
        WHERE CASE
            WHEN departure_time <= arrival_time
                THEN movement_local::date + arrival_time
            WHEN movement_local::time <= arrival_time
                THEN movement_local::date + arrival_time
            ELSE movement_local::date + 1 + arrival_time
        END < local_clock.local_now
    )
    DELETE FROM public.td_movements_enriched AS movement
    USING expired_movements
    WHERE movement.id = expired_movements.id
"""
INSERT_MOVEMENT_SQL = """
    INSERT INTO public.td_movements_enriched (
        time,
        area_id,
        msg_type,
        "from",
        "to",
        descr,
        stanox,
        train_uid,
        origin_tiploc,
        termination_tiploc,
        scheduled_arrival_time,
        scheduled_departure_time,
        toc
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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


def lookup_movement_details(database, entity):
    headcode = entity.get("descr")
    if not isinstance(headcode, str) or not headcode.strip():
        raise ValueError("TD movement is missing its headcode in descr")

    stanox_parameters = (
        entity.get("from") or None,
        entity.get("to") or None,
        entity.get("area_id") or None,
        entity.get("to") or None,
        entity.get("area_id") or None,
        entity.get("from") or None,
        entity.get("to") or None,
        entity.get("to") or None,
    )
    with database.cursor() as cursor:
        cursor.execute(
            HEADCODE_EXISTS_SQL,
            (headcode.strip().upper(),),
        )
        if not cursor.fetchone()[0]:
            return False, [], []

        cursor.execute(STANOX_LOOKUP_SQL, stanox_parameters)
        stanox_ids = [row[0] for row in cursor.fetchall()]

        cursor.execute(
            SCHEDULE_LOOKUP_SQL,
            (headcode.strip().upper(),),
        )
        schedules = cursor.fetchall()

    return True, stanox_ids, schedules


def parse_movement_time(value):
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid TD movement time: {value!r}") from exc


def replace_headcode_movements(database, entity):
    headcode = entity.get("descr")
    if not isinstance(headcode, str) or not headcode.strip():
        raise ValueError("TD movement is missing its headcode in descr")

    with database.transaction():
        headcode_exists, stanox_ids, schedules = lookup_movement_details(
            database,
            entity,
        )
        if not headcode_exists:
            return 0, False
        if not schedules:
            return 0, True

        movement_time = parse_movement_time(entity.get("time"))
        stanox_values = stanox_ids or [None]
        schedule_values = schedules or [
            (None, None, None, None, None, None)
        ]
        movement_rows = [
            (
                movement_time,
                entity.get("area_id"),
                entity.get("msg_type"),
                entity.get("from"),
                entity.get("to"),
                headcode,
                stanox_id,
                train_uid,
                origin_tiploc,
                termination_tiploc,
                arrival_time,
                departure_time,
                toc_code,
            )
            for stanox_id in stanox_values
            for (
                train_uid,
                origin_tiploc,
                termination_tiploc,
                arrival_time,
                departure_time,
                toc_code,
            ) in schedule_values
        ]

        with database.cursor() as cursor:
            cursor.execute(
                DELETE_HEADCODE_SQL,
                (headcode.strip().upper(),),
            )
            cursor.executemany(INSERT_MOVEMENT_SQL, movement_rows)

    return len(movement_rows), False


def delete_expired_movements(database):
    with database.transaction():
        with database.cursor() as cursor:
            cursor.execute(DELETE_EXPIRED_MOVEMENTS_SQL)
            return cursor.rowcount


class TDListener(stomp.ConnectionListener):
    def __init__(self, connection, database, database_lock, skip_counts):
        self.connection = connection
        self.database = database
        self.database_lock = database_lock
        self.skip_counts = skip_counts

    def on_message(self, frame):
        try:
            raw_payload = (
                frame.body.decode("utf-8")
                if isinstance(frame.body, bytes)
                else frame.body
            )
            payload = json.loads(raw_payload)
            processed_movements = 0
            inserted_rows = 0
            skipped_for_schedule_window = 0
            total_schedule_window_skips = 0
            for entity in iter_payload_entities(payload):
                msg_type = entity.get("msg_type")
                if msg_type not in MOVEMENT_TYPES:
                    continue

                with self.database_lock:
                    row_count, schedule_window_skipped = replace_headcode_movements(
                        self.database,
                        entity,
                    )
                    inserted_rows += row_count
                    if schedule_window_skipped:
                        skipped_for_schedule_window += 1
                        self.skip_counts["schedule_window"] += 1
                    total_schedule_window_skips = self.skip_counts[
                        "schedule_window"
                    ]
                processed_movements += 1

            self.connection.ack(frame.headers["message-id"])
            if processed_movements:
                logging.info(
                    "Processed %s headcode movement(s); wrote %s rows from "
                    "sequence %s",
                    processed_movements,
                    inserted_rows,
                    frame.headers.get("SequenceNumber"),
                )
            if skipped_for_schedule_window:
                logging.info(
                    "Skipped %s movement(s) because no schedule was active "
                    "at the current UK time (%s such skips since startup)",
                    skipped_for_schedule_window,
                    total_schedule_window_skips,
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


def main():
    if not USERNAME or not PASSWORD:
        raise ValueError("Set NR_USERNAME and NR_PASSWORD in your .env file")
    if not DATABASE_CONNECTION:
        raise ValueError("Set NeonConnection in your .env file")

    database = psycopg.connect(
        parse_database_connection_string(DATABASE_CONNECTION),
        autocommit=True,
    )

    try:
        database_lock = threading.Lock()
        skip_counts = {"schedule_window": 0}
        while True:
            connection = stomp.Connection12(
                [(HOST, PORT)],
                auto_decode=False,
                heartbeats=(5000, 5000),
            )
            listener = TDListener(
                connection,
                database,
                database_lock,
                skip_counts,
            )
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
                    "Receiving TD entities; replacing movement rows in "
                    "public.td_movements_enriched. Press Ctrl+C to stop."
                )
                next_expiration_cleanup = time.monotonic()
                while connection.is_connected():
                    if time.monotonic() >= next_expiration_cleanup:
                        try:
                            with database_lock:
                                deleted_count = delete_expired_movements(
                                    database
                                )
                            if deleted_count:
                                logging.info(
                                    "Deleted %s movement rows after their "
                                    "scheduled arrivals passed",
                                    deleted_count,
                                )
                        except Exception:
                            logging.exception(
                                "Could not delete expired movement rows"
                            )
                        next_expiration_cleanup = (
                            time.monotonic() + 60
                        )
                    time.sleep(1)
                logging.warning(
                    "TD connection lost; retrying in 5 seconds"
                )
            except KeyboardInterrupt:
                logging.info("Stopping TD listener")
                break
            except Exception:
                logging.exception(
                    "TD connection failed; retrying in 5 seconds"
                )
            finally:
                if connection.is_connected():
                    connection.disconnect()

            time.sleep(5)
    finally:
        database.close()
        logging.info("Finished.")


if __name__ == "__main__":
    main()
