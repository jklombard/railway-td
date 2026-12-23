import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import stomp
from dotenv import load_dotenv


ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env")

NR_USERNAME = os.getenv("NR_USERNAME")
NR_PASSWORD = os.getenv("NR_PASSWORD")
NEON_CONNECTION = os.getenv("NeonConnection")
TOC_CODES = {
    code.strip().upper()
    for code in (os.getenv("TOCs") or "").split(",")
    if code.strip()
}

STOMP_HOST = "publicdatafeeds.networkrail.co.uk"
STOMP_PORT = 61618
TD_TOPIC = "/topic/TD_ALL_SIG_AREA"
MOVEMENT_TYPES = {"CA", "CC"}

SCHEDULE_INDEX_SQL = """
    SELECT train_uid, headcode
    FROM public.schedule
    WHERE upper(toc_code) = ANY(%s)
      AND headcode IS NOT NULL
"""
MOST_RECENT_CANDIDATE_SQL = """
    SELECT train_uid
    FROM public.current_train_position
    WHERE train_uid = ANY(%s)
      AND timestamp IS NOT NULL
    GROUP BY train_uid
    ORDER BY MAX(timestamp) DESC, train_uid
    LIMIT 1
"""
POSITION_FOR_UID_SQL = """
    SELECT id, timestamp
    FROM public.current_train_position
    WHERE train_uid = %s
    ORDER BY timestamp DESC NULLS LAST, id DESC
    LIMIT 1
    FOR UPDATE
"""
POSITION_UPDATE_SQL = """
    UPDATE public.current_train_position
    SET headcode = %s,
        from_berth = %s,
        to_berth = %s,
        timestamp = %s,
        td_area = %s
    WHERE id = %s
"""
POSITION_INSERT_SQL = """
    INSERT INTO public.current_train_position (
        headcode,
        from_berth,
        to_berth,
        train_uid,
        timestamp,
        td_area
    )
    VALUES (%s, %s, %s, %s, %s, %s)
"""

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
)


def parse_database_connection(value):
    """Translate a semicolon-delimited Neon connection string to libpq format."""
    if "://" in value or ";" not in value:
        return value

    fields = []
    current_field = []
    quote = None
    index = 0
    while index < len(value):
        character = value[index]
        if quote is not None:
            if character == quote:
                if index + 1 < len(value) and value[index + 1] == quote:
                    current_field.append(character)
                    index += 2
                    continue
                quote = None
            else:
                current_field.append(character)
        elif character in {"'", '"'}:
            quote = character
        elif character == ";":
            fields.append("".join(current_field))
            current_field = []
        else:
            current_field.append(character)
        index += 1

    if quote is not None:
        raise ValueError("NeonConnection has an unterminated quoted value")
    fields.append("".join(current_field))

    key_map = {
        "host": "host",
        "server": "host",
        "port": "port",
        "database": "dbname",
        "initial catalog": "dbname",
        "username": "user",
        "user": "user",
        "user id": "user",
        "userid": "user",
        "password": "password",
        "pwd": "password",
        "ssl mode": "sslmode",
        "sslmode": "sslmode",
    }
    options = {}
    for field in fields:
        if not field.strip():
            continue
        key, separator, option_value = field.partition("=")
        if not separator:
            raise ValueError("NeonConnection entries must use key=value format")

        normalized_key = " ".join(key.casefold().split())
        if normalized_key == "trust server certificate":
            continue
        option_name = key_map.get(normalized_key)
        if option_name is None:
            raise ValueError(f"Unsupported NeonConnection option: {key.strip()}")
        if option_name in options:
            raise ValueError(f"NeonConnection repeats the {option_name} option")
        options[option_name] = option_value.strip()

    if "sslmode" in options:
        mode = options["sslmode"].casefold().replace("_", "-")
        options["sslmode"] = {
            "verifyca": "verify-ca",
            "verifyfull": "verify-full",
        }.get(mode, mode)

    return psycopg.conninfo.make_conninfo(**options)


def load_schedule_index(connection, toc_codes):
    if not toc_codes:
        raise ValueError("Set TOCs in .env to comma-separated operator codes")

    services_by_headcode = {}
    with connection.cursor() as cursor:
        cursor.execute(SCHEDULE_INDEX_SQL, (sorted(toc_codes),))
        for train_uid, headcode in cursor.fetchall():
            normalized_headcode = (headcode or "").strip().upper()
            if normalized_headcode:
                services_by_headcode.setdefault(normalized_headcode, []).append(
                    train_uid
                )

    logging.info(
        "Loaded %s schedule headcodes for configured TOCs",
        len(services_by_headcode),
    )
    return services_by_headcode


def find_train_uid(connection, candidates, headcode):
    if len(candidates) == 1:
        return candidates[0]

    with connection.cursor() as cursor:
        cursor.execute(MOST_RECENT_CANDIDATE_SQL, (candidates,))
        most_recent = cursor.fetchone()

    if most_recent is None:
        logging.warning(
            "Headcode %s matches multiple UIDs but none has a saved movement yet",
            headcode,
        )
        return None
    return most_recent[0]


def movement_datetime(feed_time):
    try:
        milliseconds = int(feed_time)
        return datetime.fromtimestamp(
            milliseconds / 1000,
            tz=timezone.utc,
        ).replace(tzinfo=None)
    except (TypeError, ValueError, OSError, OverflowError) as exc:
        raise ValueError(f"Invalid TD feed timestamp: {feed_time!r}") from exc


def store_if_newest(connection, train_uid, movement):
    timestamp = movement_datetime(movement["time"])

    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT pg_advisory_xact_lock(hashtext(%s)::bigint)",
                (train_uid,),
            )
            cursor.execute(POSITION_FOR_UID_SQL, (train_uid,))
            current = cursor.fetchone()

            if current is None:
                cursor.execute(
                    POSITION_INSERT_SQL,
                    (
                        movement["headcode"],
                        movement.get("from"),
                        movement.get("to"),
                        train_uid,
                        timestamp,
                        movement.get("area_id"),
                    ),
                )
                return True

            position_id, saved_timestamp = current
            if saved_timestamp is not None and saved_timestamp >= timestamp:
                return False

            cursor.execute(
                POSITION_UPDATE_SQL,
                (
                    movement["headcode"],
                    movement.get("from"),
                    movement.get("to"),
                    timestamp,
                    movement.get("area_id"),
                    position_id,
                ),
            )
            return True


class TrainPositionListener(stomp.ConnectionListener):
    def __init__(self, database, stomp_connection, services_by_headcode):
        self.database = database
        self.stomp_connection = stomp_connection
        self.services_by_headcode = services_by_headcode

    def on_message(self, frame):
        try:
            envelope = json.loads(frame.body)
            entries = envelope if isinstance(envelope, list) else [envelope]

            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                for wrapper, payload in entry.items():
                    if not isinstance(payload, dict):
                        continue

                    message_type = payload.get(
                        "msg_type",
                        wrapper.removesuffix("_MSG"),
                    )
                    if message_type not in MOVEMENT_TYPES:
                        continue

                    headcode = (payload.get("descr") or "").strip().upper()
                    if not headcode:
                        continue

                    candidates = self.services_by_headcode.get(headcode, [])
                    if not candidates:
                        continue
                    train_uid = find_train_uid(
                        self.database,
                        candidates,
                        headcode,
                    )
                    if train_uid is None:
                        continue

                    movement = {
                        "headcode": headcode,
                        "from": payload.get("from"),
                        "to": payload.get("to"),
                        "time": payload.get("time"),
                        "area_id": payload.get("area_id"),
                    }
                    if store_if_newest(self.database, train_uid, movement):
                        logging.info(
                            "Stored newest movement for %s (%s)",
                            train_uid,
                            headcode,
                        )

            self.stomp_connection.ack(
                frame.headers["message-id"],
                frame.headers["subscription"],
            )
        except Exception:
            logging.exception("TD message failed; leaving it unacknowledged")

    def on_error(self, frame):
        logging.error("Network Rail STOMP error: %s", frame.body)

    def on_disconnected(self):
        logging.warning("Disconnected from Network Rail TD feed")


def main():
    if not NR_USERNAME or not NR_PASSWORD:
        raise ValueError("Set NR_USERNAME and NR_PASSWORD in .env")
    if not NEON_CONNECTION:
        raise ValueError("Set NeonConnection in .env")
    if not TOC_CODES:
        raise ValueError("Set TOCs in .env to comma-separated operator codes")

    database = psycopg.connect(
        parse_database_connection(NEON_CONNECTION),
        autocommit=True,
    )
    network_connection = None
    try:
        services_by_headcode = load_schedule_index(database, TOC_CODES)
        if not services_by_headcode:
            raise RuntimeError("No matching rows found in public.schedule")

        network_connection = stomp.Connection(
            [(STOMP_HOST, STOMP_PORT)],
            heartbeats=(5000, 5000),
        )
        listener = TrainPositionListener(
            database,
            network_connection,
            services_by_headcode,
        )
        network_connection.set_listener("td-position-v2", listener)
        network_connection.connect(
            username=NR_USERNAME,
            passcode=NR_PASSWORD,
            wait=True,
        )
        network_connection.subscribe(
            destination=TD_TOPIC,
            id="td-position-v2",
            ack="client-individual",
        )

        logging.info(
            "Listening for train movements for TOCs: %s",
            ", ".join(sorted(TOC_CODES)),
        )
        while network_connection.is_connected():
            time.sleep(1)
    except KeyboardInterrupt:
        logging.info("Stopping TD position listener")
    finally:
        if network_connection is not None and network_connection.is_connected():
            network_connection.disconnect()
        database.close()


if __name__ == "__main__":
    main()
