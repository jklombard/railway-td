import base64
import gzip
import io
import json
import logging
import os
import time
import urllib.request
from datetime import date, datetime, timezone
from pathlib import Path

import psycopg
import stomp
from dotenv import load_dotenv


ROOT = Path(__file__).resolve().parent
load_dotenv(ROOT / ".env")

NR_USERNAME = os.getenv("NR_USERNAME")
NR_PASSWORD = os.getenv("NR_PASSWORD")
DATABASE_CONNECTION = os.getenv("NeonConnection")
TOC_CODES = {
    code.strip().upper()
    for code in (os.getenv("TOCs") or "").split(",")
    if code.strip()
}

SCHEDULE_URL = (
    "https://publicdatafeeds.networkrail.co.uk/ntrod/"
    "CifFileAuthenticate?type=CIF_ALL_FULL_DAILY&day=toc-full"
)
STP_RANK = {"P": 1, "N": 2, "O": 2, "C": 3}

STOMP_HOST = "publicdatafeeds.networkrail.co.uk"
STOMP_PORT = 61618
TD_TOPIC = "/topic/TD_ALL_SIG_AREA"
MOVEMENT_TYPES = {"CA", "CC"}

UPSERT_SCHEDULE_SQL = """
    INSERT INTO public.schedule (
        train_uid,
        headcode,
        toc_code,
        origin_tiploc,
        termination_tiploc,
        line_id
    )
    VALUES (%s, %s, %s, %s, %s, %s)
    ON CONFLICT (train_uid) DO UPDATE SET
        headcode = EXCLUDED.headcode,
        toc_code = EXCLUDED.toc_code,
        origin_tiploc = EXCLUDED.origin_tiploc,
        termination_tiploc = EXCLUDED.termination_tiploc,
        line_id = EXCLUDED.line_id
"""
LINE_IDS_SQL = """
    SELECT origin_tiploc, termination_tiploc, MIN(id)
    FROM public.lines
    WHERE origin_tiploc IS NOT NULL
      AND termination_tiploc IS NOT NULL
    GROUP BY origin_tiploc, termination_tiploc
"""
DELETE_STALE_SCHEDULES_SQL = """
    DELETE FROM public.schedule
    WHERE UPPER(toc_code) = ANY(%s)
      AND train_uid <> ALL(%s)
"""
PREVIOUS_POSITION_TIMESTAMPS_SQL = """
    SELECT train_uid, MAX(timestamp)
    FROM public.current_train_position
    WHERE timestamp IS NOT NULL
    GROUP BY train_uid
"""
SCHEDULE_INDEX_SQL = """
    SELECT train_uid, headcode
    FROM public.schedule
    WHERE UPPER(toc_code) = ANY(%s)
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


def schedule_segment(schedule):
    segment = schedule.get("schedule_segment") or {}
    if isinstance(segment, list):
        return segment[0] if segment else {}
    return segment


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


def schedule_to_row(schedule):
    segment = schedule_segment(schedule)
    locations = segment.get("schedule_location") or []
    origin_tiploc = None
    termination_tiploc = None

    for location in locations:
        location_type = location.get("location_type")
        if location_type == "LO" and origin_tiploc is None:
            origin_tiploc = location.get("tiploc_code")
        elif location_type == "LT":
            termination_tiploc = location.get("tiploc_code")

    return (
        schedule.get("CIF_train_uid"),
        (
            segment.get("signalling_id")
            or segment.get("CIF_headcode")
            or ""
        ).strip(),
        (
            schedule.get("atoc_code")
            or segment.get("atoc_code")
            or ""
        ).strip().upper(),
        origin_tiploc,
        termination_tiploc,
    )


def fetch_schedule_rows(username, password, included_tocs, service_date=None):
    if not included_tocs:
        raise ValueError("Set TOCs in .env to comma-separated operator codes")

    service_date = service_date or date.today()
    token = base64.b64encode(
        f"{username}:{password}".encode("utf-8")
    ).decode("ascii")
    request = urllib.request.Request(
        SCHEDULE_URL,
        headers={"User-Agent": "railway-td-listener"},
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
                    if not train_uid or not rank:
                        continue

                    transaction_type = str(
                        schedule.get("transaction_type", "Create")
                    ).strip().lower()
                    if transaction_type not in {"create", "update", "delete"}:
                        continue

                    previous = winning_schedules.get(train_uid)
                    if previous is None or rank >= previous[0]:
                        row = (
                            None
                            if rank == STP_RANK["C"]
                            or transaction_type == "delete"
                            else schedule_to_row(schedule)
                        )
                        winning_schedules[train_uid] = (rank, row)

    return [
        result[1]
        for result in winning_schedules.values()
        if result[1] is not None and result[1][2] in included_tocs
    ]


def parse_database_connection_string(value):
    if "://" in value or ";" not in value:
        return value

    fields = []
    current = []
    quote = None
    index = 0
    while index < len(value):
        character = value[index]
        if quote:
            if character == quote:
                if index + 1 < len(value) and value[index + 1] == quote:
                    current.append(character)
                    index += 2
                    continue
                quote = None
            else:
                current.append(character)
        elif character in {"'", '"'}:
            quote = character
        elif character == ";":
            fields.append("".join(current))
            current = []
        else:
            current.append(character)
        index += 1

    if quote:
        raise ValueError("NeonConnection contains an unterminated quoted value")
    fields.append("".join(current))

    option_names = {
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
        "timeout": "connect_timeout",
        "connection timeout": "connect_timeout",
        "application name": "application_name",
    }
    options = {}
    for field in fields:
        if not field.strip():
            continue
        key, separator, option_value = field.partition("=")
        if not separator:
            raise ValueError(
                "NeonConnection must contain semicolon-separated key=value options"
            )

        normalized_key = " ".join(key.casefold().split())
        if normalized_key == "trust server certificate":
            continue
        option_name = option_names.get(normalized_key)
        if option_name is None:
            raise ValueError(f"Unsupported NeonConnection option: {key.strip()}")
        if option_name in options:
            raise ValueError(
                f"NeonConnection specifies {option_name} more than once"
            )
        options[option_name] = option_value.strip()

    if "sslmode" in options:
        mode = options["sslmode"].casefold().replace("_", "-")
        options["sslmode"] = {
            "verifyca": "verify-ca",
            "verifyfull": "verify-full",
        }.get(mode, mode)

    return psycopg.conninfo.make_conninfo(**options)


def load_previous_position_timestamps(connection):
    with connection.cursor() as cursor:
        cursor.execute(PREVIOUS_POSITION_TIMESTAMPS_SQL)
        return dict(cursor.fetchall())


def reset_positions_and_sync_schedule(connection, rows, included_tocs):
    if not included_tocs:
        raise ValueError("Set TOCs in .env to comma-separated operator codes")
    if not rows:
        raise ValueError(
            "The Network Rail export contained no matching schedules; "
            "refusing to clear current positions or update the schedule"
        )

    with connection.transaction():
        with connection.cursor() as cursor:
            cursor.execute("DELETE FROM public.current_train_position")
            cleared_positions = cursor.rowcount

            cursor.execute(LINE_IDS_SQL)
            line_ids = {
                (origin_tiploc, termination_tiploc): line_id
                for origin_tiploc, termination_tiploc, line_id in cursor.fetchall()
            }
            rows_with_line_ids = [
                (*row, line_ids.get((row[3], row[4])))
                for row in rows
            ]
            cursor.executemany(UPSERT_SCHEDULE_SQL, rows_with_line_ids)

            train_uids = [row[0] for row in rows]
            cursor.execute(
                DELETE_STALE_SCHEDULES_SQL,
                (sorted(included_tocs), train_uids),
            )
            deleted_schedules = cursor.rowcount

    return cleared_positions, deleted_schedules


def load_schedule_index(connection, toc_codes):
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


def preferred_train_uids(services_by_headcode, previous_timestamps):
    preferred = {}
    for headcode, candidates in services_by_headcode.items():
        if len(candidates) < 2:
            continue

        timestamped = [
            (previous_timestamps[train_uid], train_uid)
            for train_uid in candidates
            if train_uid in previous_timestamps
        ]
        if not timestamped:
            continue

        newest_timestamp = max(timestamp for timestamp, _ in timestamped)
        preferred[headcode] = min(
            train_uid
            for timestamp, train_uid in timestamped
            if timestamp == newest_timestamp
        )
    return preferred


def find_train_uid(
    connection,
    candidates,
    headcode,
    preferred_by_headcode,
):
    if len(candidates) == 1:
        return candidates[0]
    if headcode in preferred_by_headcode:
        return preferred_by_headcode[headcode]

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
    def __init__(
        self,
        database,
        stomp_connection,
        services_by_headcode,
        preferred_by_headcode,
    ):
        self.database = database
        self.stomp_connection = stomp_connection
        self.services_by_headcode = services_by_headcode
        self.preferred_by_headcode = preferred_by_headcode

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
                        self.preferred_by_headcode,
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
    if not DATABASE_CONNECTION:
        raise ValueError("Set NeonConnection in .env")
    if not TOC_CODES:
        raise ValueError("Set TOCs in .env to comma-separated operator codes")

    schedule_rows = fetch_schedule_rows(
        NR_USERNAME,
        NR_PASSWORD,
        TOC_CODES,
    )
    if not any(row[1] for row in schedule_rows):
        raise ValueError(
            "The Network Rail export contained no usable headcodes; "
            "refusing to clear current positions"
        )

    database = psycopg.connect(
        parse_database_connection_string(DATABASE_CONNECTION),
        autocommit=True,
    )
    network_connection = None
    try:
        previous_timestamps = load_previous_position_timestamps(database)
        cleared_positions, deleted_schedules = reset_positions_and_sync_schedule(
            database,
            schedule_rows,
            TOC_CODES,
        )
        services_by_headcode = load_schedule_index(database, TOC_CODES)
        if not services_by_headcode:
            raise RuntimeError("No matching rows found in public.schedule")

        preferred_by_headcode = preferred_train_uids(
            services_by_headcode,
            previous_timestamps,
        )
        network_connection = stomp.Connection(
            [(STOMP_HOST, STOMP_PORT)],
            heartbeats=(5000, 5000),
        )
        listener = TrainPositionListener(
            database,
            network_connection,
            services_by_headcode,
            preferred_by_headcode,
        )
        network_connection.set_listener("td-position", listener)
        network_connection.connect(
            username=NR_USERNAME,
            passcode=NR_PASSWORD,
            wait=True,
        )
        network_connection.subscribe(
            destination=TD_TOPIC,
            id="td-position",
            ack="client-individual",
        )

        logging.info(
            "Cleared %s current positions and synchronized %s schedules "
            "(deleted %s stale schedules). Listening for TOCs: %s",
            cleared_positions,
            len(schedule_rows),
            deleted_schedules,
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
