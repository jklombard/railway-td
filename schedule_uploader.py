# Downloads Network Rail's daily schedule, selects services running today for
# the TOCs configured in .env, and resolves STP schedule precedence. It upserts
# schedules into Neon by train_uid, setting line_id when origin and destination
# TIPLOCs match a line, and stores the origin departure and destination arrival
# times.
# It also removes stale schedules for configured TOCs and their dependent
# current-position rows.

import base64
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

NETWORK_RAIL_USERNAME = os.getenv("NR_USERNAME")
NETWORK_RAIL_PASSWORD = os.getenv("NR_PASSWORD")
DATABASE_CONNECTION = os.getenv("NeonConnection")
TOCS = {
    code.strip().upper()
    for code in (os.getenv("TOCs") or "").split(",")
    if code.strip()
}

SCHEDULE_URL = (
    "https://publicdatafeeds.networkrail.co.uk/ntrod/"
    "CifFileAuthenticate?type=CIF_ALL_FULL_DAILY&day=toc-full"
)
STP_RANK = {"P": 1, "N": 2, "O": 2, "C": 3}
UPSERT_SQL = """
    INSERT INTO public.schedule (
        train_uid,
        headcode,
        toc_code,
        origin_tiploc,
        termination_tiploc,
        line_id,
        scheduled_departure_time,
        scheduled_arrival_time
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (train_uid) DO UPDATE SET
        headcode = EXCLUDED.headcode,
        toc_code = EXCLUDED.toc_code,
        origin_tiploc = EXCLUDED.origin_tiploc,
        termination_tiploc = EXCLUDED.termination_tiploc,
        line_id = EXCLUDED.line_id,
        scheduled_departure_time = EXCLUDED.scheduled_departure_time,
        scheduled_arrival_time = EXCLUDED.scheduled_arrival_time
"""
LINE_IDS_SQL = """
    SELECT origin_tiploc, termination_tiploc, MIN(id)
    FROM public.lines
    WHERE origin_tiploc IS NOT NULL
      AND termination_tiploc IS NOT NULL
    GROUP BY origin_tiploc, termination_tiploc
"""
DELETE_STALE_POSITIONS_SQL = """
    DELETE FROM public.current_train_position AS cp
    USING public.schedule AS s
    WHERE cp.train_uid = s.train_uid
      AND UPPER(s.toc_code) = ANY(%s)
      AND s.train_uid <> ALL(%s)
"""
DELETE_STALE_SCHEDULES_SQL = """
    DELETE FROM public.schedule
    WHERE UPPER(toc_code) = ANY(%s)
      AND train_uid <> ALL(%s)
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


def schedule_atoc_code(schedule):
    segment = schedule_segment(schedule)
    return (
        schedule.get("atoc_code")
        or segment.get("atoc_code")
        or ""
    ).strip().upper()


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


def normalize_schedule_time(value):
    if value is None or value == "":
        return None

    value = str(value).strip().upper()
    if value.endswith("H"):
        value = value[:-1]
    if len(value) not in (3, 4) or not value.isdigit():
        raise ValueError(f"Invalid scheduled time: {value!r}")

    value = value.zfill(4)
    hour, minute = int(value[:2]), int(value[2:])
    if hour > 24 or minute > 59 or (hour == 24 and minute != 0):
        raise ValueError(f"Invalid scheduled time: {value!r}")
    return f"{hour:02d}:{minute:02d}"


def schedule_to_row(schedule):
    segment = schedule_segment(schedule)
    locations = segment.get("schedule_location") or []
    origin_tiploc = None
    termination_tiploc = None
    scheduled_departure_time = None
    scheduled_arrival_time = None

    for location in locations:
        location_type = location.get("location_type")
        if location_type == "LO" and origin_tiploc is None:
            origin_tiploc = location.get("tiploc_code")
            scheduled_departure_time = normalize_schedule_time(
                location.get("departure")
                or location.get("scheduled_departure_time")
            )
        elif location_type == "LT":
            termination_tiploc = location.get("tiploc_code")
            scheduled_arrival_time = normalize_schedule_time(
                location.get("arrival")
                or location.get("scheduled_arrival_time")
            )

    return (
        schedule.get("CIF_train_uid"),
        (
            segment.get("signalling_id")
            or segment.get("CIF_headcode")
            or ""
        ).strip(),
        schedule_atoc_code(schedule),
        origin_tiploc,
        termination_tiploc,
        scheduled_departure_time,
        scheduled_arrival_time,
    )


def fetch_schedule_rows(
    username,
    password,
    included_tocs,
    service_date=None,
):
    if not included_tocs:
        raise ValueError("Set TOCs in .env to a comma-separated list of ATOC codes")

    service_date = service_date or date.today()
    token = base64.b64encode(
        f"{username}:{password}".encode("utf-8")
    ).decode("ascii")
    request = urllib.request.Request(
        SCHEDULE_URL,
        headers={"User-Agent": "railway-td-schedule-uploader"},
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
                    if schedule_atoc_code(schedule) not in included_tocs:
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


def parse_database_connection_string(connection_string):
    if "://" in connection_string or ";" not in connection_string:
        return connection_string

    fields = []
    current = []
    quote = None
    index = 0
    while index < len(connection_string):
        character = connection_string[index]
        if quote:
            if character == quote:
                if (
                    index + 1 < len(connection_string)
                    and connection_string[index + 1] == quote
                ):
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
        key, separator, value = field.partition("=")
        if not separator:
            raise ValueError(
                "NeonConnection must contain semicolon-separated key=value options"
            )

        normalized_key = " ".join(key.casefold().split())
        if normalized_key == "trust server certificate":
            continue
        option_name = option_names.get(normalized_key)
        if option_name is None:
            raise ValueError(
                f"Unsupported NeonConnection option: {key.strip()}"
            )
        if option_name in options:
            raise ValueError(
                f"NeonConnection specifies {option_name} more than once"
            )
        options[option_name] = value.strip()

    try:
        from psycopg.conninfo import make_conninfo
    except ImportError as exc:
        raise RuntimeError(
            "The PostgreSQL driver is missing. Install it with "
            "'python -m pip install \"psycopg[binary]\"'."
        ) from exc

    if "sslmode" in options:
        sslmode_aliases = {
            "verifyca": "verify-ca",
            "verifyfull": "verify-full",
        }
        sslmode = options["sslmode"].casefold().replace("_", "-")
        options["sslmode"] = sslmode_aliases.get(sslmode, sslmode)

    return make_conninfo(**options)


def sync_schedule_rows(connection_string, rows, included_tocs):
    if not included_tocs:
        raise ValueError("Set TOCs in .env to a comma-separated list of ATOC codes")
    if not rows:
        raise ValueError(
            "The Network Rail export contained no matching schedules; "
            "refusing to delete existing schedule data"
        )

    try:
        import psycopg
    except ImportError as exc:
        raise RuntimeError(
            "The PostgreSQL driver is missing. Install it with "
            "'python -m pip install \"psycopg[binary]\"'."
        ) from exc

    conninfo = parse_database_connection_string(connection_string)
    with psycopg.connect(conninfo) as connection:
        with connection.cursor() as cursor:
            cursor.execute(LINE_IDS_SQL)
            line_ids = {
                (origin_tiploc, termination_tiploc): line_id
                for origin_tiploc, termination_tiploc, line_id in cursor.fetchall()
            }
            rows_with_line_ids = [
                (
                    *row[:5],
                    line_ids.get((row[3], row[4])),
                    row[5],
                    row[6],
                )
                for row in rows
            ]

            cursor.executemany(UPSERT_SQL, rows_with_line_ids)

            train_uids = [row[0] for row in rows]
            toc_codes = sorted(included_tocs)
            cursor.execute(DELETE_STALE_POSITIONS_SQL, (toc_codes, train_uids))
            deleted_positions = cursor.rowcount
            cursor.execute(DELETE_STALE_SCHEDULES_SQL, (toc_codes, train_uids))
            deleted_schedules = cursor.rowcount

    return deleted_positions, deleted_schedules


def main():
    if not NETWORK_RAIL_USERNAME or not NETWORK_RAIL_PASSWORD:
        raise ValueError("Set NR_USERNAME and NR_PASSWORD in your .env file")
    if not DATABASE_CONNECTION:
        raise ValueError("Set NeonConnection in your .env file")

    rows = fetch_schedule_rows(
        NETWORK_RAIL_USERNAME,
        NETWORK_RAIL_PASSWORD,
        TOCS,
    )
    deleted_positions, deleted_schedules = sync_schedule_rows(
        DATABASE_CONNECTION,
        rows,
        TOCS,
    )
    logging.info(
        "Synchronized %s schedules for TOCs: %s; deleted %s stale schedules "
        "and %s dependent positions",
        len(rows),
        ", ".join(sorted(TOCS)),
        deleted_schedules,
        deleted_positions,
    )


if __name__ == "__main__":
    main()
