import json
import logging
import os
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
INSERT_TD_SQL = """
    INSERT INTO public.td (
        "time",
        area_id,
        msg_type,
        "from",
        "to",
        headcode
    )
    VALUES (%s, %s, %s, %s, %s, %s)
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


class TDListener(stomp.ConnectionListener):
    def __init__(self, connection, database):
        self.connection = connection
        self.database = database

    def on_message(self, frame):
        try:
            raw_payload = (
                frame.body.decode("utf-8")
                if isinstance(frame.body, bytes)
                else frame.body
            )
            payload = json.loads(raw_payload)
            rows = [
                (
                    entity.get("time"),
                    entity.get("area_id"),
                    entity.get("msg_type"),
                    entity.get("from"),
                    entity.get("to"),
                    entity.get("descr"),
                )
                for entity in iter_payload_entities(payload)
                if entity.get("msg_type") in MOVEMENT_TYPES
            ]

            if rows:
                with self.database.transaction():
                    with self.database.cursor() as cursor:
                        cursor.executemany(INSERT_TD_SQL, rows)

            self.connection.ack(frame.headers["message-id"])
            if rows:
                logging.info(
                    "Inserted %s CA/CB/CC movements from sequence %s",
                    len(rows),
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
    listener = TDListener(connection, database)
    connection.set_listener("td-uploader", listener)

    try:
        logging.info("Connecting to Network Rail TD feed...")
        connection.connect(
            username=USERNAME,
            passcode=PASSWORD,
            wait=True,
        )
        connection.subscribe(
            destination=TOPIC,
            id="td-uploader",
            ack="client-individual",
        )
        logging.info(
            "Inserting CA/CB/CC TD entities into public.td. "
            "Press Ctrl+C to stop."
        )
        while connection.is_connected():
            time.sleep(1)
    except KeyboardInterrupt:
        logging.info("Stopping TD uploader")
    finally:
        if connection.is_connected():
            connection.disconnect()
        database.close()
        logging.info("Finished.")


if __name__ == "__main__":
    main()
