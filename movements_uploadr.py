import json
import logging
import os
import time
from pathlib import Path

import psycopg
import stomp
from dotenv import load_dotenv
from psycopg import sql

from schedule_uploader import parse_database_connection_string


BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

USERNAME = os.getenv("NR_USERNAME")
PASSWORD = os.getenv("NR_PASSWORD")
DATABASE_CONNECTION = os.getenv("NeonConnection")

HOST = "publicdatafeeds.networkrail.co.uk"
PORT = 61618
TOPIC = "/topic/TRAIN_MVT_ED_TOC"
UPLOAD_BATCH_SIZE = 1000

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
)


def load_train_movement_columns(database):
    with database.cursor() as cursor:
        cursor.execute("SELECT * FROM public.train_movements LIMIT 0")
        columns = {column.name for column in cursor.description}

    if not columns:
        raise ValueError("public.train_movements has no columns")
    return columns


def iter_message_bodies(payload):
    if isinstance(payload, dict):
        envelopes = [payload]
    elif isinstance(payload, list):
        envelopes = payload
    else:
        raise ValueError("TRUST payload must be a JSON object or array")

    for envelope in envelopes:
        if not isinstance(envelope, dict):
            raise ValueError("Each TRUST message must be a JSON object")
        body = envelope.get("body")
        if not isinstance(body, dict):
            raise ValueError("Each TRUST message must contain an object body")
        yield body


def insert_matching_bodies(database, bodies, table_columns):
    grouped_rows = {}
    for body in bodies:
        columns = tuple(column for column in body if column in table_columns)
        if not columns:
            continue
        grouped_rows.setdefault(columns, []).append(
            tuple(body[column] for column in columns)
        )

    inserted_rows = 0
    if not grouped_rows:
        return inserted_rows

    with database.transaction():
        with database.cursor() as cursor:
            for columns, rows in grouped_rows.items():
                statement = sql.SQL(
                    "INSERT INTO public.train_movements ({}) VALUES ({})"
                ).format(
                    sql.SQL(", ").join(
                        sql.Identifier(column) for column in columns
                    ),
                    sql.SQL(", ").join(
                        sql.Placeholder() for _ in columns
                    ),
                )
                for start in range(0, len(rows), UPLOAD_BATCH_SIZE):
                    batch = rows[start : start + UPLOAD_BATCH_SIZE]
                    cursor.executemany(statement, batch)
                    inserted_rows += len(batch)

    return inserted_rows


class TrainMovementUploader(stomp.ConnectionListener):
    def __init__(self, connection, database, table_columns):
        self.connection = connection
        self.database = database
        self.table_columns = table_columns
        self.warned_no_matching_columns = False

    def on_message(self, frame):
        try:
            raw_payload = (
                frame.body.decode("utf-8")
                if isinstance(frame.body, bytes)
                else frame.body
            )
            payload = json.loads(raw_payload)
            ack_id = frame.headers.get("ack")
            if not ack_id:
                raise ValueError("TRUST message is missing its STOMP 1.2 ack id")

            bodies = list(iter_message_bodies(payload))
            inserted_rows = insert_matching_bodies(
                self.database,
                bodies,
                self.table_columns,
            )

            self.connection.ack(ack_id)

            if inserted_rows:
                self.warned_no_matching_columns = False
                logging.info(
                    "Inserted %s TRUST movement body row(s) from sequence %s",
                    inserted_rows,
                    frame.headers.get("SequenceNumber"),
                )
            elif not self.warned_no_matching_columns:
                logging.warning(
                    "No TRUST body fields matched public.train_movements "
                    "columns; unmatched fields are being ignored"
                )
                self.warned_no_matching_columns = True
        except Exception:
            logging.exception(
                "Could not upload TRUST message sequence %s; "
                "message left unacknowledged",
                frame.headers.get("SequenceNumber"),
            )

    def on_error(self, frame):
        logging.error("Network Rail STOMP error: %s", frame.body)

    def on_disconnected(self):
        logging.warning("Disconnected from Network Rail TRUST feed")


def main():
    if not USERNAME or not PASSWORD:
        raise ValueError("Set NR_USERNAME and NR_PASSWORD in your .env file")
    if not DATABASE_CONNECTION:
        raise ValueError("Set NeonConnection in your .env file")

    database = psycopg.connect(
        parse_database_connection_string(DATABASE_CONNECTION),
        autocommit=True,
    )
    connection = None
    try:
        table_columns = load_train_movement_columns(database)
        logging.info(
            "Loaded %s columns from public.train_movements",
            len(table_columns),
        )

        connection = stomp.Connection12(
            [(HOST, PORT)],
            auto_decode=False,
            heartbeats=(5000, 5000),
        )
        listener = TrainMovementUploader(
            connection,
            database,
            table_columns,
        )
        connection.set_listener("trust-movement-uploader", listener)

        logging.info("Connecting to Network Rail TRUST movements...")
        connection.connect(
            username=USERNAME,
            passcode=PASSWORD,
            wait=True,
        )
        connection.subscribe(
            destination=TOPIC,
            id="trust-movement-uploader",
            ack="client-individual",
        )
        logging.info(
            "Uploading matching TRUST message body fields to "
            "public.train_movements. Press Ctrl+C to stop."
        )
        while connection.is_connected():
            time.sleep(1)
    except KeyboardInterrupt:
        logging.info("Stopping TRUST movement uploader")
    finally:
        if connection is not None and connection.is_connected():
            connection.disconnect()
        database.close()
        logging.info("Finished.")


if __name__ == "__main__":
    main()
