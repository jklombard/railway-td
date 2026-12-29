
import csv
import logging
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import stomp
from dotenv import load_dotenv


BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")

USERNAME = os.getenv("NR_USERNAME")
PASSWORD = os.getenv("NR_PASSWORD")

HOST = "publicdatafeeds.networkrail.co.uk"
PORT = 61618
TOPIC = "/topic/TRAIN_MVT_ED_TOC"
OUTPUT_FILE = BASE_DIR / "data" / "trustmovements.csv"
CSV_COLUMNS = (
    "received_at_utc",
    "message_id",
    "subscription",
    "sequence_number",
    "raw_message",
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s: %(message)s",
)


def open_output_file(output_file):
    output_file.parent.mkdir(parents=True, exist_ok=True)
    has_content = output_file.exists() and output_file.stat().st_size > 0
    if has_content:
        with output_file.open("r", newline="", encoding="utf-8") as existing_file:
            existing_header = next(csv.reader(existing_file), None)
        if existing_header != list(CSV_COLUMNS):
            raise ValueError(
                f"Existing CSV at {output_file} has an incompatible header"
            )

    csv_file = output_file.open("a", newline="", encoding="utf-8")
    writer = csv.DictWriter(csv_file, fieldnames=CSV_COLUMNS)
    if not has_content:
        writer.writeheader()
        csv_file.flush()
    return csv_file, writer


class TrainMovementListener(stomp.ConnectionListener):
    def __init__(self, connection, csv_file, writer):
        self.connection = connection
        self.csv_file = csv_file
        self.writer = writer
        self.write_lock = threading.Lock()

    def on_message(self, frame):
        try:
            if isinstance(frame.body, bytes):
                raw_message = frame.body.decode("utf-8")
            elif isinstance(frame.body, str):
                raw_message = frame.body
            else:
                raise TypeError("TRUST message body must be bytes or text")

            message_id = frame.headers.get("message-id")
            ack_id = frame.headers.get("ack")
            if not ack_id:
                raise ValueError("TRUST message is missing its STOMP 1.2 ack id")

            row = {
                "received_at_utc": datetime.now(timezone.utc).isoformat(),
                "message_id": message_id,
                "subscription": frame.headers.get("subscription"),
                "sequence_number": frame.headers.get("SequenceNumber"),
                "raw_message": raw_message,
            }
            with self.write_lock:
                self.writer.writerow(row)
                self.csv_file.flush()

            self.connection.ack(ack_id)
            logging.info(
                "Wrote TRUST movement message sequence %s",
                frame.headers.get("SequenceNumber"),
            )
        except Exception:
            logging.exception(
                "Could not save TRUST movement message sequence %s; "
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

    csv_file, writer = open_output_file(OUTPUT_FILE)
    connection = stomp.Connection12(
        [(HOST, PORT)],
        auto_decode=False,
        heartbeats=(5000, 5000),
    )
    listener = TrainMovementListener(connection, csv_file, writer)
    connection.set_listener("trust-movements", listener)

    try:
        logging.info("Connecting to Network Rail TRUST train movements...")
        connection.connect(
            username=USERNAME,
            passcode=PASSWORD,
            wait=True,
        )
        connection.subscribe(
            destination=TOPIC,
            id="trust-movements",
            ack="client-individual",
        )
        logging.info(
            "Recording raw TRUST messages to %s. Press Ctrl+C to stop.",
            OUTPUT_FILE,
        )
        while connection.is_connected():
            time.sleep(1)
    except KeyboardInterrupt:
        logging.info("Stopping TRUST movement recorder")
    finally:
        if connection.is_connected():
            connection.disconnect()
        csv_file.close()
        logging.info("Finished.")


if __name__ == "__main__":
    main()
