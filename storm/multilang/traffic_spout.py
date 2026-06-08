

from __future__ import annotations

import os
import time
from pathlib import Path

from kafka import KafkaConsumer

from storm_io import read_message, write_message


def create_pid_file(pid_dir: str) -> None:
    Path(pid_dir).mkdir(parents=True, exist_ok=True)
    Path(pid_dir, str(os.getpid())).touch()


def main() -> None:
    setup = read_message()
    if setup is None or not isinstance(setup, dict):
        return

    pid_dir = setup.get("pidDir")
    if isinstance(pid_dir, str):
        create_pid_file(pid_dir)

    # Tell Storm our PID
    write_message({"pid": os.getpid()})

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    topic = os.getenv("KAFKA_TOPIC", "traffic")

    # Student-friendly consumer settings
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        group_id=os.getenv("KAFKA_GROUP_ID", "storm-traffic-spout"),
        enable_auto_commit=True,
        auto_offset_reset=os.getenv("KAFKA_AUTO_OFFSET_RESET", "latest"),
        value_deserializer=lambda v: v.decode("utf-8"),
        consumer_timeout_ms=200,
    )

    while True:
        msg = read_message()
        if msg is None:
            break

        # ShellSpout may send us arrays (task ids from emits). Ignore them.
        if isinstance(msg, list):
            continue

        cmd = msg.get("command")

        if cmd == "next":
            emitted = False
            for record in consumer:
                tuple_id = f"{record.partition}:{record.offset}"
                write_message(
                    {
                        "command": "emit",
                        "id": tuple_id,
                        "tuple": [record.value],
                    }
                )
                emitted = True
                break

            if not emitted:
                # No data -> tiny sleep to avoid busy loop
                time.sleep(0.05)

            write_message({"command": "sync"})

        elif cmd in ("ack", "fail"):
            # With enable_auto_commit=True we keep this simple.
            write_message({"command": "sync"})

        elif cmd in ("activate", "deactivate"):
            write_message({"command": "sync"})

        else:
            # Unknown commands: just sync.
            write_message({"command": "sync"})


if __name__ == "__main__":
    main()
