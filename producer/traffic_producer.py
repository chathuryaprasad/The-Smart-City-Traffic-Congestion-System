from __future__ import annotations

import json
import os
import random
import time
from dataclasses import dataclass
from datetime import datetime, timezone

from typing import Any, Callable


def _json_bytes(value: Any) -> bytes:
    return json.dumps(value).encode("utf-8")


def _build_producer(bootstrap: str):
    """Create a Kafka producer.

    Prefer confluent-kafka because it works on Python 3.13.
    """

    try:
        from confluent_kafka import Producer  # type: ignore

        return (
            "confluent-kafka",
            Producer(
                {
                    "bootstrap.servers": bootstrap,
                    # enable idempotence for safer delivery when possible
                    "enable.idempotence": True,
                    "acks": "all",
                    "retries": 3,
                    "linger.ms": 10,
                }
            ),
        )
    except Exception:
        pass

    from kafka import KafkaProducer  # type: ignore

    return (
        "kafka-python",
        KafkaProducer(
            bootstrap_servers=bootstrap,
            value_serializer=_json_bytes,
            acks="all",
            retries=3,
            linger_ms=10,
        ),
    )


@dataclass(frozen=True)
class Junction:
    sensor_id: str
    name: str


JUNCTIONS: list[Junction] = [
    Junction("junction_1", "Bambalapitiya"),
    Junction("junction_2", "Maradana"),
    Junction("junction_3", "Borella"),
    Junction("junction_4", "Pettah"),
]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def generate_event(sensor_id: str) -> dict:
    """Create one synthetic traffic event.

    We bias data to look realistic:
    - vehicle_count: 0..60
    - avg_speed: usually 12..45, but sometimes <10 to simulate congestion
    """

    vehicle_count = random.randint(0, 60)

    # ~12% chance of a 'critical' slow-speed event
    if random.random() < 0.12:
        avg_speed = round(random.uniform(3.0, 9.5), 2)
    else:
        # Normal-ish traffic
        avg_speed = round(random.uniform(12.0, 45.0), 2)

    return {
        "sensor_id": sensor_id,
        "timestamp": utc_now_iso(),
        "vehicle_count": vehicle_count,
        "avg_speed": avg_speed,
    }


def main() -> None:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = os.getenv("KAFKA_TOPIC", "traffic")
    interval_s = float(os.getenv("SEND_INTERVAL_SECONDS", "1.0"))
    max_events = int(os.getenv("MAX_EVENTS", "0"))

    backend, producer = _build_producer(bootstrap)

    print(f"Kafka bootstrap: {bootstrap}")
    print(f"Kafka topic: {topic}")
    print(f"Producer backend: {backend}")
    if max_events > 0:
        print(f"Sending {max_events} synthetic traffic events...")
    else:
        print("Sending synthetic traffic events... Press Ctrl+C to stop.")

    try:
        sent = 0
        while True:
            junction = random.choice(JUNCTIONS)
            event = generate_event(junction.sensor_id)

            if backend == "confluent-kafka":
                # confluent-kafka expects bytes (or str). We send bytes.
                producer.produce(topic, value=_json_bytes(event))
                producer.flush(5)
            else:
                producer.send(topic, value=event)
                producer.flush(timeout=5)

            speed = event["avg_speed"]
            status = "CRITICAL" if speed < 10 else "OK"
            print(
                f"Sent: {junction.sensor_id} ({junction.name}) - "
                f"{speed} km/h - {status} - vehicles={event['vehicle_count']}"
            )

            sent += 1
            if max_events > 0 and sent >= max_events:
                break

            time.sleep(interval_s)
    except KeyboardInterrupt:
        print("Stopping producer...")
    finally:
        if backend == "confluent-kafka":
            producer.flush(5)
        else:
            producer.close()


if __name__ == "__main__":
    main()
