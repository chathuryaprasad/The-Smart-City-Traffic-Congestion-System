"""congestion_bolt.py

Storm ShellBolt (Python) for Smart City Traffic System.

Input tuple:
- One field named 'json' containing a JSON string:
    {sensor_id, timestamp, vehicle_count, avg_speed}

Responsibilities:
1) Compute a simple Congestion Index (CI).
2) Insert every record into Postgres table: traffic
3) If avg_speed < 10, insert into Postgres table: traffic_alerts
4) Maintain a simple 5-minute tumbling window counter (per sensor) for critical
   alerts and include it in alert_reason.

This bolt is intentionally straightforward (no enterprise patterns).
"""

from __future__ import annotations

import json
import os
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import DefaultDict, Dict, Tuple

import psycopg2
import psycopg2.extras

from storm_io import read_message, write_message


ALERT_SPEED_THRESHOLD = 10.0
WINDOW_MINUTES = 5


@dataclass
class WindowKey:
    sensor_id: str
    window_start: datetime


def parse_event_time(ts: str) -> datetime:
    # Producer sends ISO timestamps with timezone; handle both Z and +00:00.
    # Fallback to current UTC if parsing fails.
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return datetime.now(timezone.utc)


def floor_to_window(dt: datetime) -> datetime:
    dt = dt.astimezone(timezone.utc)
    minute = (dt.minute // WINDOW_MINUTES) * WINDOW_MINUTES
    return dt.replace(minute=minute, second=0, microsecond=0)


def congestion_index(vehicle_count: int, avg_speed: float) -> float:
    return round(vehicle_count / max(avg_speed, 1.0), 2)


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

    write_message({"pid": os.getpid()})

    pg_host = os.getenv("PGHOST", "postgres")
    pg_port = int(os.getenv("PGPORT", "5432"))
    pg_db = os.getenv("PGDATABASE", "traffic")
    pg_user = os.getenv("PGUSER", "postgres")
    pg_password = os.getenv("PGPASSWORD", "postgres")

    conn = psycopg2.connect(
        host=pg_host,
        port=pg_port,
        dbname=pg_db,
        user=pg_user,
        password=pg_password,
    )
    conn.autocommit = True

    alert_counters: Dict[Tuple[str, datetime], int] = defaultdict(int)
    # Window aggregates keyed by (sensor_id, window_start)
    # Values: (event_count, vehicle_count_sum, speed_sum)
    window_aggs: DefaultDict[Tuple[str, datetime], Tuple[int, int, float]] = defaultdict(lambda: (0, 0, 0.0))

    while True:
        msg = read_message()
        if msg is None:
            break

        if not isinstance(msg, dict):
            continue

        # Heartbeats: reply with sync.
        if msg.get("stream") == "__heartbeat":
            write_message({"command": "sync"})
            continue

        tuple_id = msg.get("id")
        values = msg.get("tuple")

        try:
            json_str = values[0] if isinstance(values, list) and values else None
            event = json.loads(json_str)

            sensor_id = str(event["sensor_id"])
            ts = parse_event_time(str(event["timestamp"]))
            vehicle_count = int(event["vehicle_count"])
            avg_speed = float(event["avg_speed"])
            ci = congestion_index(vehicle_count, avg_speed)

            # 5-minute tumbling window (event-time) aggregation
            window_start = floor_to_window(ts)
            window_end = window_start + timedelta(minutes=WINDOW_MINUTES)
            key = (sensor_id, window_start)
            prev_count, prev_vehicle_sum, prev_speed_sum = window_aggs[key]
            new_count = prev_count + 1
            new_vehicle_sum = prev_vehicle_sum + vehicle_count
            new_speed_sum = prev_speed_sum + avg_speed
            window_aggs[key] = (new_count, new_vehicle_sum, new_speed_sum)

            window_avg_speed = new_speed_sum / max(new_count, 1)
            window_ci = congestion_index(new_vehicle_sum, window_avg_speed)

            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO public.traffic (sensor_id, timestamp, vehicle_count, avg_speed, congestion_index)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (sensor_id, ts, vehicle_count, avg_speed, ci),
                )

                # Upsert the current 5-minute window aggregates.
                cur.execute(
                    """
                    INSERT INTO public.traffic_window_5m (
                      sensor_id, window_start, window_end, event_count,
                      vehicle_count_sum, avg_speed, congestion_index
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (sensor_id, window_start) DO UPDATE SET
                      window_end = EXCLUDED.window_end,
                      event_count = EXCLUDED.event_count,
                      vehicle_count_sum = EXCLUDED.vehicle_count_sum,
                      avg_speed = EXCLUDED.avg_speed,
                      congestion_index = EXCLUDED.congestion_index,
                      updated_at = NOW()
                    """,
                    (
                        sensor_id,
                        window_start,
                        window_end,
                        new_count,
                        new_vehicle_sum,
                        round(float(window_avg_speed), 2),
                        window_ci,
                    ),
                )

                if avg_speed < ALERT_SPEED_THRESHOLD:
                    alert_key = (sensor_id, window_start)
                    alert_counters[alert_key] += 1
                    count = alert_counters[alert_key]

                    reason = (
                        f"avg_speed_below_threshold; window_start={window_start.isoformat()}; "
                        f"window_count={count}"
                    )

                    cur.execute(
                        """
                        INSERT INTO public.traffic_alerts (
                          sensor_id, timestamp, vehicle_count, avg_speed, congestion_index, alert_reason
                        )
                        VALUES (%s, %s, %s, %s, %s, %s)
                        """,
                        (sensor_id, ts, vehicle_count, avg_speed, ci, reason),
                    )

            # Ack tuple
            write_message({"command": "ack", "id": tuple_id})

        except Exception:
            write_message({"command": "fail", "id": tuple_id})


if __name__ == "__main__":
    main()
