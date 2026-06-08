from __future__ import annotations

import csv
from pathlib import Path
from typing import Dict, Tuple

import pendulum
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


REPORT_PATH = Path("/opt/airflow/reports/daily_report.csv")
POSTGRES_CONN_ID = "traffic_postgres"


@dag(
    dag_id="nightly_traffic_report",
    schedule="0 0 * * *",
    start_date=pendulum.datetime(2026, 5, 1, tz="Asia/Colombo"),
    catchup=False,
    tags=["traffic", "batch"],
)
def nightly_traffic_report():
    @task
    def generate_daily_report() -> str:
        # Airflow uses logical_date for scheduling.
        # We treat the 'day' as Asia/Colombo local time.
        from airflow.operators.python import get_current_context

        ctx = get_current_context()
        logical_date = ctx["logical_date"].in_tz("Asia/Colombo")

        start = logical_date.start_of("day")
        end = start.add(days=1)

        hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

        # Hourly aggregation in local time (Asia/Colombo) for reporting.
        # Note: timestamps are stored in UTC; we convert only for the report.
        sql_hourly = """
        SELECT
          sensor_id,
          date_trunc('hour', (timestamp AT TIME ZONE 'UTC') AT TIME ZONE 'Asia/Colombo') AS hour_local,
          SUM(vehicle_count) AS total_vehicle_count,
          AVG(avg_speed) AS avg_speed
        FROM public.traffic
        WHERE timestamp >= %(start)s AND timestamp < %(end)s
        GROUP BY sensor_id, hour_local
        ORDER BY sensor_id, hour_local;
        """

        rows = hook.get_records(
            sql_hourly,
            parameters={"start": start.to_datetime_string(), "end": end.to_datetime_string()},
        )

        REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)

        with REPORT_PATH.open("w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(
                [
                    "date",
                    "sensor_id",
                    "hour_local",
                    "total_vehicle_count",
                    "avg_speed",
                    "is_peak_hour",
                    "intervention_recommended",
                ]
            )

            if not rows:
                writer.writerow([start.to_date_string(), "NO_DATA", "", 0, "", False, False])
                return str(REPORT_PATH)

            # Determine peak hour per sensor.
            peak_by_sensor: Dict[str, Tuple[str, int]] = {}
            for sensor_id, hour_local, total_vehicle_count, _avg_speed in rows:
                total_int = int(total_vehicle_count)
                hour_str = str(hour_local)
                best = peak_by_sensor.get(sensor_id)
                if best is None or total_int > best[1]:
                    peak_by_sensor[sensor_id] = (hour_str, total_int)

            # Recommend intervention for the junction with the highest peak volume.
            recommended_sensor = max(peak_by_sensor.items(), key=lambda kv: kv[1][1])[0]

            for sensor_id, hour_local, total_vehicle_count, avg_speed in rows:
                hour_str = str(hour_local)
                total_int = int(total_vehicle_count)

                peak_hour_str, _peak_total = peak_by_sensor[sensor_id]
                is_peak = hour_str == peak_hour_str
                intervention = sensor_id == recommended_sensor and is_peak

                writer.writerow(
                    [
                        start.to_date_string(),
                        sensor_id,
                        hour_str,
                        total_int,
                        round(float(avg_speed), 2) if avg_speed is not None else "",
                        is_peak,
                        intervention,
                    ]
                )

        return str(REPORT_PATH)

    generate_daily_report()


nightly_traffic_report()
