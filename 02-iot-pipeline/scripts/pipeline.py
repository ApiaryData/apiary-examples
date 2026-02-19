#!/usr/bin/env python3
"""IoT Sensor Pipeline — streaming ingestion & analytics on Pi3 resources.

Demonstrates:
  • Batch-streaming writes (5 batches simulating continuous ingestion)
  • Partitioned storage by region
  • Analytical SQL over sensor time-series
  • Partition-filtered reads
  • Frame overwrites (data correction)
  • Colony temperature under sustained load
"""

import os
import sys
import time
from datetime import datetime, timedelta

import pyarrow as pa

# The generator module lives alongside this script
sys.path.insert(0, os.path.dirname(__file__))
from generate_sensors import generate_sensor_batch  # noqa: E402

# ── helpers ──────────────────────────────────────────────────


def ipc_serialize(table: pa.Table) -> bytes:
    sink = pa.BufferOutputStream()
    writer = pa.ipc.new_stream(sink, table.schema)
    writer.write_table(table)
    writer.close()
    return sink.getvalue().to_pybytes()


def ipc_deserialize(data: bytes) -> pa.Table:
    reader = pa.ipc.open_stream(data)
    return reader.read_all()


def print_header(title: str) -> None:
    print(f"\n{'─' * 60}\n  {title}\n{'─' * 60}")


def print_result(result_bytes: bytes, label: str) -> None:
    if result_bytes is None:
        print(f"  (no results)")
        return
    table = ipc_deserialize(result_bytes)
    df = table.to_pandas()
    print(f"\n  {label}  ({table.num_rows} rows)")
    print(df.to_string(index=False))


# ── main ─────────────────────────────────────────────────────


def main():
    from apiary import Apiary

    storage_url = os.environ.get("APIARY_STORAGE_URL", "s3://apiary/iot")
    name = os.environ.get("APIARY_NAME", "iot-pipeline")

    num_sensors = 20
    rows_per_sensor = 100
    num_batches = 5

    print("=" * 60)
    print("  IoT Sensor Pipeline Example")
    print("  Pi3-class container → MinIO S3 bucket")
    print("=" * 60)

    # ── 1. Start node ────────────────────────────────────────
    print_header("1 · Starting Apiary node")
    ap = Apiary(name, storage=storage_url)
    ap.start()

    status = ap.status()
    print(f"  Node  : {status['node_id'][:12]}…")
    print(f"  Cores : {status['cores']}  |  Memory : {status['memory_gb']:.2f} GB")
    print(f"  Bees  : {status['bees']}  |  Storage : {status['storage']}")

    # ── 2. Create namespace ──────────────────────────────────
    print_header("2 · Creating namespace: iot.factory.sensors")

    ap.create_hive("iot")
    ap.create_box("iot", "factory")
    ap.create_frame(
        "iot", "factory", "sensors",
        {
            "sensor_id": "string",
            "region": "string",
            "timestamp": "string",
            "temperature": "float64",
            "humidity": "float64",
            "pressure": "float64",
        },
        partition_by=["region"],
    )
    print("  ✓ iot.factory.sensors (partitioned by region)")
    print(f"  Regions: factory-floor, cold-storage, server-room, loading-dock")

    # ── 3. Streaming ingestion ───────────────────────────────
    print_header("3 · Streaming ingestion — {0} batches".format(num_batches))

    total_rows = 0
    total_bytes = 0
    base_time = datetime(2026, 2, 17, 0, 0, 0)
    batch_duration = timedelta(seconds=rows_per_sensor * 60)

    for batch_idx in range(num_batches):
        batch_start = base_time + batch_idx * batch_duration

        batch = generate_sensor_batch(
            num_sensors=num_sensors,
            rows_per_sensor=rows_per_sensor,
            start_time=batch_start,
            seed=42 + batch_idx,
        )

        ipc_data = ipc_serialize(batch)
        result = ap.write_to_frame("iot", "factory", "sensors", ipc_data)

        total_rows += result["rows_written"]
        total_bytes += result["bytes_written"]

        print(
            f"  Batch {batch_idx + 1}/{num_batches}: "
            f"{result['rows_written']:>5} rows, "
            f"{result['cells_written']} cells, "
            f"{result['bytes_written']:>7,} bytes, "
            f"v{result['version']}, "
            f"{result['duration_ms']} ms"
        )

    print(f"\n  Total: {total_rows:,} rows, {total_bytes:,} bytes ingested")

    # ── 4. Analytical queries ────────────────────────────────
    print_header("4 · Analytical queries")

    # 4a. Average temperature per region
    print("\n  ── 4a. Average temperature per region ──")
    print_result(
        ap.sql(
            "SELECT region, "
            "  COUNT(*) AS readings, "
            "  ROUND(AVG(temperature), 2) AS avg_temp, "
            "  ROUND(MIN(temperature), 2) AS min_temp, "
            "  ROUND(MAX(temperature), 2) AS max_temp "
            "FROM iot.factory.sensors "
            "GROUP BY region "
            "ORDER BY avg_temp DESC"
        ),
        "Temperature summary by region",
    )

    # 4b. Hot sensors (possible anomalies)
    print("\n  ── 4b. Sensors exceeding 35°C (anomalies) ──")
    print_result(
        ap.sql(
            "SELECT sensor_id, region, timestamp, temperature "
            "FROM iot.factory.sensors "
            "WHERE temperature > 35.0 "
            "ORDER BY temperature DESC "
            "LIMIT 10"
        ),
        "Hot sensor readings (top 10)",
    )

    # 4c. Readings per region
    print("\n  ── 4c. Reading count per region ──")
    print_result(
        ap.sql(
            "SELECT region, COUNT(*) AS total_readings "
            "FROM iot.factory.sensors "
            "GROUP BY region "
            "ORDER BY total_readings DESC"
        ),
        "Readings per region",
    )

    # 4d. Pressure extremes
    print("\n  ── 4d. Pressure extremes ──")
    print_result(
        ap.sql(
            "SELECT "
            "  ROUND(MIN(pressure), 2) AS min_pressure, "
            "  ROUND(MAX(pressure), 2) AS max_pressure, "
            "  ROUND(AVG(pressure), 2) AS avg_pressure "
            "FROM iot.factory.sensors"
        ),
        "Pressure stats (all regions)",
    )

    # 4e. Humidity distribution
    print("\n  ── 4e. Humidity distribution by region ──")
    print_result(
        ap.sql(
            "SELECT region, "
            "  ROUND(AVG(humidity), 1) AS avg_humidity, "
            "  ROUND(MIN(humidity), 1) AS min_humidity, "
            "  ROUND(MAX(humidity), 1) AS max_humidity "
            "FROM iot.factory.sensors "
            "GROUP BY region "
            "ORDER BY avg_humidity DESC"
        ),
        "Humidity by region",
    )

    # ── 5. Partition-filtered read ───────────────────────────
    print_header("5 · Partition-filtered read — cold-storage only")

    cold_data = ap.read_from_frame(
        "iot", "factory", "sensors",
        partition_filter="region = 'cold-storage'",
    )
    if cold_data:
        cold_table = ipc_deserialize(cold_data)
        df = cold_table.to_pandas()
        print(f"  Rows returned: {len(df)}")
        print(f"  Temp range   : {df['temperature'].min():.1f}°C → {df['temperature'].max():.1f}°C")
        print(f"  Unique sensors: {df['sensor_id'].nunique()}")
    else:
        print("  (no data for cold-storage partition)")

    # ── 6. Frame overwrite (data correction) ─────────────────
    print_header("6 · Frame overwrite — correcting sensor calibration")

    # Generate a corrected dataset — same shape, adjusted temperatures
    corrected = generate_sensor_batch(
        num_sensors=num_sensors,
        rows_per_sensor=50,  # Smaller corrected dataset
        seed=99,
    )
    ipc_corrected = ipc_serialize(corrected)
    overwrite_result = ap.overwrite_frame("iot", "factory", "sensors", ipc_corrected)

    print(f"  Overwrite version : {overwrite_result['version']}")
    print(f"  Rows              : {overwrite_result['rows_written']}")
    print(f"  Bytes             : {overwrite_result['bytes_written']:,}")

    # Verify the overwrite
    count_bytes = ap.sql("SELECT COUNT(*) AS cnt FROM iot.factory.sensors")
    count_table = ipc_deserialize(count_bytes)
    new_count = count_table.column("cnt")[0].as_py()
    print(f"  Verified row count: {new_count} (was {total_rows:,})")

    # ── 7. Monitoring under load ─────────────────────────────
    print_header("7 · Colony health after sustained writes")

    colony = ap.colony_status()
    print(f"  Temperature  : {colony['temperature']:.3f}")
    print(f"  Regulation   : {colony['regulation']}")
    print(f"  Setpoint     : {colony['setpoint']}")

    swarm = ap.swarm_status()
    print(f"  Swarm nodes  : {len(swarm['nodes'])}")
    print(f"  Total bees   : {swarm['total_bees']}")

    # ── Done ─────────────────────────────────────────────────
    print_header("Done!")
    print("  IoT pipeline example complete. Shutting down …")
    ap.shutdown()
    print("  ✓ Node stopped.\n")


if __name__ == "__main__":
    main()
