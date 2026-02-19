#!/usr/bin/env python3
"""Apiary Quickstart — end-to-end demo on Pi3-class hardware.

Demonstrates:
  • Connecting to S3 (MinIO) storage
  • Creating hives, boxes, and frames (namespaces)
  • Writing data via Arrow IPC
  • Running SQL queries (SELECT, WHERE, GROUP BY, ORDER BY)
  • Inspecting metadata (SHOW, DESCRIBE)
  • Monitoring (colony temperature, bee status)
"""

import os
import sys
import time

import pyarrow as pa

# ── helpers ──────────────────────────────────────────────────


def ipc_serialize(table: pa.Table) -> bytes:
    """Serialize a PyArrow Table to Arrow IPC stream bytes."""
    sink = pa.BufferOutputStream()
    writer = pa.ipc.new_stream(sink, table.schema)
    writer.write_table(table)
    writer.close()
    return sink.getvalue().to_pybytes()


def ipc_deserialize(data: bytes) -> pa.Table:
    """Deserialize Arrow IPC stream bytes to a PyArrow Table."""
    reader = pa.ipc.open_stream(data)
    return reader.read_all()


def print_header(title: str) -> None:
    width = 60
    print(f"\n{'─' * width}")
    print(f"  {title}")
    print(f"{'─' * width}")


def print_table(table: pa.Table, max_rows: int = 20) -> None:
    """Pretty-print an Arrow table as aligned columns."""
    df = table.to_pandas()
    if len(df) > max_rows:
        print(df.head(max_rows).to_string(index=False))
        print(f"  … ({len(df)} rows total)")
    else:
        print(df.to_string(index=False))


def print_result_set(result_bytes: bytes, label: str) -> None:
    """Deserialize and print a query result."""
    if result_bytes is None:
        print(f"  (no results)")
        return
    table = ipc_deserialize(result_bytes)
    print(f"\n  {label}  ({table.num_rows} rows)")
    print_table(table)


# ── main ─────────────────────────────────────────────────────


def main():
    from apiary import Apiary

    storage_url = os.environ.get("APIARY_STORAGE_URL", "s3://apiary/quickstart")
    name = os.environ.get("APIARY_NAME", "quickstart")

    print("=" * 60)
    print("  Apiary Quickstart Example")
    print("  Pi3-class container → MinIO S3 bucket")
    print("=" * 60)

    # ── 1. Start the node ────────────────────────────────────
    print_header("1 · Starting Apiary node")

    ap = Apiary(name, storage=storage_url)
    ap.start()

    status = ap.status()
    print(f"  Node ID  : {status['node_id']}")
    print(f"  Cores    : {status['cores']}")
    print(f"  Memory   : {status['memory_gb']:.2f} GB")
    print(f"  Bees     : {status['bees']}")
    print(f"  Storage  : {status['storage']}")

    # ── 2. Create namespace ──────────────────────────────────
    print_header("2 · Creating namespace: demo.weather.readings")

    ap.create_hive("demo")
    ap.create_box("demo", "weather")
    ap.create_frame(
        "demo",
        "weather",
        "readings",
        {
            "city": "string",
            "date": "string",
            "temp_c": "float64",
            "humidity": "float64",
            "wind_kph": "float64",
            "condition": "string",
        },
        partition_by=["city"],
    )
    print("  ✓ Hive 'demo' created")
    print("  ✓ Box  'weather' created")
    print("  ✓ Frame 'readings' created (partitioned by city)")

    # ── 3. Write data ────────────────────────────────────────
    print_header("3 · Writing weather data")

    weather = pa.table(
        {
            "city": [
                "London", "London", "London", "London", "London",
                "Paris",  "Paris",  "Paris",  "Paris",  "Paris",
                "Tokyo",  "Tokyo",  "Tokyo",  "Tokyo",  "Tokyo",
            ],
            "date": [
                "2026-02-13", "2026-02-14", "2026-02-15", "2026-02-16", "2026-02-17",
                "2026-02-13", "2026-02-14", "2026-02-15", "2026-02-16", "2026-02-17",
                "2026-02-13", "2026-02-14", "2026-02-15", "2026-02-16", "2026-02-17",
            ],
            "temp_c": [
                7.2, 8.1, 6.5, 9.3, 7.8,
                12.4, 14.2, 11.8, 15.1, 13.6,
                5.1, 6.8, 8.2, 4.9, 7.1,
            ],
            "humidity": [
                82.0, 78.0, 85.0, 75.0, 80.0,
                65.0, 60.0, 70.0, 55.0, 62.0,
                45.0, 50.0, 42.0, 55.0, 48.0,
            ],
            "wind_kph": [
                24.0, 18.0, 32.0, 15.0, 22.0,
                12.0, 8.0, 15.0, 10.0, 14.0,
                20.0, 25.0, 18.0, 30.0, 22.0,
            ],
            "condition": [
                "rain", "cloudy", "rain", "cloudy", "rain",
                "sunny", "sunny", "cloudy", "sunny", "cloudy",
                "clear", "clear", "cloudy", "clear", "clear",
            ],
        }
    )

    ipc_data = ipc_serialize(weather)
    result = ap.write_to_frame("demo", "weather", "readings", ipc_data)

    print(f"  Rows written  : {result['rows_written']}")
    print(f"  Cells written : {result['cells_written']}")
    print(f"  Bytes written : {result['bytes_written']:,}")
    print(f"  Version       : {result['version']}")
    print(f"  Duration      : {result['duration_ms']} ms")

    # ── 4. SQL queries ───────────────────────────────────────
    print_header("4 · Running SQL queries")

    # 4a. Select all
    print("\n  ── 4a. SELECT * (all rows) ──")
    print_result_set(
        ap.sql("SELECT * FROM demo.weather.readings ORDER BY city, date"),
        "All weather readings",
    )

    # 4b. Filter
    print("\n  ── 4b. WHERE temp_c > 10 ──")
    print_result_set(
        ap.sql(
            "SELECT city, date, temp_c, condition "
            "FROM demo.weather.readings "
            "WHERE temp_c > 10.0 "
            "ORDER BY temp_c DESC"
        ),
        "Warm days (temp > 10°C)",
    )

    # 4c. Aggregation
    print("\n  ── 4c. GROUP BY city — averages ──")
    print_result_set(
        ap.sql(
            "SELECT city, "
            "  COUNT(*) AS readings, "
            "  ROUND(AVG(temp_c), 1) AS avg_temp, "
            "  ROUND(AVG(humidity), 1) AS avg_humidity, "
            "  ROUND(AVG(wind_kph), 1) AS avg_wind "
            "FROM demo.weather.readings "
            "GROUP BY city "
            "ORDER BY avg_temp DESC"
        ),
        "Average conditions by city",
    )

    # 4d. Top-N
    print("\n  ── 4d. ORDER BY + LIMIT — windiest days ──")
    print_result_set(
        ap.sql(
            "SELECT city, date, wind_kph, condition "
            "FROM demo.weather.readings "
            "ORDER BY wind_kph DESC "
            "LIMIT 5"
        ),
        "Top 5 windiest days",
    )

    # 4e. Filtered aggregation
    print("\n  ── 4e. Rainy days aggregation ──")
    print_result_set(
        ap.sql(
            "SELECT city, COUNT(*) AS rainy_days, "
            "  ROUND(AVG(temp_c), 1) AS avg_temp_rainy "
            "FROM demo.weather.readings "
            "WHERE condition = 'rain' "
            "GROUP BY city "
            "ORDER BY rainy_days DESC"
        ),
        "Rainy day statistics",
    )

    # ── 5. Metadata inspection ───────────────────────────────
    print_header("5 · Metadata inspection")

    print("\n  ── SHOW HIVES ──")
    print_result_set(ap.sql("SHOW HIVES"), "Hives")

    print("\n  ── SHOW BOXES IN demo ──")
    print_result_set(ap.sql("SHOW BOXES IN demo"), "Boxes in demo")

    print("\n  ── SHOW FRAMES IN demo.weather ──")
    print_result_set(ap.sql("SHOW FRAMES IN demo.weather"), "Frames in demo.weather")

    print("\n  ── DESCRIBE demo.weather.readings ──")
    print_result_set(
        ap.sql("DESCRIBE demo.weather.readings"),
        "Frame schema & stats",
    )

    # ── 6. Monitoring ────────────────────────────────────────
    print_header("6 · Monitoring")

    colony = ap.colony_status()
    print(f"  Colony temperature : {colony['temperature']:.3f}")
    print(f"  Regulation state  : {colony['regulation']}")
    print(f"  Setpoint          : {colony['setpoint']}")

    bees = ap.bee_status()
    print(f"\n  Bee pool ({len(bees)} bees):")
    for bee in bees:
        used_mb = bee["memory_used"] / (1024 * 1024)
        budget_mb = bee["memory_budget"] / (1024 * 1024)
        print(f"    {bee['bee_id'][:8]}…  {used_mb:.1f} / {budget_mb:.1f} MB")

    swarm = ap.swarm_status()
    print(f"\n  Swarm: {len(swarm['nodes'])} node(s), "
          f"{swarm['total_bees']} bees")

    # ── Done ─────────────────────────────────────────────────
    print_header("Done!")
    print("  Quickstart complete. Shutting down …")
    ap.shutdown()
    print("  ✓ Node stopped.\n")


if __name__ == "__main__":
    main()
