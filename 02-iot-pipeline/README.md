# Example 02 — IoT Sensor Pipeline

Simulates a factory sensor network streaming data into Apiary on Pi3-class
hardware. Sensors across four factory regions generate temperature, humidity,
and pressure readings that are ingested in batches, queried analytically, and
corrected via frame overwrite.

## What it demonstrates

| Feature | Detail |
|---------|--------|
| Streaming ingestion | 5 batches × 2,000 rows written sequentially |
| Partitioned storage | Data partitioned by `region` for efficient pruning |
| Analytical SQL | Aggregations, filters, GROUP BY, ORDER BY, LIMIT |
| Partition-filtered reads | `read_from_frame(partition_filter=...)` reads only one region |
| Frame overwrite | Full replacement of frame data (simulates calibration correction) |
| Colony monitoring | Temperature + regulation state after sustained write load |
| Pi3 constraints | 2 CPUs / 512 MB RAM |

## Sensor regions

| Region | Temp baseline | Description |
|--------|--------------|-------------|
| factory-floor | ~28°C | Main production area |
| cold-storage | ~-2°C | Refrigerated storage |
| server-room | ~22°C | IT infrastructure |
| loading-dock | ~15°C | External loading area |

20 sensors are distributed round-robin across regions, each producing readings
at 1-minute intervals with realistic diurnal variation and noise.

## Prerequisites

1. **Docker** and **Docker Compose** (v2)
2. The Apiary Docker image:
   ```bash
   cd /path/to/apiary
   docker build -t apiary:latest .
   ```

## Run

```bash
cd 02-iot-pipeline
docker compose up
```

The pipeline prints batch progress, query results, and monitoring stats, then
shuts down cleanly.

Clean up:

```bash
docker compose down -v
```

## Expected output (abbreviated)

```
══════════════════════════════════════════════════════════════
  IoT Sensor Pipeline Example
══════════════════════════════════════════════════════════════

  3 · Streaming ingestion — 5 batches
  Batch 1/5:  2000 rows, 4 cells, 45,231 bytes, v1, 82 ms
  Batch 2/5:  2000 rows, 4 cells, 45,198 bytes, v2, 61 ms
  ...

  4a. Average temperature per region
    region          readings  avg_temp  min_temp  max_temp
    factory-floor     2500     28.12     18.43     37.88
    loading-dock      2500     15.03      4.21     25.87
    server-room       2500     22.01     17.88     26.14
    cold-storage      2500     -1.98     -5.12      1.23

  5 · Partition-filtered read — cold-storage only
    Rows returned: 2500
    Temp range   : -5.1°C → 1.2°C
    ...

  7 · Colony health after sustained writes
    Temperature  : 0.234
    Regulation   : cold
```

## Adapting this example

- **Scale up**: increase `num_sensors` or `rows_per_sensor` in `pipeline.py`
- **Add regions**: add entries to `REGION_PROFILES` in `generate_sensors.py`
- **Continuous mode**: wrap the ingestion loop in a `while True` to simulate
  never-ending sensor streams
- **Alert queries**: add SQL with `HAVING` to detect sensors outside normal ranges
