# Example 01 — Quickstart

A single Apiary node running on Pi3-class resources, writing to an S3 bucket
(MinIO). Demonstrates the core workflow: create a namespace, write data, run SQL
queries, and inspect cluster health.

## What it demonstrates

| Feature | Detail |
|---------|--------|
| S3 storage | Apiary stores all data in MinIO (S3-compatible) — no local disk |
| Namespace hierarchy | Hive → Box → Frame (database → schema → table) |
| Arrow IPC writes | Data serialised as Arrow IPC streams, written via the Python SDK |
| SQL queries | SELECT, WHERE, GROUP BY, ORDER BY, LIMIT — powered by DataFusion |
| Metadata commands | SHOW HIVES, SHOW BOXES, SHOW FRAMES, DESCRIBE |
| Monitoring | Colony temperature, bee pool status, swarm overview |
| Pi3 constraints | Container limited to 2 CPUs / 512 MB RAM |

## Prerequisites

1. **Docker** and **Docker Compose** (v2)
2. The Apiary Docker image built from the main repo:
   ```bash
   cd /path/to/apiary
   docker build -t apiary:latest .
   ```

## Run

```bash
cd 01-quickstart
docker compose up
```

The example prints results to stdout and then shuts down cleanly.

To clean up all volumes:

```bash
docker compose down -v
```

## Expected output

```
══════════════════════════════════════════════════════════════
  Apiary Quickstart Example
  Pi3-class container → MinIO S3 bucket
══════════════════════════════════════════════════════════════

────────────────────────────────────────────────────────────
  1 · Starting Apiary node
────────────────────────────────────────────────────────────
  Node ID  : <uuid>
  Cores    : 2
  Memory   : 0.50 GB
  Bees     : 2
  Storage  : s3://apiary/quickstart

────────────────────────────────────────────────────────────
  2 · Creating namespace: demo.weather.readings
────────────────────────────────────────────────────────────
  ✓ Hive 'demo' created
  ✓ Box  'weather' created
  ✓ Frame 'readings' created (partitioned by city)

────────────────────────────────────────────────────────────
  3 · Writing weather data
────────────────────────────────────────────────────────────
  Rows written  : 15
  Cells written : 3
  ...

────────────────────────────────────────────────────────────
  4 · Running SQL queries
────────────────────────────────────────────────────────────
  ... (5 query results printed) ...

────────────────────────────────────────────────────────────
  6 · Monitoring
────────────────────────────────────────────────────────────
  Colony temperature : 0.123
  Regulation state  : cold
  ...
```

## Adapting this example

- **Change storage target**: set `APIARY_STORAGE_URL=s3://your-bucket/prefix` and
  provide real AWS credentials via `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`.
- **Adjust constraints**: edit the `deploy.resources` block in `docker-compose.yml`
  to simulate other hardware (Pi4, Pi5).
- **Use your own data**: replace the inline `pa.table(...)` in `quickstart.py` with
  data loaded from CSV or Parquet via `pandas` / `pyarrow`.
