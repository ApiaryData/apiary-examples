# Apiary Examples

End-to-end examples demonstrating [Apiary](https://github.com/your-org/apiary)
running on Pi3-class containers with S3 (MinIO) storage. Each example is fully
self-contained — just build the Docker image and `docker compose up`.

## Prerequisites

1. **Docker** and **Docker Compose** v2
2. Build the Apiary image from the main repo:
   ```bash
   cd /path/to/apiary
   docker build -t apiary:latest .
   ```

## Examples

| # | Example | Description | Nodes | Difficulty |
|---|---------|-------------|-------|------------|
| 01 | [Quickstart](01-quickstart/) | Create data, run SQL queries, inspect metadata | 1 | Beginner |
| 02 | [IoT Pipeline](02-iot-pipeline/) | Streaming sensor ingestion, analytics, overwrites | 1 | Intermediate |
| 03 | [Multi-Node Swarm](03-multi-node-swarm/) | Swarm formation, distributed queries, node failure | 3 | Advanced |

## Quick run

```bash
# Example 01 — runs in ~30 seconds
cd 01-quickstart && docker compose up

# Example 02 — runs in ~2 minutes
cd 02-iot-pipeline && docker compose up

# Example 03 — coordinator runs then workers stay up
cd 03-multi-node-swarm && docker compose up
```

Clean up after any example:

```bash
docker compose down -v
```

## Resource constraints

All examples constrain Apiary nodes to match Raspberry Pi 3 specs:

| Resource | Limit | Reservation |
|----------|-------|-------------|
| CPU | 2.0 cores | 1.0 core |
| Memory | 512 MB | 256 MB |

This simulates the Pi 3's 1.4 GHz quad-core ARM / 1 GB RAM split across
services. To simulate other hardware, adjust the `deploy.resources` block
in each `docker-compose.yml`.

## What each example covers

### 01 — Quickstart

- Connect to S3 storage via the Python SDK
- Create the namespace hierarchy (Hive → Box → Frame)
- Write 15 rows of weather data as Arrow IPC
- Run 5 SQL queries: `SELECT *`, `WHERE`, `GROUP BY`, `ORDER BY + LIMIT`, filtered aggregation
- Inspect metadata: `SHOW HIVES`, `SHOW BOXES`, `SHOW FRAMES`, `DESCRIBE`
- Monitor colony temperature and bee pool status

### 02 — IoT Sensor Pipeline

- Generate realistic sensor data (20 sensors × 4 factory regions)
- Stream 5 batches of 2,000 rows (10,000 total)
- Analytical queries: averages, anomaly detection, distributions
- Partition-filtered reads (`region = 'cold-storage'`)
- Frame overwrite for data correction
- Colony health monitoring under sustained load

### 03 — Multi-Node Swarm

- 3 nodes discovering each other via S3 heartbeats
- Swarm convergence detection with progress output
- Swarm topology reporting (per-node bees, temperature, regulation)
- Write 10,000 sales transactions partitioned by store
- Distributed queries: revenue, top products, daily volume, cross-store analysis
- Node failure observation (Alive → Suspect → Dead transition)

## Project structure

```
apiary-examples/
├── README.md
├── .gitignore
├── 01-quickstart/
│   ├── README.md
│   ├── docker-compose.yml
│   └── scripts/
│       └── quickstart.py
├── 02-iot-pipeline/
│   ├── README.md
│   ├── docker-compose.yml
│   └── scripts/
│       ├── generate_sensors.py
│       └── pipeline.py
└── 03-multi-node-swarm/
    ├── README.md
    ├── docker-compose.yml
    └── scripts/
        ├── coordinator.py
        └── worker.py
```