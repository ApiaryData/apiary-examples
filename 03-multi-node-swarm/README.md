# Example 03 — Multi-Node Swarm

Three Apiary nodes running on Pi3-class resources, coordinating through an S3
bucket (MinIO). Demonstrates swarm formation via heartbeats, distributed query
execution, and node failure observation.

## What it demonstrates

| Feature | Detail |
|---------|--------|
| Swarm formation | 3 nodes discover each other via heartbeat files in S3 |
| World view | Each node builds a view of the cluster from `_heartbeats/` |
| Distributed queries | Coordinator distributes query work across idle bees |
| Node topology | Per-node bee count, colony temperature, regulation state |
| Sales analytics | Revenue, top products, daily volume, cross-store analysis |
| Node failure | How `Alive → Suspect → Dead` transitions appear in world view |
| Pi3 constraints | Each node limited to 2 CPUs / 512 MB RAM |

## Architecture

```
┌─────────────┐   ┌─────────────┐   ┌─────────────┐
│   node-1    │   │   node-2    │   │   node-3    │
│ coordinator │   │   worker    │   │   worker    │
│  2 CPU/512M │   │  2 CPU/512M │   │  2 CPU/512M │
└──────┬──────┘   └──────┬──────┘   └──────┬──────┘
       │                 │                 │
       └────────┬────────┴────────┬────────┘
                │                 │
         ┌──────┴──────┐  ┌──────┴──────┐
         │   MinIO     │  │  S3 bucket  │
         │  (storage)  │  │  apiary/    │
         └─────────────┘  └─────────────┘
```

All coordination happens through shared storage. There is no direct
node-to-node communication — nodes write heartbeats to `_heartbeats/` and
pick up query tasks from `_queries/`.

## Prerequisites

1. **Docker** and **Docker Compose** (v2)
2. The Apiary Docker image:
   ```bash
   cd /path/to/apiary
   docker build -t apiary:latest .
   ```

## Run

```bash
cd 03-multi-node-swarm
docker compose up
```

The output shows:
1. Worker nodes starting and writing heartbeats
2. Coordinator waiting for all 3 nodes to appear in the world view
3. Full swarm topology (node IDs, bee counts, temperatures)
4. Data ingestion (10,000 sales transactions)
5. Distributed query results
6. Colony health across all nodes
7. Instructions for observing node failure

## Observing node failure

While the example is running (the worker nodes stay up after the coordinator
finishes), open a second terminal:

```bash
# Stop one worker
docker compose stop node-3

# Watch the coordinator/worker logs — within ~30 seconds:
#   node-3: Alive → Suspect → Dead
docker compose logs -f node-2
```

Restart the node:

```bash
docker compose start node-3
# The node will re-appear as Alive within one heartbeat interval (~5s)
```

## What's happening under the hood

| Storage path | Purpose |
|-------------|---------|
| `_heartbeats/node_{id}.json` | Heartbeat files — updated every 5s per node |
| `_registry.json` | Namespace metadata (hives, boxes, frames) |
| `retail/sales/transactions/` | Parquet cells partitioned by store_id |
| `_queries/{id}/manifest.json` | Distributed query plans |
| `_queries/{id}/partial_{node}.arrow` | Partial results from each worker |

## Clean up

```bash
docker compose down -v
```

## Adapting this example

- **Scale to more nodes**: duplicate a `node-N` service in `docker-compose.yml`
  and update `expected_nodes` in `coordinator.py`
- **Larger dataset**: increase `num_rows` in `generate_sales()` or add more
  stores/products
- **Real cluster**: deploy each service to a different Raspberry Pi using
  Docker Swarm or Kubernetes, pointing all nodes at the same S3 bucket
