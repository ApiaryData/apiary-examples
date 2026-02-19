#!/usr/bin/env python3
"""Swarm coordinator — demonstrates multi-node Apiary on Pi3 resources.

This script runs on node-1 and orchestrates the full demonstration:
  1. Starts an Apiary node and waits for the swarm to converge (3 nodes)
  2. Creates a namespace and writes a sales dataset
  3. Runs distributed queries
  4. Prints full swarm topology and colony health per node
  5. Documents how to observe node failure
"""

import os
import sys
import time
import random

import pyarrow as pa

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


# ── data generation ──────────────────────────────────────────


def generate_sales(num_rows: int = 10000, seed: int = 42) -> pa.Table:
    """Generate a sales transaction dataset.

    Columns: transaction_id, store_id, product_id, quantity,
             amount, timestamp
    Partitioned by store_id (5 stores).
    """
    rng = random.Random(seed)
    stores = [f"store-{i:02d}" for i in range(1, 6)]
    products = [f"prod-{i:03d}" for i in range(1, 51)]

    transaction_ids = []
    store_ids = []
    product_ids = []
    quantities = []
    amounts = []
    timestamps = []

    for i in range(num_rows):
        store = rng.choice(stores)
        product = rng.choice(products)
        qty = rng.randint(1, 20)
        price = round(rng.uniform(5.0, 500.0), 2)

        # Spread over 30 days, business hours (08:00–20:00)
        day = rng.randint(0, 29)
        hour = rng.randint(8, 19)
        minute = rng.randint(0, 59)
        ts = f"2026-01-{day + 1:02d}T{hour:02d}:{minute:02d}:00"

        transaction_ids.append(f"txn-{i:06d}")
        store_ids.append(store)
        product_ids.append(product)
        quantities.append(qty)
        amounts.append(price * qty)
        timestamps.append(ts)

    return pa.table(
        {
            "transaction_id": transaction_ids,
            "store_id": store_ids,
            "product_id": product_ids,
            "quantity": quantities,
            "amount": [round(a, 2) for a in amounts],
            "timestamp": timestamps,
        }
    )


# ── main ─────────────────────────────────────────────────────


def main():
    from apiary import Apiary

    storage_url = os.environ.get("APIARY_STORAGE_URL", "s3://apiary/swarm")
    name = os.environ.get("APIARY_NAME", "swarm")

    print("=" * 60)
    print("  Multi-Node Swarm Example")
    print("  3× Pi3-class nodes → MinIO S3 bucket")
    print("=" * 60)

    # ── 1. Start node and wait for swarm ─────────────────────
    print_header("1 · Starting coordinator node")

    ap = Apiary(name, storage=storage_url)
    ap.start()

    status = ap.status()
    print(f"  Coordinator : {status['node_id'][:12]}…")
    print(f"  Cores       : {status['cores']}  |  Memory : {status['memory_gb']:.2f} GB")

    print_header("2 · Waiting for swarm convergence (3 nodes)")

    expected_nodes = 3
    timeout = 120  # seconds
    start = time.time()
    alive = 0

    while time.time() - start < timeout:
        try:
            swarm = ap.swarm_status()
            nodes = swarm.get("nodes", [])
            alive = len(nodes)
            if alive >= expected_nodes:
                break
        except Exception:
            pass
        elapsed = int(time.time() - start)
        print(f"  {elapsed:>3}s — {alive}/{expected_nodes} nodes visible …", flush=True)
        time.sleep(5)

    swarm = ap.swarm_status()
    nodes = swarm.get("nodes", [])
    alive = len(nodes)

    if alive < expected_nodes:
        print(f"\n  ⚠ Only {alive}/{expected_nodes} nodes joined within {timeout}s")
        print(f"  Continuing with {alive} node(s) …")
    else:
        print(f"\n  ✓ All {expected_nodes} nodes alive!")

    # ── 3. Swarm topology ────────────────────────────────────
    print_header("3 · Swarm topology")

    print(f"  {'Node ID':<14}  {'Bees':>5}  {'Temp':>6}  {'Regulation'}")
    print(f"  {'─' * 14}  {'─' * 5}  {'─' * 6}  {'─' * 12}")

    for node in nodes:
        nid = node.get("node_id", "?")[:12] + "…"
        bees = node.get("bees", "?")
        temp = node.get("colony_temperature", 0.0)
        regulation = node.get("regulation", "?")
        print(f"  {nid:<14}  {bees:>5}  {temp:>6.3f}  {regulation}")

    print(f"\n  Total bees : {swarm.get('total_bees', '?')}")

    # ── 4. Create namespace and write data ───────────────────
    print_header("4 · Creating namespace and writing sales data")

    ap.create_hive("retail")
    ap.create_box("retail", "sales")
    ap.create_frame(
        "retail", "sales", "transactions",
        {
            "transaction_id": "string",
            "store_id": "string",
            "product_id": "string",
            "quantity": "int64",
            "amount": "float64",
            "timestamp": "string",
        },
        partition_by=["store_id"],
    )
    print("  ✓ retail.sales.transactions (partitioned by store_id)")

    sales = generate_sales(num_rows=10000, seed=42)
    ipc_data = ipc_serialize(sales)
    result = ap.write_to_frame("retail", "sales", "transactions", ipc_data)

    print(f"  Rows    : {result['rows_written']:,}")
    print(f"  Cells   : {result['cells_written']}")
    print(f"  Bytes   : {result['bytes_written']:,}")
    print(f"  Version : {result['version']}")
    print(f"  Duration: {result['duration_ms']} ms")

    # ── 5. Distributed queries ───────────────────────────────
    print_header("5 · Running queries (distributed across swarm)")

    # 5a. Revenue by store
    print("\n  ── 5a. Total revenue by store ──")
    print_result(
        ap.sql(
            "SELECT store_id, "
            "  COUNT(*) AS transactions, "
            "  ROUND(SUM(amount), 2) AS total_revenue, "
            "  ROUND(AVG(amount), 2) AS avg_order "
            "FROM retail.sales.transactions "
            "GROUP BY store_id "
            "ORDER BY total_revenue DESC"
        ),
        "Revenue by store",
    )

    # 5b. Top products by revenue
    print("\n  ── 5b. Top 10 products by revenue ──")
    print_result(
        ap.sql(
            "SELECT product_id, "
            "  COUNT(*) AS orders, "
            "  SUM(quantity) AS units_sold, "
            "  ROUND(SUM(amount), 2) AS revenue "
            "FROM retail.sales.transactions "
            "GROUP BY product_id "
            "ORDER BY revenue DESC "
            "LIMIT 10"
        ),
        "Top 10 products",
    )

    # 5c. High-value orders
    print("\n  ── 5c. High-value orders (> $5,000) ──")
    print_result(
        ap.sql(
            "SELECT transaction_id, store_id, product_id, "
            "  quantity, amount "
            "FROM retail.sales.transactions "
            "WHERE amount > 5000.0 "
            "ORDER BY amount DESC "
            "LIMIT 10"
        ),
        "High-value orders (top 10)",
    )

    # 5d. Daily volume
    print("\n  ── 5d. Daily transaction volume ──")
    print_result(
        ap.sql(
            "SELECT "
            "  SUBSTR(timestamp, 1, 10) AS date, "
            "  COUNT(*) AS transactions, "
            "  ROUND(SUM(amount), 2) AS daily_revenue "
            "FROM retail.sales.transactions "
            "GROUP BY SUBSTR(timestamp, 1, 10) "
            "ORDER BY date "
            "LIMIT 10"
        ),
        "Daily volume (first 10 days)",
    )

    # 5e. Cross-store comparison
    print("\n  ── 5e. Cross-store product overlap ──")
    print_result(
        ap.sql(
            "SELECT product_id, "
            "  COUNT(DISTINCT store_id) AS stores_carrying, "
            "  SUM(quantity) AS total_units "
            "FROM retail.sales.transactions "
            "GROUP BY product_id "
            "HAVING COUNT(DISTINCT store_id) >= 4 "
            "ORDER BY total_units DESC "
            "LIMIT 10"
        ),
        "Products in 4+ stores",
    )

    # ── 6. Frame metadata ────────────────────────────────────
    print_header("6 · Frame metadata")

    print_result(
        ap.sql("DESCRIBE retail.sales.transactions"),
        "Frame description",
    )

    # ── 7. Colony health across the swarm ────────────────────
    print_header("7 · Colony health across the swarm")

    colony = ap.colony_status()
    print(f"  This node's temperature : {colony['temperature']:.3f}")
    print(f"  Regulation              : {colony['regulation']}")

    swarm = ap.swarm_status()
    print(f"\n  Swarm-wide view:")
    for node in swarm.get("nodes", []):
        nid = node.get("node_id", "?")[:12] + "…"
        temp = node.get("colony_temperature", 0.0)
        bees = node.get("bees", "?")
        idle = node.get("idle_bees", "?")
        print(f"    {nid}  temp={temp:.3f}  bees={bees} (idle={idle})")

    # ── 8. Node failure observation ──────────────────────────
    print_header("8 · Node failure observation")
    print("  To observe node failure handling, open a second terminal and run:")
    print()
    print("    docker compose stop node-3")
    print()
    print("  Then watch swarm-node-1 logs. Within ~30 seconds the stopped node")
    print("  will transition: Alive → Suspect → Dead in the world view.")
    print()
    print("  To verify, you can also check:")
    print("    docker compose exec node-1 python3 -c \\")
    print('      "from apiary import Apiary; import os; '
          "ap = Apiary('swarm', storage=os.environ['APIARY_STORAGE_URL']); "
          "ap.start(); print(ap.swarm_status()); ap.shutdown()\"")

    # ── Done ─────────────────────────────────────────────────
    print_header("Done!")
    print("  Multi-node swarm example complete.")
    print("  Worker nodes (node-2, node-3) remain running.")
    print("  To stop everything: docker compose down -v")

    ap.shutdown()
    print("  ✓ Coordinator stopped.\n")


if __name__ == "__main__":
    main()
