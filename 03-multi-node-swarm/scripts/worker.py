#!/usr/bin/env python3
"""Swarm worker node — joins the swarm and accepts distributed work.

Starts an Apiary node that writes heartbeats, participates in the
world view, and picks up distributed query tasks from _queries/.
Runs until SIGINT/SIGTERM.
"""

import os
import signal
import sys
import time


def main():
    try:
        from apiary import Apiary
    except ImportError:
        print("ERROR: 'apiary' package not installed", file=sys.stderr)
        sys.exit(1)

    name = os.environ.get("APIARY_NAME", "swarm")
    storage_url = os.environ.get("APIARY_STORAGE_URL", "s3://apiary/swarm")
    role = os.environ.get("APIARY_NODE_ROLE", "worker")

    ap = Apiary(name, storage=storage_url)
    ap.start()

    status = ap.status()
    print(
        f"[{role}] Node {status['node_id'][:12]}… started — "
        f"{status['cores']} cores, {status['memory_gb']:.2f} GB, "
        f"{status['bees']} bees",
        flush=True,
    )

    # Graceful shutdown
    def _shutdown(sig, _frame):
        signame = signal.Signals(sig).name
        print(f"\n[{role}] {signame} received, shutting down …", flush=True)
        ap.shutdown()
        print(f"[{role}] Node stopped.", flush=True)
        sys.exit(0)

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    # Keep alive — log swarm status periodically
    try:
        while True:
            time.sleep(30)
            try:
                swarm = ap.swarm_status()
                colony = ap.colony_status()
                print(
                    f"[{role}] Swarm: {len(swarm['nodes'])} nodes, "
                    f"{swarm['total_bees']} bees | "
                    f"Temp: {colony['temperature']:.3f} ({colony['regulation']})",
                    flush=True,
                )
            except Exception as exc:
                print(f"[{role}] Warning: {exc}", flush=True)
    except Exception as exc:
        print(f"[{role}] Fatal: {exc}", file=sys.stderr, flush=True)
        ap.shutdown()
        sys.exit(1)


if __name__ == "__main__":
    main()
