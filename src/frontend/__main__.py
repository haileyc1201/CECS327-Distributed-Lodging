"""Start the whole Milestone 5 system and the web frontend with one command.

    python3 -m src.frontend [--port 8080] [--no-nodes]

Every node is its own OS process, started through ``src.communication.run`` exactly as in the README:

    property-P1 (primary), property-P2, property-P3   replicated property data      6041..6043
    payment                                           payment node                  6003
    broker + notification / analytics / audit         publish-subscribe             6010
    coordinator + replica-1..3                        group multicast               6020, 6101..6103
    reservation-replicated                            reservation node (saga, fault detection, failover)  6002

Then the HTTP gateway serves the page on http://127.0.0.1:8080. Ctrl+C stops everything this started.
Node output goes to logs/frontend/<node>.out. ``--no-nodes`` only starts the gateway (nodes already up).
"""
from __future__ import annotations

import argparse
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

from ..communication.replication import REPLICA_PORTS
from ..communication.services import PORTS
from .gateway import serve

ROOT = Path(__file__).resolve().parents[2]
LOGS = ROOT / "logs" / "frontend"

# (process name, run.py arguments, port to wait for or None)
NODES = [
    ("property-P1", ["property-replica", "property-P1", "--primary"], REPLICA_PORTS["property-P1"]),
    ("property-P2", ["property-replica", "property-P2"], REPLICA_PORTS["property-P2"]),
    ("property-P3", ["property-replica", "property-P3"], REPLICA_PORTS["property-P3"]),
    ("payment", ["payment"], PORTS["payment"]),
    ("broker", ["broker"], PORTS["broker"]),
    ("coordinator", ["coordinator"], PORTS["coordinator"]),
    ("notification-service", ["subscriber", "notification-service"], None),
    ("analytics-service", ["subscriber", "analytics-service"], None),
    ("audit-service", ["subscriber", "audit-service"], None),
    ("replica-1", ["replica", "replica-1", "6101"], 6101),
    ("replica-2", ["replica", "replica-2", "6102"], 6102),
    ("replica-3", ["replica", "replica-3", "6103"], 6103),
    ("reservation", ["reservation-replicated"], PORTS["reservation"]),
]


def _port_open(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.2)
        return s.connect_ex(("127.0.0.1", port)) == 0


def _wait(port: int, proc: subprocess.Popen, name: str, timeout: float = 10.0) -> None:
    end = time.time() + timeout
    while time.time() < end:
        if _port_open(port):
            return
        if proc.poll() is not None:
            raise RuntimeError(f"{name} exited with code {proc.returncode}, see {LOGS / (name + '.out')}")
        time.sleep(0.1)
    raise RuntimeError(f"{name} did not open port {port} in {timeout:.0f}s")


def start_nodes() -> list[subprocess.Popen]:
    busy = [p for _, _, p in NODES if p and _port_open(p)]
    if busy:
        raise SystemExit(f"ports already in use: {busy}. Stop the other run or use --no-nodes.")
    LOGS.mkdir(parents=True, exist_ok=True)
    procs = []
    for name, args, port in NODES:
        out = open(LOGS / f"{name}.out", "w")
        proc = subprocess.Popen([sys.executable, "-u", "-m", "src.communication.run", *args], cwd=ROOT,
                                stdout=out, stderr=subprocess.STDOUT, env={**os.environ, "PYTHONUNBUFFERED": "1"})
        procs.append(proc)
        if port:
            _wait(port, proc, name)
        print(f"  started {name:<22} pid {proc.pid}" + (f"  port {port}" if port else ""), flush=True)
    time.sleep(0.5)                                  # backups finish joining, subscribers connect
    return procs


def stop_nodes(procs: list[subprocess.Popen]) -> None:
    for p in reversed(procs):
        if p.poll() is None:
            p.send_signal(signal.SIGINT)              # run.py leaves rings and groups cleanly on Ctrl+C
    deadline = time.time() + 2
    for p in procs:
        try:
            p.wait(max(0.1, deadline - time.time()))
        except subprocess.TimeoutExpired:
            p.terminate()                             # SIGINT is ignored when started in the background
            try:
                p.wait(1)
            except subprocess.TimeoutExpired:
                p.kill()


def _on_term(signum, frame):
    raise KeyboardInterrupt


def main() -> None:
    ap = argparse.ArgumentParser(prog="python3 -m src.frontend")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--no-nodes", action="store_true", help="only start the gateway")
    args = ap.parse_args()
    signal.signal(signal.SIGTERM, _on_term)          # kill <pid> stops the nodes too, like Ctrl+C
    procs = [] if args.no_nodes else start_nodes()
    try:
        httpd = serve(args.port)
        print(f"frontend ready on http://127.0.0.1:{args.port}  (Ctrl+C to stop)", flush=True)
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop_nodes(procs)


if __name__ == "__main__":
    main()
