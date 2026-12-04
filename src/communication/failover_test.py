"""Primary crash in the middle of a booking, with failover and retry (UNG-151 / UNG-152 / UNG-153).

    python3 -m src.communication.failover_test --output logs/milestone5-failover

Three ``PropertyReplica`` processes hold the property data (replication.py): property-P1 is the
primary, property-P2 and property-P3 are backups. The driver process runs the Payment node and a
ReservationNode that books through a ``PropertyReplicaSet`` with the heartbeat fault detector on.

1. Booking 1 (property 103) commits normally. All three replicas report the same seq and digest.
2. The driver arms a crash on P1: after P1 has replicated the next ``property.hold`` it SIGKILLs
   itself before it answers. That is the worst case for the client, the hold happened but the
   reply is lost.
3. Booking 2 (property 101) is sent. P1 replicates the hold and dies (exit code -9). The
   reservation node gets a closed connection, fails over (P3 is promoted, epoch 1) and retries
   the hold there. The hold is keyed by the transaction id so the retry is a no-op, the saga goes
   on, the card is charged once and the booking commits.
4. P2 and P3 agree (same seq, same digest) and the room is held by booking 2's transaction.
5. P1 is restarted without ``--primary``. It finds P3, joins as a backup and installs P3's data,
   so all three replicas agree again.

Every node writes ``nodes/<node>.jsonl``; the run ends with ``merge_logs`` writing ``ordered.jsonl``
in (lc, node) order and ``summary.json``. The output directory must be new. Only the child
processes started here are ever signalled.
"""
from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

from .merge_logs import check_causality, merge_logs

ROOT = Path(__file__).resolve().parents[2]
NAMES = ("property-P1", "property-P2", "property-P3")


def _free_ports(n: int) -> list[int]:
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


def run_failover_test(output: Path, timeout: float = 20, verbose: bool = False) -> dict:
    output = Path(output)
    if output.exists():
        raise FileExistsError(f"{output} already exists; pick a new --output directory")
    output.mkdir(parents=True)
    capture_env = {"COMM_QUIET": "1", "COMM_LOG_FILE": str(output / "messages.jsonl"),
                   "COMM_NODE_LOG_DIR": str(output / "nodes")}
    previous = {key: os.environ.get(key) for key in capture_env}
    os.environ.update(capture_env)
    out = print if verbose else (lambda *a, **k: None)

    # imported after the environment is set, so the driver's loggers write into the capture directory
    from .payment import PaymentNode
    from .replication import PropertyReplicaSet
    from .rpc import RPCClient
    from .services import ReservationNode

    ports = dict(zip(NAMES, _free_ports(len(NAMES))))
    addrs = {n: ("127.0.0.1", p) for n, p in ports.items()}
    peers = ",".join(f"{n}={p}" for n, p in ports.items())
    processes: dict[str, subprocess.Popen] = {}
    streams, nodes = [], []
    summary: dict = {"status": "failed"}

    def spawn(name: str, primary: bool = False) -> None:
        stream = (output / f"{name}.out").open("a", encoding="utf-8")
        streams.append(stream)
        cmd = [sys.executable, "-m", "src.communication.run", "property-replica", name, "--peers", peers,
               "--fault-injection"] + (["--primary"] if primary else [])
        processes[name] = subprocess.Popen(cmd, cwd=ROOT, env={**os.environ}, stdout=stream, stderr=subprocess.STDOUT)

    def status(name: str) -> dict:
        with RPCClient("failover-driver", *addrs[name], timeout=2) as c:
            return c.call("replica.status")

    def wait_ready(name: str, cond=lambda st: True) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if processes[name].poll() is not None:
                raise RuntimeError(f"{name} exited with {processes[name].returncode}; see {name}.out")
            try:
                st = status(name)
                if cond(st):
                    return st
            except (OSError, ConnectionError):
                pass
            time.sleep(0.05)
        raise TimeoutError(f"{name} did not become ready")

    def table(names) -> dict:
        rows = {n: status(n) for n in names}
        for n, st in rows.items():
            out(f"      {n}: role={st['role']:<7} epoch={st['epoch']} seq={st['seq']} digest={st['digest']} "
                f"primary={st['primary']}")
        return rows

    try:
        spawn("property-P1", primary=True)
        wait_ready("property-P1")
        for name in NAMES[1:]:
            spawn(name)
            wait_ready(name, lambda st: st["primary"] == "property-P1")
        out("[1] three property replicas up: P1 primary, P2 and P3 backups")

        pay = PaymentNode(port=0).start()
        res = ReservationNode(port=0, payment_addr=("127.0.0.1", pay.port), property_replicas=addrs,
                              broker_addr=("127.0.0.1", 1), coordinator_addr=("127.0.0.1", 1)).start()
        nodes += [res, pay]
        res.enable_fault_detection(interval=0.2, timeout=0.3, dead_after=2)

        def book(pid: int) -> dict:
            with RPCClient("guest", "127.0.0.1", res.port, timeout=timeout) as c:
                return c.call("reservation.book_paid", property_id=pid, guest_name="Ann", nights=2, card_last4="4242")

        first = book(103)
        assert first["status"] == "accepted", first
        before = table(NAMES)
        assert len({(s["seq"], s["digest"]) for s in before.values()}) == 1, before
        out(f"[2] booking 1 committed ({first['txn_id']}), every replica at seq {before['property-P1']['seq']}")

        with RPCClient("failover-driver", *addrs["property-P1"], timeout=2) as c:
            c.call("replica.inject_crash", point="before-reply", write="property.hold")
        out("[3] P1 armed: it SIGKILLs itself after replicating the next hold, before it replies")

        t0 = time.monotonic()
        second = book(101)
        took = time.monotonic() - t0
        code = processes["property-P1"].wait(timeout=timeout)
        assert second["status"] == "accepted", second
        out(f"[4] booking 2 {second['status']} ({second['txn_id']}) in {took:.2f}s, P1 exited with {code}")
        assert code == -9 or os.name == "nt", f"P1 must be SIGKILLed, exit code {code}"
        fo = res.replicas.failovers
        assert fo and fo[0]["new"] == "property-P3" and fo[0]["epoch"] == 1, fo
        out(f"[5] failover: {fo[0]['old']} -> {fo[0]['new']} epoch {fo[0]['epoch']} ({fo[0]['reason']})")

        after = table(NAMES[1:])
        assert len({(s["seq"], s["digest"]) for s in after.values()}) == 1, after
        assert after["property-P3"]["seq"] == before["property-P1"]["seq"] + 1, "the retried hold must not write twice"
        with RPCClient("failover-driver", *addrs["property-P2"], timeout=2) as c:
            held = c.call("property.get", property_id=101)
        assert held["held_by"] == second["txn_id"], held
        payments = pay.list_payments()
        assert [p["status"] for p in payments] == ["charged", "charged"], payments
        out(f"[6] P2 and P3 agree at seq {after['property-P3']['seq']}, room 101 held by {held['held_by']}, "
            f"{len(payments)} payments (no double charge)")

        spawn("property-P1")
        wait_ready("property-P1", lambda st: st["primary"] == "property-P3")
        final = table(NAMES)
        assert len({(s["seq"], s["digest"]) for s in final.values()}) == 1, final
        assert final["property-P1"]["role"] == "backup"
        out("[7] P1 restarted, rejoined as a backup of P3 and caught up: all three replicas agree again")

        summary = {"status": "passed", "old_primary": "property-P1", "new_primary": "property-P3",
                   "primary_returncode": code, "booking_seconds": round(took, 3),
                   "bookings": [first["txn_id"], second["txn_id"]], "failovers": fo,
                   "replicas": final, "payments": payments}
        return summary
    except Exception as exc:
        summary["error"] = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        try:
            for n in nodes:
                n.stop()
            for proc in processes.values():
                if proc.poll() is None:
                    proc.terminate()
            for proc in processes.values():
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
            for stream in streams:
                stream.close()
        finally:
            try:
                events = merge_logs([output / "nodes"], output / "ordered.jsonl")
                summary["events"] = len(events)
                summary["causal_pairs_checked"] = check_causality(events)
                (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
                out(f"[8] merged {len(events)} events into {output / 'ordered.jsonl'}; "
                    f"{summary['causal_pairs_checked']} send/receive pairs in causal order")
            finally:
                for key, value in previous.items():
                    if value is None:
                        os.environ.pop(key, None)
                    else:
                        os.environ[key] = value


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--output", type=Path, default=Path("logs/milestone5-failover"))
    parser.add_argument("--timeout", type=float, default=20)
    args = parser.parse_args()
    s = run_failover_test(args.output, args.timeout, verbose=True)
    print(f"RESULT: {s['status']} - primary {s['old_primary']} killed (exit {s['primary_returncode']}) during a "
          f"booking, {s['new_primary']} promoted, booking committed in {s['booking_seconds']}s, replicas agree")


if __name__ == "__main__":
    main()
