"""Fault detection demo: stop a node, watch the heartbeat detector notice it, bring it back.

Run from the repository root:  python -m src.communication.fault_demo
The detector's transitions are in logs/messages.jsonl (INFO entries with a ``fault`` field, note "FAULT ...")
and are announced on the broker topic ``cluster.fault``.
"""
from __future__ import annotations

import os
import time

os.environ.setdefault("COMM_QUIET", "1")  # messages still go to logs/messages.jsonl

from .broker import Broker, Subscriber  # noqa: E402
from .payment import PaymentNode  # noqa: E402
from .rpc import RPCClient  # noqa: E402
from .services import FAULT_TOPIC, PropertyNode, ReservationNode  # noqa: E402


def banner(text: str) -> None:
    print(f"\n=== {text} " + "=" * max(0, 60 - len(text)), flush=True)


def main() -> None:
    prop, pay, broker = PropertyNode(port=0).start(), PaymentNode(port=0).start(), Broker(port=0).start()
    watcher = Subscriber("fault-watcher", "127.0.0.1", broker.port, [FAULT_TOPIC]).start()
    res = ReservationNode(port=0, property_addr=("127.0.0.1", prop.port), payment_addr=("127.0.0.1", pay.port),
                          broker_addr=("127.0.0.1", broker.port), coordinator_addr=("127.0.0.1", 1)).start()
    nodes = [res, broker, prop, pay]
    try:
        banner("1. the reservation node starts a heartbeat on the property and payment nodes")
        det = res.enable_fault_detection(interval=0.2, timeout=0.3, dead_after=3)
        time.sleep(0.5)
        print("  detector:", det.statuses())

        banner("2. the payment node is stopped (crash)")
        port = pay.port
        pay.stop()
        t0 = time.monotonic()
        det.wait_for("payment", "DEAD", 10)
        print(f"  declared DEAD after {time.monotonic() - t0:.2f}s of missed heartbeats")
        with RPCClient("client", "127.0.0.1", res.port) as c:
            st = c.call("reservation.status")
            print("  reservation.status ->", {k: st[k] for k in ("dependencies", "failures")})
            for f in c.call("reservation.faults"):
                print(f"  reservation.faults: lc={f['lc']:<4} {f['node']} {f['old']} -> {f['new']} (missed {f['missed']})")
            print("  book_paid          ->", c.call("reservation.book_paid", property_id=101)["status"])
        time.sleep(0.3)
        print("  announced on the broker:", [(e["event"]["node"], e["event"]["new"]) for e in watcher.received])

        banner("3. the payment node restarts: detected again, bookings work")
        pay = PaymentNode(port=port).start()
        nodes.append(pay)
        det.wait_for("payment", "ALIVE", 10)
        print("  detector:", det.statuses())
        with RPCClient("client", "127.0.0.1", res.port, timeout=15) as c:
            print("  book_paid          ->", c.call("reservation.book_paid", property_id=101)["status"])
    finally:
        watcher.close()
        for n in nodes:
            n.stop()


if __name__ == "__main__":
    main()
