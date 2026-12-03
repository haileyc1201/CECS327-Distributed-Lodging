"""Booking transaction (saga) + fault detection demo.

Run from the repository root:  python -m src.communication.transaction_demo
Every step, compensation and detector transition is also in logs/messages.jsonl
(INFO entries with a ``txn`` or ``fault`` field), stamped with the Lamport clock ``lc``.
"""
from __future__ import annotations

import os

os.environ.setdefault("COMM_QUIET", "1")  # messages still go to logs/messages.jsonl

from .broker import Broker  # noqa: E402
from .group import GroupCoordinator  # noqa: E402
from .payment import PaymentNode  # noqa: E402
from .rpc import RPCClient  # noqa: E402
from .services import PropertyNode, ReservationNode  # noqa: E402


def banner(text: str) -> None:
    print(f"\n=== {text} " + "=" * max(0, 60 - len(text)), flush=True)


def main() -> None:
    prop, pay = PropertyNode(port=0).start(), PaymentNode(port=0).start()
    broker, group = Broker(port=0).start(), GroupCoordinator(port=0).start()
    res = ReservationNode(port=0, property_addr=("127.0.0.1", prop.port), payment_addr=("127.0.0.1", pay.port),
                          broker_addr=("127.0.0.1", broker.port), coordinator_addr=("127.0.0.1", group.port)).start()
    nodes = [res, group, broker, prop, pay]

    def book(pid, card="4242", nights=2):
        with RPCClient("guest", "127.0.0.1", res.port, timeout=30) as c:
            return c.call("reservation.book_paid", property_id=pid, guest_name="Demo Guest",
                          nights=nights, card_last4=card)

    def summary(r):
        if r["status"] == "accepted":
            return f"accepted  txn={r['txn_id']} charged ${r['payment']['amount']:.2f}"
        if r["status"] == "aborted":
            return f"aborted   txn={r['txn_id']} at '{r['failed_step']}' ({r['reason']}); undone: {r['compensated']}"
        return f"{r['status']}  {r['message']}"

    def state(pid):
        p = prop.get(pid)
        charged = sum(x["status"] == "charged" for x in pay.list_payments())
        return f"property {pid} available={p['available']}; charged payments so far: {charged}"

    try:
        banner("1. commit: hold property -> charge payment -> confirm reservation")
        print(" ", summary(book(101)))
        print(" ", state(101))

        banner("2. rollback: the card is declined AFTER the property was held")
        print(" ", summary(book(103, card="0000")))
        print(" ", state(103), "<- the hold was released (compensation)")

        banner("3. rollback: the property is not available (nothing is charged)")
        print(" ", summary(book(102)))

        banner("4. fault detection: heartbeat on the payment and property nodes")
        det = res.enable_fault_detection(interval=0.2, timeout=0.3, dead_after=3)
        det.wait_for("payment", "ALIVE")
        print("  detector:", det.statuses())
        port = pay.port
        pay.stop()
        print("  payment node crashes ...")
        det.wait_for("payment", "SUSPECT", 5)
        print("  detector:", det.statuses())
        det.wait_for("payment", "DEAD", 5)
        print("  detector:", det.statuses())
        print("  booking while payment is DEAD ->", summary(book(103)))
        print(" ", state(103), "<- no transaction was even started")

        banner("5. the payment node restarts: detector sees it, bookings work again")
        pay = PaymentNode(port=port).start()
        nodes.append(pay)
        det.wait_for("payment", "ALIVE", 5)
        print("  detector:", det.statuses())
        print(" ", summary(book(103)))
        print("\n  reservations:", [(r["reservation_id"], r["property_id"], r["status"]) for r in res.list_reservations()])
    finally:
        for n in nodes:
            n.stop()


if __name__ == "__main__":
    main()
