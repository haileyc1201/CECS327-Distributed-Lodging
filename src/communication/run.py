"""Launch one node of the communication demo.

    python -m src.communication.run property [--ring 6301,6302,...]
    python -m src.communication.run reservation [--ring 6301,6302,...]
    python -m src.communication.run reservation-node reservation-A [--ring 6301,6302,...]
    python -m src.communication.run payment
    python -m src.communication.run property-replica property-P1 --primary   # replicated property data
    python -m src.communication.run property-replica property-P2
    python -m src.communication.run property-replica property-P3
    python -m src.communication.run reservation-replicated                   # books through the replicas
    python -m src.communication.run broker
    python -m src.communication.run coordinator
    python -m src.communication.run subscriber notification-service
    python -m src.communication.run replica replica-1 6101
    python -m src.communication.run ring ring-A 6301            # first ring peer
    python -m src.communication.run ring ring-B 6302 6301       # joins via the peer on 6301

``property --ring`` and ``reservation --ring`` store their records in the ring overlay
(the listed ports are bootstrap peers) instead of in memory.

``property-replica NAME`` starts one of the primary-backup property replicas (replication.py, ports in
REPLICA_PORTS: 6041..6043). Exactly one is started with ``--primary``. A replica started without it asks
the others who the primary is and joins as a backup, which is also how a crashed replica comes back.
Optional: ``--port N --peers NAME=PORT,...`` for other ports, ``--fault-injection`` for failover_test.py.
``reservation-replicated`` is the reservation node with its property calls going through the replicas,
with failover and retry when the primary dies.

``reservation-node NAME`` starts one member of the reservation cluster (names, ranks and ports are
RESERVATION_NODES in services.py: reservation-A/B/C). Start all three: they elect a leader (Bully, highest
rank wins), and bookings sent to any of them are serialised across the cluster by Ricart-Agrawala.
"""
from __future__ import annotations

import sys
import time

from .broker import Broker, Subscriber
from .group import GroupCoordinator, GroupMember
from .msglog import MessageLogger
from .ring import RingClient, RingNode
from .payment import PaymentNode
from .services import (BOOKING_TOPIC, PORTS, REPLICA_GROUP, RESERVATION_NODES, SUBSCRIBERS, PropertyNode,
                       ReservationNode, cluster_peers, replica_handler)


def _forever(server):
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        server.stop()


def _ring_client(name: str, argv: list[str]) -> RingClient | None:
    """Build a RingClient from ``--ring p1,p2,...`` if present."""
    if len(argv) > 2 and argv[1] == "--ring":
        return RingClient(name, [("127.0.0.1", int(p)) for p in argv[2].split(",")])
    return None


def _replica(argv: list[str]):
    import argparse

    from .replication import BACKUP, PRIMARY, REPLICA_PORTS, PropertyReplica
    parser = argparse.ArgumentParser(prog="run property-replica")
    parser.add_argument("name")
    parser.add_argument("--primary", action="store_true")
    parser.add_argument("--port", type=int)
    parser.add_argument("--peers", help="NAME=PORT,... (default: REPLICA_PORTS)")
    parser.add_argument("--fault-injection", action="store_true")
    args = parser.parse_args(argv)
    ports = dict(REPLICA_PORTS)
    if args.peers:
        ports = {n: int(p) for n, p in (item.split("=") for item in args.peers.split(","))}
    peers = {n: ("127.0.0.1", p) for n, p in ports.items()}
    node = PropertyReplica(args.name, port=args.port or ports[args.name], role=PRIMARY if args.primary else BACKUP,
                           peers=peers, crash_mode="process", fault_injection=args.fault_injection,
                           resume_clock=True)
    node.start()
    if not args.primary:
        node.rejoin(attempts=3)                     # fresh start or restart: catch up from the primary if one is up
    return node


def main(argv: list[str]) -> None:
    role = argv[0] if argv else ""
    if role == "property":
        _forever(PropertyNode(ring=_ring_client("property-rpc", argv)))
    elif role == "payment":
        _forever(PaymentNode(port=PORTS["payment"]))
    elif role == "reservation":
        node = ReservationNode(ring=_ring_client("reservation-rpc", argv))
        node.enable_fault_detection()               # heartbeat on the property and payment nodes
        _forever(node)
    elif role == "reservation-node":
        name = argv[1]
        cfg = RESERVATION_NODES[name]
        node = ReservationNode(port=cfg["rpc"], name=name, node_id=cfg["id"], coord_port=cfg["coord"],
                               cluster=cluster_peers(), ring=_ring_client(name, argv[1:]))
        node.enable_fault_detection()
        _forever(node)
    elif role == "property-replica":
        node = _replica(argv[1:])
        try:
            while not node._stop.is_set():
                time.sleep(0.5)
        except KeyboardInterrupt:
            node.stop()
    elif role == "reservation-replicated":
        from .replication import default_replicas
        node = ReservationNode(property_replicas=default_replicas())
        node.enable_fault_detection()               # a DEAD primary triggers the failover right away
        _forever(node)
    elif role == "broker":
        _forever(Broker(port=PORTS["broker"]))
    elif role == "coordinator":
        _forever(GroupCoordinator(port=PORTS["coordinator"]))
    elif role == "subscriber":
        name = argv[1]
        log = MessageLogger(name)
        template = SUBSCRIBERS.get(name, "received {reservation_id}")
        sub = Subscriber(name, "127.0.0.1", PORTS["broker"], [BOOKING_TOPIC],
                         handler=lambda p: log.info(template.format(**p["event"])))
        sub.start()
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            sub.close()
    elif role == "replica":
        name, port = argv[1], int(argv[2])
        member = GroupMember(name, REPLICA_GROUP, "127.0.0.1", PORTS["coordinator"], port=port,
                             on_message=lambda m, msg: (replica_handler(m, msg),
                                                        m.logger.info(f"replica state now {m.state}")))
        member.start()
        member.join()
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            member.leave()
            member.stop()
    elif role == "ring":
        name, port = argv[1], int(argv[2])
        node = RingNode(name, port=port).start()
        if len(argv) > 3:
            node.join("127.0.0.1", int(argv[3]))
        try:
            while not node._stop.is_set():          # stops after a ring.leave request
                time.sleep(1)
                node.stabilize()                    # heartbeat: ping successor, repair if it crashed
        except KeyboardInterrupt:
            node.leave()
            node.stop()
    else:
        print(__doc__)
        sys.exit(2)


if __name__ == "__main__":
    main(sys.argv[1:])
