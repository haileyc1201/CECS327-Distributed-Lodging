"""Heartbeat failure detector."""
import json
import os
import tempfile
import time
import unittest

_tmp = tempfile.mkdtemp()
os.environ["COMM_QUIET"] = "1"
os.environ["COMM_LOG_FILE"] = os.path.join(_tmp, "messages.jsonl")

from src.communication.fault_detector import ALIVE, DEAD, SUSPECT, FaultDetector  # noqa: E402
from src.communication.broker import Broker, Subscriber  # noqa: E402
from src.communication.payment import PaymentNode  # noqa: E402
from src.communication.rpc import RPCClient, RPCServer  # noqa: E402
from src.communication.services import FAULT_TOPIC, PropertyNode, ReservationNode  # noqa: E402
from src.communication.transport import listen  # noqa: E402


def read_log() -> list[dict]:
    with open(os.environ["COMM_LOG_FILE"], encoding="utf-8") as fh:
        return [json.loads(line) for line in fh]


def wait_for(cond, timeout=8.0):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.05)
    return False


class Scripted(unittest.TestCase):
    def detector(self, **kw):
        self.up = True
        self.events = []
        d = FaultDetector("observer", probe=lambda addr, t: self.up,
                            on_change=lambda n, o, new: self.events.append((n, o, new)), **kw)
        d.watch("x", ("127.0.0.1", 1))
        return d

    def test_missed_heartbeats_escalate_and_one_answer_recovers(self):
        d = self.detector(suspect_after=1, dead_after=3)
        self.assertEqual(d.check_once()["x"], ALIVE)
        self.up = False
        self.assertEqual(d.check_once()["x"], SUSPECT)
        self.assertEqual(d.check_once()["x"], SUSPECT)
        self.assertEqual(d.check_once()["x"], DEAD)
        self.assertFalse(d.is_alive("x"))
        self.up = True
        self.assertEqual(d.check_once()["x"], ALIVE)
        self.assertEqual(self.events, [("x", ALIVE, SUSPECT), ("x", SUSPECT, DEAD), ("x", DEAD, ALIVE)])

    def test_suspect_threshold_and_reset_of_the_miss_counter(self):
        d = self.detector(suspect_after=2, dead_after=3)
        self.up = False
        self.assertEqual(d.check_once()["x"], ALIVE)           # one miss is tolerated
        self.up = True
        d.check_once()                                         # answered: counter back to 0
        self.up = False
        d.check_once()
        d.check_once()
        self.assertEqual(d.status("x"), SUSPECT)

    def test_bad_thresholds_rejected(self):
        with self.assertRaises(ValueError):
            FaultDetector("o", suspect_after=3, dead_after=2)


class RealNodes(unittest.TestCase):
    def test_crash_and_restart_of_an_rpc_server(self):
        srv = RPCServer("watched", port=0).start()
        port = srv.port
        d = FaultDetector("observer", interval=0.05, timeout=0.2, dead_after=2)
        d.watch("watched", ("127.0.0.1", port))
        d.start()
        try:
            self.assertEqual(d.check_once()["watched"], ALIVE)
            srv.stop()
            self.assertTrue(d.wait_for("watched", DEAD, 5))
            srv = RPCServer("watched", port=port).start()
            self.assertTrue(d.wait_for("watched", ALIVE, 5))
        finally:
            d.stop()
            srv.stop()

    def test_hung_node_is_detected_by_timeout(self):
        hung = listen("127.0.0.1", 0)                          # accepts connections in the kernel, never answers
        d = FaultDetector("observer", timeout=0.2, dead_after=2)
        d.watch("hung", hung.getsockname())
        try:
            d.check_once()
            d.check_once()
            self.assertEqual(d.status("hung"), DEAD)
        finally:
            hung.close()

    def test_unwatch(self):
        d = FaultDetector("observer", probe=lambda a, t: False)
        d.watch("x", ("127.0.0.1", 1))
        d.unwatch("x")
        self.assertEqual(d.check_once(), {})


class Surfacing(unittest.TestCase):
    """Stop a node, confirm the failure is detected, logged, and surfaced to clients."""

    def setUp(self):
        self.prop, self.pay, self.broker = PropertyNode(port=0).start(), PaymentNode(port=0).start(), Broker(port=0).start()
        self.watcher = Subscriber("fault-watcher", "127.0.0.1", self.broker.port, [FAULT_TOPIC]).start()
        self.res = ReservationNode(port=0, property_addr=("127.0.0.1", self.prop.port),
                                   payment_addr=("127.0.0.1", self.pay.port),
                                   broker_addr=("127.0.0.1", self.broker.port),
                                   coordinator_addr=("127.0.0.1", 1)).start()
        self.det = self.res.enable_fault_detection(interval=0.05, timeout=0.2, dead_after=3)

    def tearDown(self):
        self.watcher.close()
        for n in (self.res, self.broker, self.prop, self.pay):
            n.stop()

    def test_stopped_payment_node_is_detected_logged_and_surfaced(self):
        self.assertEqual(self.det.statuses(), {"property": "ALIVE", "payment": "ALIVE"})
        start = len(read_log())                                                   # other tests share the log file
        self.pay.stop()                                                           # the crash
        self.assertTrue(self.det.wait_for("payment", DEAD, 5))                    # 1. detected
        self.assertEqual(self.det.failures(), ["payment"])
        entries = read_log()[start:]
        logged = [e for e in entries if e["event"] == "INFO" and e["node"] == self.res.name
                  and e.get("fault", {}).get("node") == "payment" and e["fault"]["new"] == DEAD]
        self.assertEqual(len(logged), 1)                                          # 2. logged (with its lc)
        self.assertIn("FAULT", logged[0]["note"])
        with RPCClient("guest", "127.0.0.1", self.res.port) as c:                 # 3. surfaced over RPC ...
            self.assertEqual(c.call("reservation.status")["failures"], ["payment"])
            self.assertEqual([(f["node"], f["new"]) for f in c.call("reservation.faults")],
                             [("payment", SUSPECT), ("payment", DEAD)])
        self.assertTrue(wait_for(lambda: any(e["event"]["new"] == DEAD for e in self.watcher.received)))  # ... and pub-sub
        dead = next(e["event"] for e in self.watcher.received if e["event"]["new"] == DEAD)
        self.assertEqual((dead["node"], dead["observer"]), ("payment", self.res.name))

    def test_stopped_property_node_is_detected(self):
        self.prop.stop()
        self.assertTrue(self.det.wait_for("property", DEAD, 5))
        self.assertEqual(self.det.status("payment"), ALIVE)


class ClusterPeers(unittest.TestCase):
    def test_a_crashed_reservation_node_is_detected_by_its_peers(self):
        prop, pay = PropertyNode(port=0).start(), PaymentNode(port=0).start()
        nodes = [ReservationNode(port=0, property_addr=("127.0.0.1", prop.port), payment_addr=("127.0.0.1", pay.port),
                                 broker_addr=("127.0.0.1", 1), coordinator_addr=("127.0.0.1", 1),
                                 name=f"fd-reservation-{c}", node_id=i, election_monitor=None).start()
                 for i, c in enumerate("ABC", 1)]
        try:
            peers = [n.coord.me for n in nodes]
            for n in nodes:
                n.join_cluster(peers)
                n.enable_fault_detection(interval=0.05, timeout=0.3, dead_after=3)
            self.assertTrue(wait_for(lambda: all(n.detector.status("fd-reservation-C") == ALIVE for n in nodes[:2])))
            nodes[2].stop()
            for n in nodes[:2]:
                self.assertTrue(n.detector.wait_for("fd-reservation-C", DEAD, 8), n.name)
                self.assertEqual(n.status()["failures"], ["fd-reservation-C"])
            with RPCClient("guest", "127.0.0.1", nodes[0].port, timeout=15) as c:  # a dead peer does not block booking
                self.assertEqual(c.call("reservation.book_paid", property_id=103, nights=1)["status"], "accepted")
        finally:
            for n in [*nodes, prop, pay]:
                n.stop()


if __name__ == "__main__":
    unittest.main()
