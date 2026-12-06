"""Web frontend gateway (src/frontend/gateway.py) against real in-process nodes, plus the
replicated reservation.book path it relies on.

Three property replicas, a payment node, a broker, a group coordinator and a reservation node with
its property calls going through the replicas. The gateway runs on an ephemeral HTTP port and every
request goes over HTTP, so this is the same path the browser uses.
"""
import json
import threading
import unittest
import urllib.error
import urllib.request

from src.communication.broker import Broker
from src.communication.group import GroupCoordinator
from src.communication.payment import PaymentNode
from src.communication.replication import BACKUP, PRIMARY, PropertyReplica
from src.communication.rpc import RPCClient
from src.communication.services import ReservationNode
from src.frontend.gateway import Gateway, serve
from tests.test_replication import NAMES, free_ports


class FrontendCase(unittest.TestCase):
    def setUp(self):
        self.addrs = {n: ("127.0.0.1", p) for n, p in zip(NAMES, free_ports(3))}
        self.r = {n: PropertyReplica(n, port=self.addrs[n][1], role=PRIMARY if i == 0 else BACKUP,
                                     peers=self.addrs, push_timeout=0.5).start()
                  for i, n in enumerate(NAMES)}
        self.pay = PaymentNode(port=0).start()
        self.broker = Broker(port=0).start()
        self.coord = GroupCoordinator(port=0).start()
        self.res = ReservationNode(port=0, payment_addr=("127.0.0.1", self.pay.port), property_replicas=self.addrs,
                                   broker_addr=("127.0.0.1", self.broker.port),
                                   coordinator_addr=("127.0.0.1", self.coord.port)).start()
        gw = Gateway(self.addrs, reservation_addr=("127.0.0.1", self.res.port),
                     payment_addr=("127.0.0.1", self.pay.port))
        self.httpd = serve(0, gw=gw)
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()
        self.base = f"http://127.0.0.1:{self.httpd.server_address[1]}"

    def tearDown(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        for n in [self.res, self.pay, self.broker, self.coord, *self.r.values()]:
            n.stop()

    def http(self, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=20) as r:
                return r.status, json.loads(r.read())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read())


class GatewayTest(FrontendCase):
    def test_static_page_is_served(self):
        with urllib.request.urlopen(self.base + "/", timeout=5) as r:
            self.assertIn(b"Distributed Lodging", r.read())

    def test_list_and_check(self):
        code, props = self.http("/api/properties")
        self.assertEqual(code, 200)
        self.assertEqual({p["id"] for p in props}, {101, 102, 103})
        code, avail = self.http("/api/availability?id=101")
        self.assertEqual((code, avail["available"]), (200, True))
        self.assertEqual(self.http("/api/availability?id=999")[0], 404)

    def test_hold_and_release(self):
        code, h = self.http("/api/holds", {"property_id": 103})
        self.assertEqual(code, 200)
        self.assertEqual(h["property"]["held_by"], h["txn_id"])
        self.assertEqual(self.http("/api/holds", {"property_id": 103})[0], 409)       # already held
        code, rel = self.http("/api/holds/release", {"property_id": 103, "txn_id": h["txn_id"]})
        self.assertTrue(rel["released"])
        self.assertTrue(self.http("/api/availability?id=103")[1]["available"])

    def test_book_list_and_status(self):
        code, r = self.http("/api/bookings", {"property_id": 101, "guest_name": "Ann", "nights": 2})
        self.assertEqual((code, r["status"]), (200, "accepted"))
        self.assertEqual(r["payment"]["amount"], 300.0)
        code, rows = self.http("/api/bookings")
        self.assertEqual([x["reservation_id"] for x in rows], [r["reservation"]["reservation_id"]])
        declined = self.http("/api/bookings", {"property_id": 103, "card_last4": "0000"})[1]
        self.assertEqual((declined["status"], declined["compensated"]), ("aborted", ["hold-property"]))
        code, st = self.http("/api/status")
        self.assertEqual(code, 200)
        self.assertEqual([x["role"] for x in st["replicas"]], ["primary", "backup", "backup"])
        self.assertEqual(len({x["digest"] for x in st["replicas"]}), 1)
        self.assertEqual(st["reservation"]["property_primary"], "property-P1")

    def test_gateway_fails_over_with_the_replicas(self):
        self.r["property-P1"].crash()
        code, props = self.http("/api/properties")
        self.assertEqual(code, 200)
        r = self.http("/api/bookings", {"property_id": 101, "nights": 1})[1]
        self.assertEqual(r["status"], "accepted")
        st = self.http("/api/status")[1]
        self.assertEqual([x["role"] for x in st["replicas"]], ["down", "backup", "primary"])


class ReplicatedPlainBook(FrontendCase):
    def test_reservation_book_fails_over_too(self):
        """reservation.book (the Milestone 2 path) also goes through the replica set when it exists."""
        self.r["property-P1"].crash()
        with RPCClient("guest", "127.0.0.1", self.res.port, timeout=20) as c:
            r = c.call("reservation.book", property_id=101, guest_name="Ann", nights=2)
        self.assertEqual(r["status"], "accepted")
        self.assertEqual(self.res.status()["property_primary"], "property-P3")
        with RPCClient("guest", *self.addrs["property-P2"]) as c:
            self.assertFalse(c.call("property.get", property_id=101)["available"])


if __name__ == "__main__":
    unittest.main()
