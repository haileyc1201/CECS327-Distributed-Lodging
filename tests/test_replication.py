"""Primary-backup replication of the property data, consistency and failover (UNG-142..144, UNG-151..153).

Everything runs on real sockets inside the test process. A crash is simulated with
``PropertyReplica.crash()``: the listening socket and every open connection are closed and
the request that triggered it never gets an answer, which is what a client sees from a
killed process. The SIGKILL version with separate processes is in test_failover_process.py.
"""
import os
import tempfile
import threading
import unittest

_tmp = tempfile.mkdtemp()
os.environ["COMM_QUIET"] = "1"
os.environ["COMM_LOG_FILE"] = os.path.join(_tmp, "messages.jsonl")

from src.communication.payment import PaymentNode  # noqa: E402
from src.communication.replication import (BACKUP, NOT_PRIMARY, PRIMARY, SEQ_GAP, STALE_EPOCH,  # noqa: E402
                                           PropertyReplica, PropertyReplicaSet)
from src.communication.rpc import RPCClient, RPCError  # noqa: E402
from src.communication.services import ReservationNode  # noqa: E402

NAMES = ("property-P1", "property-P2", "property-P3")


def free_ports(n):
    import socket
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


class ReplicaCase(unittest.TestCase):
    """Three replicas, P1 starts as primary."""

    crash_at = None

    def setUp(self):
        self.addrs = {n: ("127.0.0.1", p) for n, p in zip(NAMES, free_ports(3))}
        self.r = {}
        for i, name in enumerate(NAMES):
            self.r[name] = self.start_replica(name, PRIMARY if i == 0 else BACKUP,
                                              crash_at=self.crash_at if i == 0 else None)
        self.extra = []

    def start_replica(self, name, role=BACKUP, crash_at=None):
        node = PropertyReplica(name, port=self.addrs[name][1], role=role, peers=self.addrs,
                               push_timeout=0.5, crash_at=crash_at).start()
        return node

    def tearDown(self):
        for n in list(self.r.values()) + self.extra:
            n.stop()

    def call(self, name, method, **params):
        addr = self.addrs[name]
        with RPCClient("test", addr[0], addr[1], timeout=5) as c:
            return c.call(method, **params)

    def statuses(self, names=NAMES):
        return {n: self.call(n, "replica.status") for n in names}

    def assertConsistent(self, names=NAMES):
        st = self.statuses(names)
        self.assertEqual(len({(s["seq"], s["digest"]) for s in st.values()}), 1, st)
        return st


class Consistency(ReplicaCase):
    """UNG-144: replica consistency under primary-backup with synchronous replication."""

    def test_write_reaches_every_backup_before_the_reply(self):
        self.call("property-P1", "property.hold", property_id=101, txn_id="T-1")
        # no waiting: the reply only came after both backups applied the write
        for name in NAMES:
            p = self.call(name, "property.get", property_id=101)
            self.assertEqual((p["available"], p["held_by"]), (False, "T-1"), name)
        st = self.assertConsistent()
        self.assertEqual(st["property-P1"]["seq"], 1)
        self.assertEqual(st["property-P1"]["backups"], ["property-P2", "property-P3"])

    def test_every_replica_applies_the_same_writes_in_the_same_order(self):
        self.call("property-P1", "property.hold", property_id=101, txn_id="T-1")
        self.call("property-P1", "property.release", property_id=101, txn_id="T-1")
        self.call("property-P1", "property.hold", property_id=101, txn_id="T-2")
        self.call("property-P1", "property.set_available", property_id=103, available=False)
        st = self.assertConsistent()
        self.assertEqual(st["property-P2"]["seq"], 4)
        self.assertEqual(self.call("property-P3", "property.get", property_id=101)["held_by"], "T-2")

    def test_backup_refuses_client_writes_and_names_the_primary(self):
        with self.assertRaises(RPCError) as cm:
            self.call("property-P2", "property.hold", property_id=101, txn_id="T-1")
        self.assertEqual((cm.exception.code, cm.exception.data["primary"]), (NOT_PRIMARY, None))
        self.call("property-P1", "property.hold", property_id=103, txn_id="T-0")   # backups learn the primary
        with self.assertRaises(RPCError) as cm:
            self.call("property-P2", "property.hold", property_id=101, txn_id="T-1")
        self.assertEqual(cm.exception.data["primary"], "property-P1")
        self.assertTrue(self.call("property-P2", "property.get", property_id=101)["available"])
        self.assertConsistent()

    def test_duplicate_is_ignored_and_a_gap_is_refused(self):
        self.call("property-P1", "property.hold", property_id=101, txn_id="T-1")
        prop = self.call("property-P1", "property.get", property_id=101)
        dup = self.call("property-P2", "replica.apply", epoch=0, seq=1, prop=prop, primary="property-P1")
        self.assertEqual(dup, {"applied": False, "seq": 1})
        with self.assertRaises(RPCError) as cm:
            self.call("property-P2", "replica.apply", epoch=0, seq=5, prop=prop, primary="property-P1")
        self.assertEqual(cm.exception.code, SEQ_GAP)
        self.assertConsistent()

    def test_lagging_backup_is_repaired_with_a_snapshot(self):
        self.r["property-P3"].seq = 0                 # pretend P3 missed updates 1..n
        self.call("property-P1", "property.hold", property_id=101, txn_id="T-1")
        self.r["property-P3"].seq, self.r["property-P3"]._props[101]["available"] = 0, True
        self.call("property-P1", "property.set_available", property_id=103, available=False)
        self.assertConsistent()                       # gap -> 412 -> replica.install

    def test_concurrent_holds_one_winner_on_every_replica(self):
        results, barrier = [], threading.Barrier(5)

        def work(i):
            barrier.wait()
            try:
                self.call("property-P1", "property.hold", property_id=101, txn_id=f"T-{i}")
                results.append(f"T-{i}")
            except RPCError as e:
                results.append(e.code)

        ts = [threading.Thread(target=work, args=(i,)) for i in range(5)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        winners = [r for r in results if isinstance(r, str)]
        self.assertEqual((len(winners), sorted(r for r in results if r not in winners)), (1, [409] * 4))
        for name in NAMES:
            self.assertEqual(self.call(name, "property.get", property_id=101)["held_by"], winners[0])
        self.assertConsistent()

    def test_crashed_backup_is_dropped_and_catches_up_when_it_rejoins(self):
        self.r["property-P3"].crash()
        self.call("property-P1", "property.hold", property_id=101, txn_id="T-1")      # not blocked by P3
        self.assertEqual(self.call("property-P1", "replica.status")["backups"], ["property-P2"])
        self.r["property-P3"] = self.start_replica("property-P3")
        self.assertEqual(self.r["property-P3"].seq, 0)
        self.assertTrue(self.r["property-P3"].rejoin())
        self.assertEqual(self.call("property-P1", "replica.status")["backups"], ["property-P2", "property-P3"])
        self.call("property-P1", "property.set_available", property_id=103, available=False)
        self.assertConsistent()

    def test_old_primary_steps_down_when_a_newer_epoch_exists(self):
        """Split brain guard: P2 is promoted while P1 is still running (P1 was only slow)."""
        self.call("property-P1", "property.hold", property_id=101, txn_id="T-1")
        self.call("property-P2", "replica.promote", epoch=1)
        with self.assertRaises(RPCError) as cm:                 # P1's push is refused with 409
            self.call("property-P1", "property.hold", property_id=103, txn_id="T-2")
        self.assertEqual((cm.exception.code, cm.exception.data["primary"]), (NOT_PRIMARY, "property-P2"))
        self.assertEqual(self.call("property-P1", "replica.status")["role"], BACKUP)
        with self.assertRaises(RPCError) as cm:
            self.call("property-P3", "replica.apply", epoch=0, seq=9, prop={"id": 101, "available": True},
                      primary="property-P1")
        self.assertEqual(cm.exception.code, STALE_EPOCH)
        self.assertTrue(self.r["property-P1"].rejoin())
        self.assertConsistent()
        self.assertTrue(self.call("property-P2", "property.get", property_id=103)["available"])


class Failover(ReplicaCase):
    """UNG-151 / UNG-153: the primary crashes, a backup takes over, nothing that was acknowledged is lost."""

    def test_replica_set_promotes_the_most_up_to_date_backup(self):
        rs = PropertyReplicaSet("client", self.addrs, timeout=1)
        rs.call("property.hold", property_id=101, txn_id="T-1")
        self.r["property-P1"].crash()
        rs.call("property.hold", property_id=103, txn_id="T-2")        # fails, fails over, retried
        self.assertEqual((rs.primary, rs.epoch), ("property-P3", 1))    # equal seq: highest name wins
        st = self.assertConsistent(("property-P2", "property-P3"))
        self.assertEqual((st["property-P3"]["role"], st["property-P2"]["primary"]), (PRIMARY, "property-P3"))
        self.assertEqual(self.call("property-P2", "property.get", property_id=101)["held_by"], "T-1")   # kept
        self.assertEqual(rs.failovers[-1]["action"], "promoted")

    def test_two_clients_agree_on_the_new_primary(self):
        a = PropertyReplicaSet("client-a", self.addrs, timeout=1)
        b = PropertyReplicaSet("client-b", self.addrs, timeout=1)
        self.r["property-P1"].crash()
        a.call("property.hold", property_id=101, txn_id="T-a")
        with self.assertRaises(RPCError) as cm:                        # b fails over to the same node
            b.call("property.hold", property_id=101, txn_id="T-b")
        self.assertEqual(cm.exception.code, 409)
        self.assertEqual(a.primary, b.primary)
        self.assertEqual(self.call("property-P2", "replica.status")["epoch"], 1)

    def test_restarted_old_primary_comes_back_as_a_backup(self):
        rs = PropertyReplicaSet("client", self.addrs, timeout=1)
        self.r["property-P1"].crash()
        rs.call("property.hold", property_id=101, txn_id="T-1")
        self.r["property-P1"] = self.start_replica("property-P1")
        self.assertTrue(self.r["property-P1"].rejoin())
        st = self.assertConsistent()
        self.assertEqual((st["property-P1"]["role"], st["property-P1"]["primary"]), (BACKUP, rs.primary))
        rs.call("property.release", property_id=101, txn_id="T-1")
        self.assertConsistent()

    def test_no_replica_left(self):
        rs = PropertyReplicaSet("client", self.addrs, timeout=0.5)
        for n in self.r.values():
            n.crash()
        with self.assertRaises(OSError):
            rs.call("property.get", property_id=101)


class BookingCase(ReplicaCase):
    def setUp(self):
        super().setUp()
        self.pay = PaymentNode(port=0).start()
        self.res = ReservationNode(port=0, payment_addr=("127.0.0.1", self.pay.port), property_replicas=self.addrs,
                                   broker_addr=("127.0.0.1", 1), coordinator_addr=("127.0.0.1", 1)).start()
        self.extra += [self.res, self.pay]

    def book(self, pid=101, card="4242"):
        with RPCClient("guest", "127.0.0.1", self.res.port, timeout=20) as c:
            return c.call("reservation.book_paid", property_id=pid, guest_name="Ann", nights=2, card_last4=card)


class BookingFailover(BookingCase):
    def test_booking_after_the_primary_crashed(self):
        self.assertEqual(self.book(pid=103)["status"], "accepted")
        self.r["property-P1"].crash()
        r = self.book(pid=101)
        self.assertEqual(r["status"], "accepted")
        self.assertEqual(self.res.status()["property_primary"], "property-P3")
        st = self.assertConsistent(("property-P2", "property-P3"))
        self.assertEqual(st["property-P2"]["seq"], 2)
        self.assertEqual(self.call("property-P2", "property.get", property_id=101)["held_by"], r["txn_id"])

    def test_declined_card_release_goes_to_the_new_primary(self):
        self.r["property-P1"].crash()
        r = self.book(card="0000")
        self.assertEqual((r["status"], r["compensated"]), ("aborted", ["hold-property"]))
        for name in ("property-P2", "property-P3"):
            p = self.call(name, "property.get", property_id=101)
            self.assertTrue(p["available"])
            self.assertNotIn("held_by", p)

    def test_fault_detector_triggers_the_failover(self):
        det = self.res.enable_fault_detection(interval=0.05, timeout=0.2, dead_after=2)
        self.r["property-P1"].crash()
        self.assertTrue(det.wait_for("property", "DEAD", 5))
        for _ in range(100):
            if self.res.status()["property_primary"] != "property-P1":
                break
            threading.Event().wait(0.05)
        self.assertEqual(self.res.status()["property_primary"], "property-P3")
        self.assertEqual(self.res.property_addr, self.addrs["property-P3"])
        self.assertEqual(det.statuses()["property"], "ALIVE")           # now watching the new primary
        self.assertEqual(self.book()["status"], "accepted")             # not "unavailable"
        self.assertTrue(any(f["node"] == "property" and f["new"] == "DEAD" for f in self.res.faults()))


class InFlightCrashAfterReplicate(BookingCase):
    """UNG-152: P1 replicates the hold, then dies before it answers. The retry must not hold twice."""

    crash_at = ("before-reply", "property.hold")

    def test_hold_is_retried_on_the_backup_and_is_a_noop(self):
        r = self.book()
        self.assertEqual(r["status"], "accepted")
        self.assertTrue(self.r["property-P1"].crashed)
        st = self.assertConsistent(("property-P2", "property-P3"))
        self.assertEqual(st["property-P3"]["seq"], 1)                    # the retry wrote nothing new
        self.assertEqual(self.call("property-P3", "property.get", property_id=101)["held_by"], r["txn_id"])
        self.assertEqual([p["status"] for p in self.pay.list_payments()], ["charged"])   # charged once
        self.assertEqual(len(self.res.list_reservations()), 1)


class InFlightCrashBeforeReplicate(BookingCase):
    """UNG-152: P1 applies the hold locally and dies before any backup has it. The retry applies it."""

    crash_at = ("before-replicate", "property.hold")

    def tearDown(self):
        self.r.pop("property-P1")                   # stuck inside its injected crash, already stopped
        super().tearDown()

    def test_hold_is_retried_and_applied_on_the_new_primary(self):
        r = self.book()
        self.assertEqual(r["status"], "accepted")
        st = self.assertConsistent(("property-P2", "property-P3"))
        self.assertEqual(st["property-P3"]["seq"], 1)                    # applied once, by the retry
        self.assertEqual(self.call("property-P2", "property.get", property_id=101)["held_by"], r["txn_id"])
        self.assertEqual(len(self.pay.list_payments()), 1)


if __name__ == "__main__":
    unittest.main()
