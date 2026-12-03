"""Booking transaction (saga) and fault detection wired into ReservationNode."""
import os
import tempfile
import threading
import unittest

_tmp = tempfile.mkdtemp()
os.environ["COMM_QUIET"] = "1"
os.environ["COMM_LOG_FILE"] = os.path.join(_tmp, "messages.jsonl")

from src.communication.msglog import MessageLogger  # noqa: E402
from src.communication.payment import PaymentNode  # noqa: E402
from src.communication.rpc import RPCClient  # noqa: E402
from src.communication.services import PropertyNode, ReservationNode, load_properties  # noqa: E402
from src.communication.transaction import (ABORTED, COMMITTED, COMPENSATION_FAILED, Step,  # noqa: E402
                                           NotDelivered, Transaction, TransactionAborted)


class SagaUnit(unittest.TestCase):
    def txn(self):
        return Transaction(MessageLogger("txn-unit"), compensation_retries=2, retry_delay=0.01)

    def steps(self, trace, fail_at=None, exc=ValueError("boom"), bad_undo=()):
        def mk(name):
            def action(ctx):
                trace.append(f"do {name}")
                if name == fail_at:
                    raise exc

            def undo(ctx):
                trace.append(f"undo {name}")
                if name in bad_undo:
                    raise OSError("down")
            return Step(name, action, undo)
        return [mk(n) for n in ("a", "b", "c")]

    def test_commit_runs_every_step_in_order(self):
        trace, t = [], self.txn()
        ctx = t.run(self.steps(trace))
        self.assertEqual(trace, ["do a", "do b", "do c"])
        self.assertEqual((t.state, ctx["txn_id"]), (COMMITTED, t.txn_id))

    def test_failure_compensates_finished_steps_in_reverse(self):
        trace, t = [], self.txn()
        with self.assertRaises(TransactionAborted) as cm:
            t.run(self.steps(trace, fail_at="c"))
        self.assertEqual(trace, ["do a", "do b", "do c", "undo b", "undo a"])   # c failed definitely: not undone
        self.assertEqual((t.state, cm.exception.step, cm.exception.compensated), (ABORTED, "c", ["b", "a"]))

    def test_network_error_also_undoes_the_failed_step(self):
        trace, t = [], self.txn()
        with self.assertRaises(TransactionAborted):
            t.run(self.steps(trace, fail_at="b", exc=TimeoutError("no reply")))
        self.assertEqual(trace, ["do a", "do b", "undo b", "undo a"])           # b may have happened

    def test_refused_connection_is_a_definite_failure(self):
        trace, t = [], self.txn()
        with self.assertRaises(TransactionAborted):
            t.run(self.steps(trace, fail_at="b", exc=ConnectionRefusedError()))
        self.assertEqual(trace, ["do a", "do b", "undo a"])

    def test_not_delivered_is_a_definite_failure_even_if_it_was_a_timeout(self):
        trace, t = [], self.txn()
        with self.assertRaises(TransactionAborted) as cm:
            t.run(self.steps(trace, fail_at="b", exc=NotDelivered("connect timed out")))   # e.g. Windows
        self.assertEqual(trace, ["do a", "do b", "undo a"])
        self.assertEqual((t.state, cm.exception.stuck), (ABORTED, []))

    def test_compensation_is_retried_then_reported_stuck(self):
        trace, t = [], self.txn()
        with self.assertRaises(TransactionAborted) as cm:
            t.run(self.steps(trace, fail_at="c", bad_undo=("b",)))
        self.assertEqual(trace.count("undo b"), 2)                              # retried
        self.assertEqual(trace[-1], "undo a")                                   # the rest still undone
        self.assertEqual((t.state, cm.exception.stuck), (COMPENSATION_FAILED, ["b"]))
        self.assertEqual([j["event"] for j in t.journal][-1], "abort")


class BookingTransaction(unittest.TestCase):
    def setUp(self):
        self.prop = PropertyNode(port=0).start()
        self.pay = PaymentNode(port=0).start()
        self.res = ReservationNode(port=0, property_addr=("127.0.0.1", self.prop.port),
                                   payment_addr=("127.0.0.1", self.pay.port),
                                   broker_addr=("127.0.0.1", 1), coordinator_addr=("127.0.0.1", 1)).start()
        self.nodes = [self.res, self.pay, self.prop]

    def tearDown(self):
        for n in self.nodes:
            n.stop()

    def book(self, pid=101, card="4242", **kw):
        with RPCClient("guest", "127.0.0.1", self.res.port, timeout=15) as c:
            return c.call("reservation.book_paid", property_id=pid, guest_name="Ann", nights=2, card_last4=card, **kw)

    def prop_state(self, pid=101):
        return self.prop.get(pid)

    def test_commit(self):
        r = self.book()
        self.assertEqual(r["status"], "accepted")
        price = next(p["price"] for p in load_properties() if p["id"] == 101)
        self.assertEqual(r["payment"]["amount"], price * 2)                     # 2 nights
        self.assertFalse(self.prop_state()["available"])
        self.assertEqual([p["status"] for p in self.pay.list_payments()], ["charged"])
        self.assertEqual(self.res.get(r["reservation"]["reservation_id"])["txn_id"], r["txn_id"])

    def test_declined_card_rolls_back_the_hold(self):
        r = self.book(card="0000")
        self.assertEqual((r["status"], r["failed_step"], r["compensated"]), ("aborted", "charge-payment", ["hold-property"]))
        p = self.prop_state()
        self.assertTrue(p["available"])
        self.assertNotIn("held_by", p)
        self.assertEqual(self.pay.list_payments(), [])
        self.assertEqual(self.res.list_reservations(), [])

    def test_unavailable_property_never_reaches_payment(self):
        r = self.book(pid=102)
        self.assertEqual((r["status"], r["failed_step"]), ("aborted", "hold-property"))
        self.assertEqual(self.pay.list_payments(), [])

    def test_payment_node_down_releases_the_property(self):
        self.pay.stop()
        r = self.book()
        self.assertEqual((r["status"], r["failed_step"], r["state"]), ("aborted", "charge-payment", ABORTED))
        self.assertEqual(r["compensated"], ["hold-property"])
        self.assertTrue(self.prop_state()["available"])

    def test_partial_failure_after_payment_undoes_charge_and_hold(self):
        """Steps 1 and 2 succeed, step 3 (saving the reservation) fails: the customer must not stay charged."""
        def broken_save(res):
            raise OSError("reservation store unavailable")
        self.res._save = broken_save
        r = self.book()
        self.assertEqual((r["status"], r["failed_step"], r["state"]), ("aborted", "confirm-reservation", ABORTED))
        self.assertEqual(r["compensated"], ["confirm-reservation", "charge-payment", "hold-property"])   # reverse order
        self.assertEqual([p["status"] for p in self.pay.list_payments()], ["refunded"])
        self.assertTrue(self.prop_state()["available"])
        self.assertEqual(self.res.list_reservations(), [])
        self.assertEqual(self.book(card="0000")["failed_step"], "charge-payment")     # node still usable afterwards

    def test_concurrent_bookings_sell_the_property_once(self):
        results, barrier = [], threading.Barrier(4)

        def work(i):
            barrier.wait()
            results.append(self.book(card=f"{1000 + i}")["status"])

        ts = [threading.Thread(target=work, args=(i,)) for i in range(4)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        self.assertEqual(sorted(results), ["aborted"] * 3 + ["accepted"])
        self.assertEqual(len(self.pay.list_payments()), 1)

    def test_fault_detector_rejects_fast_and_recovers(self):
        det = self.res.enable_fault_detection(interval=0.05, timeout=0.2, dead_after=2)
        port = self.pay.port
        self.pay.stop()
        self.assertTrue(det.wait_for("payment", "DEAD", 5))
        r = self.book()
        self.assertEqual((r["status"], r["down"]), ("unavailable", ["payment"]))
        self.assertTrue(self.prop_state()["available"])                         # no transaction was started
        self.assertEqual(self.res.status()["dependencies"], {"property": "ALIVE", "payment": "DEAD"})
        self.pay = PaymentNode(port=port).start()
        self.nodes.append(self.pay)
        self.assertTrue(det.wait_for("payment", "ALIVE", 5))
        self.assertEqual(self.book()["status"], "accepted")


if __name__ == "__main__":
    unittest.main()
