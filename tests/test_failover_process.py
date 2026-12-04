"""The failure scenario with real processes (UNG-153): SIGKILL the primary during a booking.

Runs failover_test.py: three property replica processes, the primary kills itself with SIGKILL
after replicating a hold and before replying, the reservation node fails over, retries the hold
on the promoted backup and the booking still commits exactly once.
"""
import json
import tempfile
import unittest
from pathlib import Path

from src.communication.failover_test import run_failover_test


class RealFailover(unittest.TestCase):
    def test_kill_primary_mid_booking_fail_over_and_rejoin(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "capture"
            result = run_failover_test(output)
            self.assertEqual(result["status"], "passed")
            self.assertEqual(result["primary_returncode"], -9, "the injected failure must really be SIGKILL")
            self.assertEqual((result["old_primary"], result["new_primary"]), ("property-P1", "property-P3"))
            self.assertEqual(len({(r["seq"], r["digest"]) for r in result["replicas"].values()}), 1)
            self.assertEqual([p["status"] for p in result["payments"]], ["charged", "charged"])

            events = [json.loads(line) for line in (output / "ordered.jsonl").read_text().splitlines()]
            keys = [(e["lc"], e["node"]) for e in events]
            self.assertEqual(keys, sorted(keys))
            self.assertEqual(len(keys), len(set(keys)))
            actions = [(e["node"], e.get("replication", {}).get("action") or e.get("failover", {}).get("action"))
                       for e in events]
            crash = actions.index(("property-P1", "crash"))
            promote = actions.index(("property-P3", "promote"))
            retried = actions.index(("reservation-rpc", "retry-ok"))
            self.assertLess(crash, promote)
            self.assertLess(promote, retried)
            self.assertIn(("property-P3", "join"), actions[retried:])           # P1 came back as a backup


if __name__ == "__main__":
    unittest.main()
