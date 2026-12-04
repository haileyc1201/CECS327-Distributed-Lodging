# Milestone 5: Consistency strategy and failover

This is my part of Milestone 5, the consistency strategy (UNG-131, with UNG-142, UNG-143 and UNG-144) and the fault recovery or failover (UNG-134, with UNG-151, UNG-152 and UNG-153). It builds on Josiah's booking saga (`transaction.py`) and his heartbeat fault detector (`fault_detector.py`), I did not change how those work, the reservation node just sends its property calls through the replicas now when they are configured.

Code: `src/communication/replication.py`, `src/communication/failover_test.py`, small hooks in `services.py` and `run.py`. Tests: `tests/test_replication.py` and `tests/test_failover_process.py`.

## What is replicated

The property data is the thing that actually decides if a room gets sold twice, so that is what we keep on more than one node. Every property record with its `available` flag and the `held_by` transaction id from the saga lives on three `PropertyReplica` nodes, property-P1, property-P2 and property-P3. One of them is the primary, the other two are backups. The reservation records and the payments are not replicated in this version (see limitations at the end).

## Why primary-backup (UNG-142)

The assignment lets us pick primary-backup, active replication, quorum or eventual consistency. I went with primary-backup with synchronous replication, because a booking needs strong consistency and not just "the replicas agree at some point". If we used eventual consistency two reservation nodes could both see room 101 as free on different replicas and both sell it, and then we would need some merge rule that refunds one of the guests after the fact, which is pretty much the problem the whole system is supposed to avoid. Quorum reads and writes would also work, but with three nodes on localhost and no network partitions it adds version voting on every read for not much gain. Active replication would mean every replica runs every request in the same total order, we do have ordering from Milestone 4 but the property writes are tiny, so sending the result of a write is simpler than making every replica execute it.

Primary-backup fits our system better since there already is one natural writer per room and all writes go through one lock on the primary. That gives every write one position in a single order (`seq`), and the backups apply exactly that order. Also the saga already made every property write idempotent (hold and release are keyed by the transaction id), which is what makes retrying after a failover safe, so the strategy and the transaction fit together without changing Josiah's code.

## How it works (UNG-143)

The primary is the only replica that accepts `property.hold`, `property.release` and `property.set_available`. A backup answers a write with error 421 and the name of the primary it knows. When the primary gets a write it applies it, gives it the next sequence number and pushes it to every backup with `replica.apply`, and it only replies to the client after the backups answered. So when a client got an answer, every live replica already has the write, and a read from any replica returns it.

The backups apply updates strictly in order. A duplicate (same or lower `seq`) is ignored, and a gap is refused with 412, then the primary sends that backup a full snapshot with `replica.install`. A backup that does not answer a push is dropped from the primary's view, since one crashed backup should not block every booking. When it comes back it calls `replica.join` on the primary and gets a snapshot, and from then on it gets every write again.

Every promotion starts a new epoch. A replica refuses anything from an older epoch with 409, so if the old primary comes back (or it was only slow and never really dead), its next push gets refused and it steps down to backup instead of overwriting the new primary. This is the part that keeps us out of a split brain, at least in the crash model we are using.

`replica.status` shows role, epoch, seq, the backups in the view and a digest of the data. Two replicas have the same digest exactly when they hold the same data, which is what the tests and the demo compare.

## Failover and retry (UNG-151, UNG-152)

Failover is done by the client side, a `PropertyReplicaSet` inside the reservation node. If a call to the primary fails because the connection was refused, closed or timed out, the replica set asks every replica for its status. If some replica is already primary in the highest epoch it just switches to it (another reservation node may have failed over first). Otherwise it promotes the live backup with the highest `seq`, ties go to the higher name so two clients end up picking the same node, with epoch plus one. The new primary then pushes its data to every peer it can reach.

The fault detector from Josiah is connected to this as well. When it declares the property node DEAD the reservation node fails over right away in the background and then watches the new primary, so `book_paid` does not answer "unavailable" anymore when the property data still has a live replica.

The in-flight part is the interesting one. When the hold fails with a closed connection we do not know if it happened, the primary may have replicated it and then died before the reply. The replica set retries the same call on the new primary, and that is safe because the writes are idempotent. If the hold reached the backups the retry sees `held_by` is already our transaction and does nothing, if it did not reach them the retry applies it now. Either way the room ends up held exactly once by that transaction and the saga just keeps going, charges the card once and confirms. Compensations like `property.release` go through the same path, so a declined card after a failover still frees the room on the new primary.

## Failure scenario (UNG-153)

`python3 -m src.communication.failover_test --output logs/milestone5-failover` runs it with real processes. The three replicas are separate OS processes, the driver process runs the payment node and the reservation node.

1. Booking 1 for room 103 commits normally and all three replicas report the same seq and digest.
2. The driver arms a crash on P1, after it replicated the next hold it kills itself with SIGKILL before it answers. This is the worst case for the client since the hold happened but the answer is lost.
3. Booking 2 for room 101 is sent. P1 replicates the hold and dies with exit code -9, the reservation node gets a closed connection, promotes P3 (epoch 1) and retries the hold there.
4. The retry is a no-op on P3, the booking commits, P2 and P3 agree and there are exactly two charged payments, so no double charge.
5. P1 is started again without `--primary`. It asks the others who is primary, joins P3 as a backup and installs its data, after that all three replicas agree again.

The output of one real run is in `samples/failover/` (`run-output.txt`, `summary.json`, the merged `ordered.jsonl` and `key-events.txt` which only lists the replication and failover lines). The restarted P1 continues its Lamport clock from its own log file, so the merged log never has the same `(lc, node)` twice.

## Tests (UNG-144 and the failover tests)

`tests/test_replication.py` has 17 tests on real sockets inside one process, a crash there closes the node's listening socket and all its open connections without answering, which looks the same to a client as a killed process.

- Consistency: a write is on every backup before the reply, all replicas apply the same writes in the same order, a backup refuses client writes and names the primary, duplicates are ignored and a gap is refused, a lagging backup is repaired with a snapshot, five concurrent holds on one room give one winner on every replica, a crashed backup is dropped and catches up after it rejoins, and an old primary steps down when a newer epoch exists.
- Failover: the most up to date backup is promoted, two clients agree on the same new primary, the old primary comes back as a backup, and the error when no replica is left.
- Bookings: a booking after the primary crashed, a declined card whose release goes to the new primary, the fault detector triggering the failover, and both in-flight cases, the primary dying after it replicated the hold (retry is a no-op) and dying before any backup had it (retry applies it).

`tests/test_failover_process.py` runs the SIGKILL scenario above and checks the merged log, crash before promote before the successful retry, and P1 joining again at the end.

Run everything from the repository root with `python3 -m unittest discover -s tests -t . -v`. On my run all 100 tests passed, the output is in `test-results.txt`.

## Running it by hand

```bash
python3 -m src.communication.run payment
python3 -m src.communication.run property-replica property-P1 --primary
python3 -m src.communication.run property-replica property-P2
python3 -m src.communication.run property-replica property-P3
python3 -m src.communication.run reservation-replicated
```

The replicas use ports 6041 to 6043 and the reservation node is on 6002 like before. Kill the P1 terminal, then send a `reservation.book_paid` to 6002 and it will fail over to P3. Starting P1 again (without `--primary`) brings it back as a backup.

## Limitations

- This is a crash model on localhost. We do not handle real network partitions, a primary that is cut off but still running could accept a write that is later lost when it steps down, the epoch check only catches it on its next push.
- A backup that times out is dropped from the view, so during that time a write is only on the remaining replicas. If every backup is gone the primary keeps going alone, which is availability over safety on purpose.
- Failover is decided by the clients and not by a separate membership service, the deterministic choice (highest seq, then name) is what keeps two clients from promoting different replicas.
- Only the property data is replicated. The reservation records and the payment node are still single nodes, the saga protects against them failing but they do not fail over.
- Everything is in memory, a replica that restarts gets its data from the primary and not from disk, so if all three die at once the bookings are gone.
