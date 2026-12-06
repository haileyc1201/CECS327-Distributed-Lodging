# CECS 327 Distributed Lodging: Milestone 4, Coordination

CECS 327, Section 02, California State University, Long Beach

Team: Hailey Clark, Josiah Guzman, Cameron Hill, Wasik Islam, Andrew Trujillo, Tom Malter and Anthony Torres

We are building a distributed lodging reservation system, similar to Airbnb. This branch, `main`, holds the Python simulation. Every node runs as its own OS process and the nodes talk over TCP sockets.

## Milestone 5: Replicated property data and failover

The property data (availability and the saga's holds) is kept on three replicas with primary-backup and synchronous replication. The reservation node books through them, and when the primary crashes it promotes the most up to date backup and retries the call that was in flight. The design, the reasons for primary-backup, the tests and a real run are in [`docs/milestone-5/consistency-and-failover.md`](docs/milestone-5/consistency-and-failover.md).

```bash
python3 -m src.communication.failover_test --output logs/milestone5-failover   # SIGKILL the primary during a booking
python3 -m unittest tests.test_replication tests.test_failover_process -v
```

## Web frontend

A small web page on top of the Milestone 5 system. It is plain HTML and JavaScript served by a standard library HTTP gateway (`src/frontend/gateway.py`) that turns each button into a JSON-RPC call on the real nodes, so nothing on the page is mocked.

```bash
./run_frontend.sh              # or: python3 -m src.frontend
# open http://127.0.0.1:8080, Ctrl+C stops every node it started
```

This starts each node as its own process (the three property replicas, payment, broker with the three subscribers, the group coordinator with replica-1..3, and `reservation-replicated`), waits for their ports and then serves the page. Node output goes to `logs/frontend/<node>.out`. If the nodes are already running, `python3 -m src.frontend --no-nodes` starts only the gateway.

What the page does:

| Action | Call behind it |
|---|---|
| List properties, Check | `property.list`, `availability.check` on the primary property replica |
| Hold, Release | `property.hold` / `property.release` with a new transaction id |
| Book and pay | `reservation.book_paid` (the saga: hold, charge, confirm). Card `0000` is declined and the hold is undone |
| Bookings | `reservation.list` |
| Replicas, fault detector, payments | `replica.status` on every replica, `reservation.status`, `reservation.faults`, `payment.list` (refreshes every 2 s) |

To see failover from the page, kill the primary while it runs (`pkill -9 -f "property-replica property-P1"`). The replica table shows P1 down and P3 promoted, the fault detector events show property going SUSPECT then DEAD, and booking keeps working. `python3 -m src.communication.run property-replica property-P1` brings P1 back as a backup.

The gateway is tested over HTTP against in-process nodes in `tests/test_frontend.py`.

## Milestone 4: Coordination

Milestone 4 adds coordination between the nodes. Everything is standard-library Python and runs on localhost.

| Feature | What it does | Code |
|---|---|---|
| Lamport logical clocks | One thread-safe clock per node. Every frame carries the sender's stamp `lc` (send: `t+1`, receive: `max(t, lc)+1`); invalid stamps are rejected | `src/communication/clock.py`, `transport.py`, `msglog.py` |
| Bully leader election | The highest live id wins; a heartbeat monitor starts a new election when the leader stops answering | `src/communication/election.py`, `node.py` |
| Ricart-Agrawala mutual exclusion | Decentralised lock ordered by `(request lc, node name)`; a crashed peer counts as having granted | `src/communication/mutex.py` |
| Shared resource | A deliberately non-atomic counter that detects overlapping access | `src/communication/resource.py` |
| Event ordering / merged logs | Every node writes `logs/nodes/<node>.jsonl`; `merge_logs` merges them into one log ordered by `(lc, node)` and checks every receive comes after its send | `src/communication/msglog.py`, `merge_logs.py` |
| Leader-failure test | 5 node processes; the leader (node-E) is SIGKILLed inside the critical section, node-D is re-elected, the lock recovers and the resource stays consistent | `src/communication/failure_test.py` |

Run from the repository root:

```bash
python3 -m src.communication.coordination_demo                                  # clocks, election, mutex on the shared resource
python3 -m src.communication.clock_demo --output logs/milestone4-demo           # clocks + total order across 3 ring processes
python3 -m src.communication.failure_test --output logs/milestone4-failure      # kill the leader during a critical section
python3 -m src.communication.merge_logs logs/milestone4-failure/nodes -o /tmp/ordered.jsonl --table 40
python3 -m unittest discover -s tests -t . -v                                   # all tests (106)
```

Design notes, sample logs from real runs, test results and screenshots are in [`docs/milestone-4/`](docs/milestone-4/README.md).

## Milestone 3: P2P Integration

Milestone 3 adds a peer-to-peer overlay to the lodging reservation system. The implementation uses a Chord-style ring where property listings are distributed across peers using hashed keys. Peers can join and leave the ring, route lookup requests through other peers, discover property listings, replicate data, and recover when a peer crashes unexpectedly.

### Milestone 3 Requirements Demonstrated

| Requirement | Implementation |
|---|---|
| At least four peer nodes | The demos start 5 to 8 peers |
| Peer joining | New peers join through a bootstrap peer and are placed into the ring |
| Peer leaving | A peer can leave gracefully and transfer its keys to its successor |
| Lookup routed through overlay | Lookup requests are forwarded hop-by-hop through the ring |
| Resource discovery | Clients can discover property listings through any peer |
| Failure recovery | A crashed peer is detected and the ring repairs itself using replicated data |

### P2P Files

- `src/communication/ring.py` - peer node, join, leave, stabilization, and replication
- `src/communication/lookup.py` - hop-by-hop lookup routing
- `src/communication/p2p_catalog.py` - publishes property listings into the overlay
- `src/communication/p2p_client.py` - client-side property discovery
- `src/communication/p2p_demo.py` - lookup and discovery demo
- `src/communication/ring_demo.py` - join, leave, crash, and recovery demo
- `tests/test_p2p_lookup.py` - automated P2P tests

### Required Software

- Python 3.10 or newer
- Git

No third-party Python packages are required for the P2P demo.

### Update the Repository

From the repository root:

```bash
git checkout main
git pull
```

## What Milestone 2 Delivers

| Requirement | How we did it | Code |
|---|---|---|
| Marshalling and unmarshalling | A message envelope `{id, type, sender, receiver, timestamp, correlation_id, payload}` converted to JSON bytes or typed XML and back, with the before and after state logged | `src/communication/codec.py`, `transport.py` |
| Sockets and RPC | JSON-RPC 2.0 over TCP sockets with length-prefixed frames `[len][J/X][body]` | `src/communication/rpc.py`, `server.py`, `transport.py` |
| Request-reply | `availability.check`, `property.get` and `reservation.book`, where Reservation calls Property | `src/communication/services.py` |
| Publish-subscribe with multiple subscribers | A broker delivers `booking.created` to the notification, analytics and audit services | `src/communication/broker.py` |
| Group communication | A coordinator and 3 property replicas with join, leave, `group.view`, numbered multicast with acks, and failure detection | `src/communication/group.py` |
| Timestamped logging | Every SEND and RECV goes to `logs/messages.jsonl` as ISO-8601 JSON Lines and to stdout | `src/communication/msglog.py` |
| Demo and tests | One script starts every node and runs each mechanism; 10 unit and integration tests | `src/communication/demo.py`, `tests/test_communication.py` |

### Nodes and Ports

| Node | Port |
|---|---|
| property-rpc | 6001 |
| reservation-rpc | 6002 |
| broker | 6010 |
| group-coordinator | 6020 |
| replica-1, replica-2, replica-3 | 6101, 6102, 6103 |
| notification, analytics and audit services | subscribers that connect to the broker |

## Required Software

- Python 3.10 or newer. We only use the standard library.
- Git

## Install Dependencies

There are no third-party packages, so cloning is enough:

```bash
git clone https://github.com/haileyc1201/CECS327-Distributed-Lodging.git
cd CECS327-Distributed-Lodging
python3 --version   # 3.10+
```

## Start Each Service

From the repository root, run each command in its own terminal:

```bash
python3 -m src.communication.run property
python3 -m src.communication.run broker
python3 -m src.communication.run coordinator
python3 -m src.communication.run reservation
python3 -m src.communication.run subscriber notification-service
python3 -m src.communication.run subscriber analytics-service
python3 -m src.communication.run subscriber audit-service
python3 -m src.communication.run replica replica-1 6101
python3 -m src.communication.run replica replica-2 6102
python3 -m src.communication.run replica replica-3 6103
```

## Run the Demo

```bash
python3 -m src.communication.demo
```

The demo does the following:

1. Starts all 10 nodes as separate processes.
2. Shows the JSON and XML marshalling round trip.
3. Runs RPC request-reply with both JSON and XML on the wire.
4. Books property 101. The booking calls Property, publishes to 3 subscribers and multicasts to 3 replicas.
5. Shows a double booking being rejected.
6. Kills replica-3, so the next multicast detects the failure and the group view shrinks.
7. Prints a summary from `logs/messages.jsonl`.

## Reproduce the Tests

```bash
python3 -m unittest discover -s tests -t . -v
```

| # | What it checks |
|---|---|
| TC1 | JSON and XML round trips keep types, and the envelope timestamp is ISO-8601 |
| TC2 | Request-reply for `availability.check` and `property.get` in JSON and XML, plus 404 and -32601 errors |
| TC3 | A booking reaches all 3 subscribers and all 3 replicas apply the multicast; a double booking is rejected |
| TC4 | Group join, view and multicast; a failed member is removed and leave updates the view |
| TC5 | Pub-sub only delivers to the matching topic |
| TC6 | Every log entry is ISO-8601 and SEND entries hold the message before and after marshalling |

| Suite | Result |
|---|---|
| Python, this branch | 10/10 pass (`docs/logs/python-test-results.txt`) |

## Screenshots

All screenshots come from real runs and live in [`docs/milestone-2/screenshots/`](docs/milestone-2/screenshots).

| # | Screenshot |
|---|---|
| 01 | [Python demo, full run with 10 processes](docs/milestone-2/screenshots/01_python_demo_full_run.png) |
| 02 | [Request-reply with JSON-RPC over TCP](docs/milestone-2/screenshots/02_request_reply_jsonrpc_tcp.png) |
| 03 | [Marshalling before and after, JSON and XML](docs/milestone-2/screenshots/03_marshalling_before_after.png) |
| 04 | [Pub-sub: booking.created reaching 3 subscribers](docs/milestone-2/screenshots/04_pubsub_three_subscribers.png) |
| 05 | [Group communication: multicast, acks, membership and failure](docs/milestone-2/screenshots/05_group_multicast_membership.png) |
| 06 | [Timestamped messages.jsonl](docs/milestone-2/screenshots/06_timestamped_message_log.png) |
| 07 | [Python tests, 10/10](docs/milestone-2/screenshots/07_python_tests_passing.png) |

## Report and Logs

- Report: [`CECS327_Milestone2_Communication_Report.pdf`](docs/milestone-2/CECS327_Milestone2_Communication_Report.pdf), with its [markdown source](docs/milestone-2/CECS327_Milestone2_Communication_Report.md). It covers the communication model, message formats, marshalling, why we chose sockets and RPC, the pub-sub and group designs, and real log excerpts.
- Logs from real runs are in [`docs/logs/`](docs/logs):
  - `python-messages.jsonl`, `python-demo-output.txt`, `python-test-results.txt` for the Python simulation on `main`
- At runtime, messages are written to `logs/messages.jsonl`, which git ignores.
- There is no video for this milestone.


## Milestone 1

Milestone 1, due September 24, 2026, built our first three socket services. They are still in the repo, unchanged:

- `src/property-service/property_service.py` on port 5001
- `src/reservation-service/reservation_service.py` on port 5002
- `src/payment-service/payment_service.py` on port 5003
- `src/client/client.py`
- `data/properties.json`

```bash
python3 src/property-service/property_service.py &
python3 src/reservation-service/reservation_service.py &
python3 src/client/client.py
```

The design documents are in `docs/milestone-1/`.

## Repository Structure

```text
.
├── docs/
│   ├── milestone-1/
│   ├── milestone-2/          # Milestone 2 report (md + pdf)
│   └── logs/                 # real run logs
├── src/
│   ├── communication/        # Milestone 2 communication layer
│   ├── client/
│   ├── property-service/
│   ├── reservation-service/
│   └── payment-service/
├── tests/
├── data/
├── logs/
└── README.md
```

## Working on the Project

```bash
git pull
git checkout -b yourname-task
git add . && git commit -m "Describe what you changed"
git push -u origin yourname-task   # then open a pull request
```
