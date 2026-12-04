"""Primary-backup replication of the property data, with failover (Milestone 5, UNG-131 / UNG-134).

The property records (and above all their ``available`` / ``held_by`` fields) are the data a
double booking would corrupt, so they are kept on several ``PropertyReplica`` nodes:

    property-P1 (primary)  replica.apply ->  property-P2 (backup)
                           replica.apply ->  property-P3 (backup)

Consistency strategy: primary-backup with synchronous replication.

* Only the primary accepts writes (``property.hold`` / ``property.release`` /
  ``property.set_available``). A backup answers a write with error 421 and the name of the
  primary it knows, so a client can follow it.
* The primary applies a write, gives it the next sequence number ``seq`` and pushes it to every
  backup in its view. It replies to the client only after the backups answered, so every write a
  client saw acknowledged is on every live replica, and a read from any replica returns it.
* All writes go through one lock on the primary, so they have one total order (``seq``). A backup
  applies them strictly in that order: a duplicate is ignored, a gap is refused (412) and the
  primary repairs the backup with a full snapshot (``replica.install``).
* A backup that does not answer a push is dropped from the view (a crashed backup must not block
  bookings). When it comes back it calls ``replica.join`` on the primary and gets a snapshot.
* Every promotion starts a new ``epoch``. A replica refuses messages from an older epoch (409),
  so an old primary that comes back, or was only slow, finds out it was replaced and steps down
  instead of overwriting the new primary's data.

Failover is driven by the clients (``PropertyReplicaSet``, used by ReservationNode): when the
primary cannot be reached, the client asks every replica for ``replica.status``, keeps a primary
that is still alive with the highest epoch, or otherwise promotes the live backup with the highest
``seq`` (ties broken by name, so two clients pick the same one) with ``epoch + 1``.

In-flight work: a write that failed with a network error has an unknown outcome (the primary may
have replicated it and died before replying). The client retries it on the new primary. That is
safe because every write is idempotent: ``hold`` and ``release`` are keyed by the transaction id
and ``set_available`` sets an absolute value. If the hold reached the backup it is a no-op, if it
did not it is applied now, in both cases the room is held exactly once by that transaction.

Fault injection for the failure tests: ``crash_at=("before-reply", "property.hold")`` makes the
primary crash after it replicated the next hold but before it answers, ``"before-replicate"``
after it applied the write locally but before any backup got it. ``crash_mode="process"`` kills
the whole process with SIGKILL (failover_test.py), ``"thread"`` stops the node inside the test
process and cuts its open connections, which looks the same to the clients.
"""
from __future__ import annotations

import hashlib
import json
import os
import signal
import socket
import threading
import time
from typing import Callable

from .msglog import MessageLogger
from .rpc import RPCClient, RPCError
from .services import PropertyNode
from .transaction import NotDelivered
from .transport import ConnectionClosed

PRIMARY, BACKUP = "primary", "backup"
NOT_PRIMARY, STALE_EPOCH, SEQ_GAP = 421, 409, 412
WRITES = ("property.set_available", "property.hold", "property.release")

# default replica set for run.py / demos: name -> port
REPLICA_PORTS = {"property-P1": 6041, "property-P2": 6042, "property-P3": 6043}

Address = tuple[str, int]


def default_replicas(host: str = "127.0.0.1") -> dict[str, Address]:
    return {name: (host, port) for name, port in REPLICA_PORTS.items()}


def digest(props: dict) -> str:
    """Short fingerprint of a replica's data, equal on two replicas exactly when their data is equal."""
    body = json.dumps([props[k] for k in sorted(props)], sort_keys=True)
    return hashlib.sha256(body.encode()).hexdigest()[:12]


def last_logged_lc(path) -> int | None:
    """Highest ``lc`` in a per-node log file (None if there is no usable entry)."""
    best = None
    try:
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                try:
                    lc = json.loads(line).get("lc")
                except ValueError:
                    continue                      # a line cut short by the crash
                if type(lc) is int and (best is None or lc > best):
                    best = lc
    except OSError:
        return None
    return best


class PropertyReplica(PropertyNode):
    def __init__(self, name: str, host: str = "127.0.0.1", port: int = 0, role: str = BACKUP,
                 peers: dict[str, Address] | None = None, push_timeout: float = 1.0,
                 crash_at: tuple[str, str] | None = None, crash_mode: str = "thread",
                 fault_injection: bool = False, resume_clock: bool = False):
        """``peers`` are the other replicas (this one may be in the dict too, it is skipped).

        ``fault_injection`` registers ``replica.inject_crash`` so a test driver can arm ``crash_at``
        over the network (failover_test.py). It is off unless asked for.
        ``resume_clock`` continues the Lamport clock after the last ``lc`` in this node's own log file,
        so a restarted replica never reuses a timestamp and the merged log stays a total order.
        """
        super().__init__(host, port, name=name)
        if resume_clock:
            last = last_logged_lc(self.logger.node_path)
            if last is not None:
                self.clock.update(last)
        self.role, self.epoch, self.seq = role, 0, 0
        self.primary: str | None = name if role == PRIMARY else None
        self.peers: dict[str, Address] = {n: tuple(a) for n, a in (peers or {}).items() if n != name}
        self.backups: dict[str, Address] = dict(self.peers) if role == PRIMARY else {}
        self.push_timeout = push_timeout
        self.crash_at, self.crash_mode = crash_at, crash_mode
        self.crashed = False
        self._local = threading.local()
        self._conns: set[socket.socket] = set()
        self._conns_lock = threading.Lock()
        self._halt = threading.Event()
        for method in WRITES:
            self.register(method, self._write(method, self.methods[method]))
        self.register("replica.apply", self.apply)
        self.register("replica.install", self.install)
        self.register("replica.status", self.replica_status)
        self.register("replica.promote", self.promote)
        self.register("replica.join", self.join)
        if fault_injection:
            self.register("replica.inject_crash", self.inject_crash)

    # ------------------------------------------------------------ queries

    def replica_status(self):
        with self._lock:
            return self._status()

    def _status(self) -> dict:
        return {"name": self.name, "role": self.role, "epoch": self.epoch, "seq": self.seq,
                "primary": self.primary, "backups": sorted(self.backups), "digest": digest(self._props)}

    def snapshot(self) -> dict:
        with self._lock:
            return {"epoch": self.epoch, "seq": self.seq, "primary": self.primary,
                    "props": [dict(p) for p in self._props.values()]}

    # ------------------------------------------------------------ writes (primary)

    def _write(self, method: str, fn: Callable):
        def handler(**params):
            self._local.method = method
            try:
                result = fn(**params)
            finally:
                self._local.method = None
            self._maybe_crash("before-reply", method)
            return result
        return handler

    def _not_primary(self) -> RPCError:
        return RPCError(NOT_PRIMARY, "Not the primary replica", {"primary": self.primary, "epoch": self.epoch})

    def _save(self, prop: dict) -> None:
        """Called by PropertyNode's write methods while they hold ``self._lock``."""
        if self.role != PRIMARY:
            raise self._not_primary()
        self._props[prop["id"]] = prop
        self.seq += 1
        seq, method = self.seq, getattr(self._local, "method", None)
        self.logger.info(f"REPLICATE {self.name}: seq {seq} epoch {self.epoch} property {prop['id']} "
                         f"available={prop['available']} -> {sorted(self.backups)}",
                         replication={"action": "write", "seq": seq, "epoch": self.epoch, "property_id": prop["id"],
                                      "available": prop["available"], "held_by": prop.get("held_by"),
                                      "backups": sorted(self.backups)})
        self._maybe_crash("before-replicate", method)
        for name, addr in list(self.backups.items()):
            self._push(name, addr, seq, prop)
        if self.role != PRIMARY:                  # a backup told us a newer primary exists
            raise self._not_primary()

    def _push(self, name: str, addr: Address, seq: int, prop: dict) -> None:
        try:
            self._call(addr, "replica.apply", epoch=self.epoch, seq=seq, prop=prop, primary=self.name)
        except RPCError as e:
            if e.code == SEQ_GAP:                 # the backup missed something: send it everything
                self._install_on(name, addr)
            elif e.code == STALE_EPOCH:
                self._step_down(e.data or {})
            else:
                self._drop(name, f"{e}")
        except (OSError, ConnectionClosed) as exc:
            self._drop(name, f"{type(exc).__name__}: {exc}")

    def _install_on(self, name: str, addr: Address) -> bool:
        try:
            self._call(addr, "replica.install", epoch=self.epoch, seq=self.seq, primary=self.name,
                       props=list(self._props.values()))
            self.backups[name] = addr
            return True
        except RPCError as e:
            if e.code == STALE_EPOCH:
                self._step_down(e.data or {})
            else:
                self._drop(name, str(e))
        except (OSError, ConnectionClosed) as exc:
            self._drop(name, f"{type(exc).__name__}: {exc}")
        return False

    def _drop(self, name: str, why: str) -> None:
        if self.backups.pop(name, None) is not None:
            self.logger.info(f"REPLICA {self.name}: backup {name} dropped from the view ({why})",
                             replication={"action": "drop", "backup": name, "reason": why, "epoch": self.epoch})

    def _step_down(self, info: dict) -> None:
        self.logger.info(f"REPLICA {self.name}: epoch {self.epoch} is stale, {info.get('primary')} is primary "
                         f"in epoch {info.get('epoch')}, stepping down",
                         replication={"action": "step-down", "old_epoch": self.epoch, **info})
        self.role, self.backups = BACKUP, {}
        self.epoch = max(self.epoch, int(info.get("epoch") or 0))
        self.primary = info.get("primary")

    def _call(self, addr: Address, method: str, **params):
        with RPCClient(self.name, addr[0], addr[1], timeout=self.push_timeout, logger=self.logger) as c:
            return c.call(method, **params)

    # ------------------------------------------------------------ replication (backup side)

    def _check_epoch(self, epoch: int, primary: str) -> None:
        """Caller holds the lock. Refuse an old epoch, follow a newer one."""
        epoch = int(epoch)
        if epoch < self.epoch or (epoch == self.epoch and self.role == PRIMARY and primary != self.name):
            raise RPCError(STALE_EPOCH, "Stale epoch", {"epoch": self.epoch, "primary": self.primary})
        if epoch > self.epoch or self.primary != primary:
            if self.role == PRIMARY:
                self.logger.info(f"REPLICA {self.name}: {primary} is primary in epoch {epoch}, stepping down",
                                 replication={"action": "step-down", "old_epoch": self.epoch,
                                              "epoch": epoch, "primary": primary})
            self.role, self.backups, self.epoch, self.primary = BACKUP, {}, epoch, primary

    def apply(self, epoch: int, seq: int, prop: dict, primary: str):
        with self._lock:
            self._check_epoch(epoch, primary)
            seq = int(seq)
            if seq <= self.seq:                   # duplicate (a retried push): already applied
                return {"applied": False, "seq": self.seq}
            if seq != self.seq + 1:
                raise RPCError(SEQ_GAP, "Missing updates", {"seq": self.seq})
            self._props[int(prop["id"])] = dict(prop)
            self.seq = seq
            self.logger.info(f"REPLICA {self.name}: applied seq {seq} from {primary} (property {prop['id']} "
                             f"available={prop['available']})",
                             replication={"action": "apply", "seq": seq, "epoch": self.epoch, "from": primary,
                                          "property_id": prop["id"], "available": prop["available"]})
            return {"applied": True, "seq": seq}

    def install(self, epoch: int, seq: int, props: list, primary: str):
        with self._lock:
            self._check_epoch(epoch, primary)
            self._install(epoch, seq, props, primary)
            return self._status()

    def _install(self, epoch: int, seq: int, props: list, primary: str) -> None:
        self._props = {int(p["id"]): dict(p) for p in props}
        self.seq, self.epoch, self.primary = int(seq), int(epoch), primary
        self.logger.info(f"REPLICA {self.name}: installed snapshot seq {seq} epoch {epoch} from {primary}",
                         replication={"action": "install", "seq": int(seq), "epoch": int(epoch), "from": primary,
                                      "digest": digest(self._props)})

    # ------------------------------------------------------------ failover and rejoin

    def promote(self, epoch: int):
        """Become primary of ``epoch`` and bring every reachable peer to this replica's state."""
        with self._lock:
            epoch = int(epoch)
            if self.role == PRIMARY and epoch <= self.epoch:
                return self._status()             # another client already promoted us
            if epoch <= self.epoch:
                raise RPCError(STALE_EPOCH, "Stale epoch", {"epoch": self.epoch, "primary": self.primary})
            old = self.primary
            self.role, self.epoch, self.primary, self.backups = PRIMARY, epoch, self.name, {}
            self.logger.info(f"FAILOVER {self.name}: promoted to primary, epoch {epoch}, seq {self.seq} "
                             f"(old primary {old})",
                             replication={"action": "promote", "epoch": epoch, "seq": self.seq, "old_primary": old})
            for name, addr in self.peers.items():
                self._install_on(name, addr)
            return self._status()

    def join(self, name: str):
        """A backup that was down (or restarted) asks the primary to take it back and gets a snapshot."""
        with self._lock:
            if self.role != PRIMARY:
                raise self._not_primary()
            if name not in self.peers:
                raise RPCError(404, "Unknown replica", {"name": name})
            self.backups[name] = self.peers[name]
            self.logger.info(f"REPLICA {self.name}: {name} rejoined as backup at seq {self.seq}",
                             replication={"action": "join", "backup": name, "seq": self.seq, "epoch": self.epoch})
            return {"epoch": self.epoch, "seq": self.seq, "primary": self.name,
                    "props": list(self._props.values())}

    def rejoin(self, attempts: int = 5, delay: float = 0.3) -> bool:
        """Find the current primary among the peers and join it as a backup. Used after a restart."""
        for _ in range(attempts):
            best = None
            for name, addr in self.peers.items():
                try:
                    st = self._call(addr, "replica.status")
                except (OSError, ConnectionClosed, RPCError):
                    continue
                if st["role"] == PRIMARY and (best is None or st["epoch"] > best[0]["epoch"]):
                    best = (st, addr)
            if best is not None and best[0]["epoch"] >= self.epoch:
                try:
                    snap = self._call(best[1], "replica.join", name=self.name)
                except (OSError, ConnectionClosed, RPCError):
                    time.sleep(delay)
                    continue
                with self._lock:
                    self.role, self.backups = BACKUP, {}
                    self._install(snap["epoch"], snap["seq"], snap["props"], snap["primary"])
                return True
            time.sleep(delay)
        return False

    # ------------------------------------------------------------ fault injection

    def inject_crash(self, point: str, write: str):
        if point not in ("before-reply", "before-replicate") or write not in WRITES:
            raise RPCError(400, "Unknown crash point", {"point": point, "write": write})
        self.crash_at = (point, write)
        self.logger.info(f"CRASH {self.name}: armed {point} {write}",
                         replication={"action": "arm-crash", "point": point, "method": write})
        return {"armed": [point, write]}

    def _maybe_crash(self, point: str, method: str | None) -> None:
        if self.crash_at != (point, method):
            return
        self.crash_at = None                      # fires once
        self.logger.info(f"CRASH {self.name}: injected crash {point} {method}",
                         replication={"action": "crash", "point": point, "method": method, "seq": self.seq})
        if self.crash_mode == "process":
            os.kill(os.getpid(), getattr(signal, "SIGKILL", signal.SIGTERM))
        self.crash()
        self._halt.wait()                         # this request never gets an answer

    def crash(self) -> None:
        """Stop like a crashed process: listening socket and every open connection closed, no replies."""
        self.crashed = True
        self.stop()
        with self._conns_lock:
            conns = list(self._conns)
        for c in conns:
            try:
                c.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                c.close()
            except OSError:
                pass

    def _serve_conn(self, conn: socket.socket, addr) -> None:
        with self._conns_lock:
            self._conns.add(conn)
        try:
            super()._serve_conn(conn, addr)
        finally:
            with self._conns_lock:
                self._conns.discard(conn)


class PropertyReplicaSet:
    """Client view of the replicas: send every call to the primary, fail over when it is gone.

    ``call`` retries a call that failed because the primary was unreachable (or answered 421) on
    the primary found by ``failover``. That is the retry of in-flight work: the property writes
    are idempotent, so repeating one whose outcome is unknown cannot apply it twice.
    """

    def __init__(self, owner: str, replicas: dict[str, Address], logger: MessageLogger | None = None,
                 timeout: float = 2.0, retries: int = 3, on_failover: Callable[[str, Address], None] | None = None):
        if not replicas:
            raise ValueError("need at least one replica")
        self.owner = owner
        self.replicas = {n: tuple(a) for n, a in replicas.items()}
        self.logger = logger or MessageLogger(owner)
        self.timeout, self.retries = timeout, retries
        self.on_failover = on_failover
        self.primary = next(iter(self.replicas))
        self.epoch = 0
        self.failovers: list[dict] = []
        self._lock = threading.Lock()

    @property
    def primary_addr(self) -> Address:
        return self.replicas[self.primary]

    def _rpc(self, addr: Address, method: str, timeout: float | None = None, **params):
        try:
            client = RPCClient(self.owner, addr[0], addr[1], timeout=timeout or self.timeout, logger=self.logger)
        except OSError as exc:                    # refused or connect timeout: nothing was sent
            raise NotDelivered(f"{method} not delivered to {addr[0]}:{addr[1]}: {exc}") from exc
        with client as c:
            return c.call(method, **params)

    def call(self, method: str, **params):
        last: Exception | None = None
        for attempt in range(self.retries + 1):
            primary = self.primary
            try:
                result = self._rpc(self.replicas[primary], method, **params)
                if attempt:
                    self.logger.info(f"RETRY {self.owner}: {method} succeeded on {primary} after failover",
                                     failover={"action": "retry-ok", "method": method, "primary": primary,
                                               "attempt": attempt})
                return result
            except RPCError as e:
                if e.code != NOT_PRIMARY:
                    raise
                last = e
                hint = (e.data or {}).get("primary")
                if hint in self.replicas and hint != primary:
                    self._switch(hint, int((e.data or {}).get("epoch") or self.epoch), f"redirected by {primary}")
                else:
                    self.failover(f"{primary} is not the primary")
            except (OSError, ConnectionClosed) as exc:
                last = exc
                self.logger.info(f"RETRY {self.owner}: {method} on {primary} failed ({type(exc).__name__}), "
                                 f"outcome unknown, failing over and retrying",
                                 failover={"action": "retry", "method": method, "primary": primary,
                                           "error": type(exc).__name__, "attempt": attempt + 1})
                self.failover(f"{method} to {primary} failed: {type(exc).__name__}", failed=primary)
        raise last if last is not None else RuntimeError("no attempt made")

    def failover(self, reason: str = "", failed: str | None = None) -> str:
        """Find (or make) the primary. Returns its name; raises NotDelivered if no replica answers."""
        with self._lock:
            if failed is not None and failed != self.primary:
                return self.primary               # another thread already failed over
            alive: dict[str, dict] = {}
            for name, addr in self.replicas.items():
                try:
                    alive[name] = self._rpc(addr, "replica.status", timeout=min(self.timeout, 1.0))
                except (OSError, ConnectionClosed, RPCError):
                    pass
            if not alive:
                raise NotDelivered("no property replica is reachable")
            top_epoch = max(st["epoch"] for st in alive.values())
            primaries = [n for n, st in alive.items() if st["role"] == PRIMARY and st["epoch"] == top_epoch]
            if primaries:
                chosen = primaries[0]
                if chosen != self.primary:
                    self._switch(chosen, top_epoch, reason)
                return chosen
            chosen = max(alive, key=lambda n: (alive[n]["seq"], n))
            try:
                st = self._rpc(self.replicas[chosen], "replica.promote", epoch=top_epoch + 1)
            except RPCError as e:
                if e.code != STALE_EPOCH:
                    raise
                hint = (e.data or {}).get("primary")    # somebody promoted a replica meanwhile
                if hint in self.replicas:
                    self._switch(hint, int(e.data.get("epoch") or top_epoch), reason)
                    return hint
                raise
            self._switch(chosen, st["epoch"], reason, promoted=True, seq=st["seq"])
            return chosen

    def _switch(self, name: str, epoch: int, reason: str, promoted: bool = False, seq: int | None = None) -> None:
        old = self.primary
        self.primary, self.epoch = name, epoch
        event = {"action": "promoted" if promoted else "switched", "old": old, "new": name, "epoch": epoch,
                 "seq": seq, "reason": reason}
        self.failovers.append(event)
        self.logger.info(f"FAILOVER {self.owner}: property primary {old} -> {name} (epoch {epoch}"
                         f"{', promoted' if promoted else ''}): {reason}", failover=event)
        if self.on_failover is not None:
            try:
                self.on_failover(name, self.replicas[name])
            except Exception as exc:  # noqa: BLE001
                self.logger.info(f"on_failover hook failed: {type(exc).__name__}: {exc}")
