"""Heartbeat fault detector.

A ``FaultDetector`` probes a set of watched nodes at a fixed interval and
classifies each one from its *consecutive missed heartbeats*:

    ALIVE     the last probe was answered
    SUSPECT   ``suspect_after`` probes in a row went unanswered (slow or down?)
    DEAD      ``dead_after`` probes in a row went unanswered (declared failed)

Any answered probe moves a node straight back to ALIVE (crash-recovery), so a node
that was restarted is picked up again. A probe counts as missed when the node
refuses the connection, resets it, or does not answer within ``timeout`` seconds,
which also catches a node that is hung rather than crashed.

The detector is *unreliable by design* (an asynchronous network cannot tell a slow
node from a dead one): SUSPECT is a warning, DEAD is the detector's decision, and a
DEAD node can still come back. Every transition is logged on the owner's Lamport
clock (``fault={...}``) and reported to ``on_change(name, old, new)`` and kept in ``events`` (``failures()`` lists the nodes that
were declared DEAD). ReservationNode surfaces them further: ``reservation.status`` / ``reservation.faults``
and a ``cluster.fault`` message on the broker (services.py).

Default probe: JSON-RPC ``rpc.ping`` (every RPCServer answers it). Pass ``probe`` (to the
constructor, or per node to ``watch``) for other kinds of node, e.g. a CoordinationNode
with ``election.ping``.
"""
from __future__ import annotations

import threading
import time
from typing import Callable

from .msglog import MessageLogger
from .rpc import RPCClient

ALIVE, SUSPECT, DEAD = "ALIVE", "SUSPECT", "DEAD"

Address = tuple[str, int]
Probe = Callable[[Address, float], bool]


def rpc_probe_for(owner: str, logger: MessageLogger) -> Probe:
    """Probe that sends ``rpc.ping`` as ``owner`` (stamped with the owner's logical clock)."""
    def probe(addr: Address, timeout: float) -> bool:
        try:
            with RPCClient(owner, addr[0], addr[1], timeout=timeout, logger=logger) as c:
                return c.call("rpc.ping") == "pong"
        except Exception:  # noqa: BLE001 - refused, reset, timeout, garbage: all mean "no heartbeat"
            return False
    return probe


class FaultDetector:
    def __init__(self, owner: str, logger: MessageLogger | None = None, interval: float = 0.5,
                 timeout: float = 0.5, suspect_after: int = 1, dead_after: int = 3,
                 probe: Probe | None = None, on_change: Callable[[str, str, str], None] | None = None):
        if not 1 <= suspect_after <= dead_after:
            raise ValueError("need 1 <= suspect_after <= dead_after")
        self.owner = owner
        self.logger = logger or MessageLogger(owner)
        self.interval, self.timeout = interval, timeout
        self.suspect_after, self.dead_after = suspect_after, dead_after
        self.probe = probe or rpc_probe_for(owner, self.logger)
        self.on_change = on_change
        self._targets: dict[str, Address] = {}
        self._probes: dict[str, Probe] = {}
        self.events: list[dict] = []                  # every state change: {lc, observer, node, old, new, missed}
        self._misses: dict[str, int] = {}
        self._state: dict[str, str] = {}
        self._lock = threading.Lock()
        self._changed = threading.Condition(self._lock)
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    # ------------------------------------------------------------ membership

    def watch(self, name: str, addr: Address, probe: Probe | None = None) -> None:
        with self._lock:
            self._targets[name] = addr
            if probe is not None:
                self._probes[name] = probe
            self._misses[name] = 0
            self._state.setdefault(name, ALIVE)       # innocent until missed heartbeats say otherwise

    def unwatch(self, name: str) -> None:
        with self._lock:
            for table in (self._targets, self._misses, self._state, self._probes):
                table.pop(name, None)

    # ------------------------------------------------------------ queries

    def status(self, name: str) -> str:
        with self._lock:
            return self._state[name]

    def statuses(self) -> dict[str, str]:
        with self._lock:
            return dict(self._state)

    def is_alive(self, name: str) -> bool:
        return self.status(name) != DEAD

    def watched(self) -> list[str]:
        with self._lock:
            return sorted(self._targets)

    def failures(self) -> list[str]:
        """Names currently declared DEAD."""
        with self._lock:
            return sorted(n for n, st in self._state.items() if st == DEAD)

    def _recorded_state(self, name: str) -> str | None:
        """State as of the last *logged* transition (caller holds the lock); a node that never changed is ALIVE."""
        for e in reversed(self.events):
            if e["node"] == name:
                return e["new"]
        return self._state.get(name)

    def wait_for(self, name: str, state: str, timeout: float = 10.0) -> bool:
        """Block until ``name`` is in ``state`` (True) or the timeout passes (False)."""
        end = time.monotonic() + timeout
        with self._changed:
            while self._recorded_state(name) != state:
                left = end - time.monotonic()
                if left <= 0:
                    return False
                self._changed.wait(left)
            return True

    # ------------------------------------------------------------ detection

    def check_once(self) -> dict[str, str]:
        """Probe every watched node once (also what the background thread does each interval)."""
        with self._lock:
            targets = dict(self._targets)
            probes = dict(self._probes)
        results: dict[str, bool] = {}

        def run(name: str, addr: Address) -> None:
            results[name] = probes.get(name, self.probe)(addr, self.timeout)

        threads = [threading.Thread(target=run, args=item, daemon=True) for item in targets.items()]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        for name, ok in results.items():
            self._record(name, ok)
        return self.statuses()

    def _record(self, name: str, ok: bool) -> None:
        with self._lock:
            if name not in self._targets:             # unwatched while probing
                return
            old = self._state[name]
            self._misses[name] = 0 if ok else self._misses[name] + 1
            m = self._misses[name]
            new = ALIVE if ok else DEAD if m >= self.dead_after else SUSPECT if m >= self.suspect_after else old
            if new == old:
                return
            self._state[name] = new
        lc = self.logger.info(f"FAULT {self.owner}: {name} {old} -> {new} (missed heartbeats: {m})",
                              fault={"observer": self.owner, "node": name, "old": old, "new": new, "missed": m})
        with self._changed:
            self.events.append({"lc": lc, "observer": self.owner, "node": name, "old": old, "new": new, "missed": m})
            self._changed.notify_all()                # wake wait_for only once the failure is logged and recorded
        if self.on_change is not None:
            try:
                self.on_change(name, old, new)
            except Exception as exc:  # noqa: BLE001 - a failing hook must not stop detection
                self.logger.info(f"on_change hook failed: {type(exc).__name__}: {exc}")

    def start(self) -> "FaultDetector":
        if self._thread is not None and self._thread.is_alive():
            return self
        self._stop.clear()

        def loop() -> None:
            while not self._stop.is_set():
                self.check_once()
                self._stop.wait(self.interval)

        self._thread = threading.Thread(target=loop, daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout=self.timeout * 2 + self.interval + 1)
