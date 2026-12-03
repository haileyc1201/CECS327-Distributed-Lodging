"""Multi-step distributed transaction: a saga with compensation.

A booking touches several independent nodes (Property, Payment, Reservation).
There is no shared database, so it cannot be one ACID transaction. Instead the
operation is a *saga*: an ordered list of steps, each with an *action* and a
*compensation* that undoes it.

    hold-property   ->  charge-payment   ->  confirm-reservation
    release-property    refund-payment       cancel-reservation

``Transaction.run`` executes the actions in order. If one fails, the actions that
already succeeded are compensated in REVERSE order, so the system ends up either
fully COMMITTED (every step done) or fully ABORTED (every step undone): never half
booked, never charged for a room that was not reserved.

Rules that make this safe over an unreliable network:

* Compensations must be *idempotent* (the nodes key them by the transaction id),
  because they are retried.
* A step that fails with a *definite* answer (the node replied with an error, for
  example "card declined") did not take effect, so it is not compensated.
* A step that fails with a *network* error (timeout, connection reset or closed
  mid-call) has an unknown outcome: the node may have done the work and died
  before replying. Its compensation is therefore run too (idempotent, so harmless
  if it did nothing). A request that never left (``NotDelivered``: the connection
  could not be opened, refused or timed out) is the exception: the step certainly did nothing.
* A compensation that still fails after its retries is reported in ``stuck`` and
  the transaction ends ``COMPENSATION_FAILED`` so that an operator can fix it.

Every state change is written to the node's log with the Lamport clock
(``txn={...}`` field) and kept in ``Transaction.journal``.
"""
from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from typing import Any, Callable

from .msglog import MessageLogger
from .transport import ConnectionClosed

COMMITTED, ABORTED, COMPENSATION_FAILED = "COMMITTED", "ABORTED", "COMPENSATION_FAILED"

Action = Callable[[dict], Any]
Compensation = Callable[[dict], Any]


@dataclass
class Step:
    name: str
    action: Action                       # action(ctx) -> any result; may store values in ctx
    compensate: Compensation | None = None   # compensate(ctx); must be idempotent


class NotDelivered(OSError):
    """The request never reached the node (the connection could not be opened): the step did nothing.

    Raised by the caller of a step; a refused connection and a connect *timeout* look different per
    operating system (Windows often times out instead of refusing), so the caller classifies them here
    instead of the saga guessing from the exception type.
    """


def is_ambiguous(exc: Exception) -> bool:
    """True if the failed step may still have taken effect (the reply was lost, not the request)."""
    if isinstance(exc, (NotDelivered, ConnectionRefusedError)):
        return False
    return isinstance(exc, (OSError, ConnectionClosed))


class TransactionAborted(Exception):
    """A step failed; the steps that had succeeded were compensated (see ``state``)."""

    def __init__(self, txn_id: str, step: str, cause: Exception, state: str,
                 compensated: list[str], stuck: list[str]):
        super().__init__(f"transaction {txn_id} aborted at step '{step}': {cause}")
        self.txn_id, self.step, self.cause, self.state = txn_id, step, cause, state
        self.compensated, self.stuck = compensated, stuck


class Transaction:
    def __init__(self, logger: MessageLogger, txn_id: str | None = None,
                 compensation_retries: int = 3, retry_delay: float = 0.2):
        self.logger = logger
        self.txn_id = txn_id or "T-" + uuid.uuid4().hex[:8]
        self.compensation_retries, self.retry_delay = compensation_retries, retry_delay
        self.state = "NEW"
        self.journal: list[dict] = []

    # ------------------------------------------------------------ journal

    def _log(self, event: str, note: str, **extra) -> None:
        lc = self.logger.info(f"TXN {self.txn_id} {note}",
                              txn={"id": self.txn_id, "event": event, **extra})
        self.journal.append({"lc": lc, "event": event, "note": note, **extra})

    # ------------------------------------------------------------ run

    def run(self, steps: list[Step], ctx: dict | None = None) -> dict:
        """Run all steps. Returns the context on commit; raises TransactionAborted otherwise."""
        ctx = {} if ctx is None else ctx
        ctx["txn_id"] = self.txn_id
        self.state = "ACTIVE"
        self._log("begin", f"BEGIN ({' -> '.join(s.name for s in steps)})")
        done: list[Step] = []
        for step in steps:
            try:
                step.action(ctx)
            except Exception as exc:  # noqa: BLE001 - any failure aborts the saga
                self._log("step-failed", f"step '{step.name}' FAILED: {type(exc).__name__}: {exc}",
                          step=step.name)
                to_undo = list(done)
                if is_ambiguous(exc) and step.compensate is not None:
                    to_undo.append(step)          # outcome unknown: undo it too
                compensated, stuck = self._compensate(to_undo, ctx)
                self.state = COMPENSATION_FAILED if stuck else ABORTED
                self._log("abort", f"{self.state}: compensated {compensated}, stuck {stuck}",
                          step=step.name, compensated=compensated, stuck=stuck)
                raise TransactionAborted(self.txn_id, step.name, exc, self.state, compensated, stuck) from exc
            done.append(step)
            self._log("step-ok", f"step '{step.name}' ok", step=step.name)
        self.state = COMMITTED
        self._log("commit", "COMMITTED")
        return ctx

    def _compensate(self, steps: list[Step], ctx: dict) -> tuple[list[str], list[str]]:
        compensated, stuck = [], []
        for step in reversed(steps):                 # undo in reverse order
            if step.compensate is None:
                continue
            for attempt in range(1, self.compensation_retries + 1):
                try:
                    step.compensate(ctx)
                    compensated.append(step.name)
                    self._log("compensated", f"compensated '{step.name}'", step=step.name)
                    break
                except Exception as exc:  # noqa: BLE001
                    self._log("compensation-retry",
                              f"compensation of '{step.name}' failed (attempt {attempt}/"
                              f"{self.compensation_retries}): {type(exc).__name__}: {exc}", step=step.name)
                    if attempt < self.compensation_retries:
                        time.sleep(self.retry_delay)
            else:
                stuck.append(step.name)
        return compensated, stuck
