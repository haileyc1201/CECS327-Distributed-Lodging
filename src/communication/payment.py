"""Payment node: JSON-RPC server with idempotent charge / refund, keyed by transaction id.

    payment.charge  {txn_id, amount, card_last4}   charge once; repeating the same txn_id is a no-op
    payment.refund  {txn_id}                       undo a charge; refunding twice (or nothing) is a no-op
    payment.list    {}                             every payment and its status

Idempotency is what makes the booking saga safe to retry (see transaction.py):
a charge whose reply was lost can be repeated or refunded without double effects.
A card ending in ``0000`` is always declined (mock fraud check, as in the
Milestone 1 payment service).
"""
from __future__ import annotations

import threading

from .rpc import RPCError, RPCServer

DECLINED_CARD = "0000"


class PaymentNode(RPCServer):
    def __init__(self, host: str = "127.0.0.1", port: int = 6003, name: str = "payment-rpc"):
        super().__init__(name, host, port)
        self.payments: dict[str, dict] = {}       # txn_id -> {txn_id, amount, card_last4, status}
        self._lock = threading.Lock()
        self.register("payment.charge", self.charge)
        self.register("payment.refund", self.refund)
        self.register("payment.list", self.list_payments)

    def charge(self, txn_id: str, amount: float, card_last4: str):
        with self._lock:
            existing = self.payments.get(txn_id)
            if existing is not None:                       # retry of the same transaction
                if existing["status"] == "refunded":
                    raise RPCError(409, "Transaction already refunded", {"txn_id": txn_id})
                return dict(existing)
            if str(card_last4) == DECLINED_CARD:
                raise RPCError(402, "Card declined", {"txn_id": txn_id})
            if float(amount) <= 0:
                raise RPCError(400, "Invalid amount", {"amount": amount})
            payment = {"txn_id": txn_id, "amount": round(float(amount), 2),
                       "card_last4": str(card_last4), "status": "charged"}
            self.payments[txn_id] = payment
            self.logger.info(f"charged ${payment['amount']:.2f} for {txn_id}")
            return dict(payment)

    def refund(self, txn_id: str):
        with self._lock:
            payment = self.payments.get(txn_id)
            if payment is None:                            # nothing was charged: nothing to undo
                self.payments[txn_id] = {"txn_id": txn_id, "amount": 0.0, "card_last4": "", "status": "refunded"}
                return {"txn_id": txn_id, "status": "refunded", "was_charged": False}
            was_charged = payment["status"] == "charged"
            payment["status"] = "refunded"
            if was_charged:
                self.logger.info(f"refunded ${payment['amount']:.2f} for {txn_id}")
            return {"txn_id": txn_id, "status": "refunded", "was_charged": was_charged}

    def list_payments(self):
        with self._lock:
            return [dict(p) for p in self.payments.values()]
