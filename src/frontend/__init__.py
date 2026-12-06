"""Rudimentary web frontend for the Milestone 5 system.

    gateway   - a small HTTP JSON gateway (standard library only) that turns browser requests into
                JSON-RPC calls on the real nodes: the property replicas, the reservation node and
                the payment node. It also serves the static page in ``static/``.
    __main__  - ``python3 -m src.frontend`` starts every node as its own process and then the gateway.
"""
