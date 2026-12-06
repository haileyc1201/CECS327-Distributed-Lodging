"""HTTP JSON gateway between a browser and the lodging nodes (standard library only).

Every endpoint is a thin wrapper around a JSON-RPC call on a running node, nothing is mocked:

    GET  /api/properties              property.list         (property replicas, through the primary)
    GET  /api/availability?id=101     availability.check    (property replicas)
    POST /api/holds                   property.hold         {property_id}             -> new txn id
    POST /api/holds/release           property.release      {property_id, txn_id}
    POST /api/bookings                reservation.book_paid {property_id, guest_name, nights, card_last4}
    GET  /api/bookings                reservation.list
    GET  /api/status                  reservation.status + reservation.faults, replica.status of every
                                      property replica, payment.list

Property calls go through a PropertyReplicaSet (replication.py), the same client the reservation node
uses, so the page keeps working when the primary replica is killed: the gateway fails over and retries.

    python3 -m src.frontend.gateway [--port 8080]      # nodes already running (see src/frontend/__main__.py)
"""
from __future__ import annotations

import argparse
import json
import mimetypes
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from ..communication.msglog import MessageLogger
from ..communication.replication import PropertyReplicaSet, default_replicas
from ..communication.rpc import RPCClient, RPCError
from ..communication.services import PORTS

STATIC = Path(__file__).resolve().parent / "static"
HOST = "127.0.0.1"


class Gateway:
    """The calls behind the HTTP endpoints. One instance is shared by every request thread."""

    def __init__(self, replicas: dict[str, tuple[str, int]] | None = None,
                 reservation_addr=(HOST, PORTS["reservation"]), payment_addr=(HOST, PORTS["payment"]),
                 timeout: float = 3.0):
        self.logger = MessageLogger("web-gateway")
        self.replicas = dict(replicas or default_replicas())
        self.props = PropertyReplicaSet("web-gateway", self.replicas, self.logger, timeout=timeout)
        self.reservation_addr, self.payment_addr, self.timeout = reservation_addr, payment_addr, timeout

    def _rpc(self, addr, method: str, **params):
        with RPCClient("web-gateway", addr[0], addr[1], timeout=self.timeout, logger=self.logger) as c:
            return c.call(method, **params)

    # property data (replicated)
    def properties(self):
        return self.props.call("property.list")

    def availability(self, property_id):
        return self.props.call("availability.check", property_id=int(property_id))

    def hold(self, property_id):
        txn_id = "H-" + uuid.uuid4().hex[:8]
        prop = self.props.call("property.hold", property_id=int(property_id), txn_id=txn_id)
        return {"txn_id": txn_id, "property": prop}

    def release(self, property_id, txn_id):
        return self.props.call("property.release", property_id=int(property_id), txn_id=str(txn_id))

    # reservation node
    def book(self, property_id, guest_name="Guest", nights=1, card_last4="4242"):
        return self._rpc(self.reservation_addr, "reservation.book_paid", property_id=int(property_id),
                         guest_name=str(guest_name or "Guest"), nights=int(nights), card_last4=str(card_last4))

    def bookings(self):
        return self._rpc(self.reservation_addr, "reservation.list")

    def status(self):
        out = {"gateway": {"property_primary": self.props.primary, "failovers": list(self.props.failovers)}}
        try:
            out["reservation"] = self._rpc(self.reservation_addr, "reservation.status")
            out["faults"] = self._rpc(self.reservation_addr, "reservation.faults")[-15:]
        except (OSError, RPCError) as exc:
            out["reservation"], out["faults"] = {"error": str(exc)}, []
        out["replicas"] = []
        for name, addr in self.replicas.items():
            try:
                st = self._rpc(addr, "replica.status")
            except (OSError, RPCError) as exc:
                st = {"name": name, "role": "down", "error": type(exc).__name__}
            out["replicas"].append({**st, "port": addr[1]})
        try:
            out["payments"] = self._rpc(self.payment_addr, "payment.list")
        except (OSError, RPCError) as exc:
            out["payments"] = {"error": str(exc)}
        return out


def make_handler(gw: Gateway):
    class Handler(BaseHTTPRequestHandler):
        server_version = "LodgingGateway/1.0"

        def log_message(self, fmt, *args):          # keep the console quiet, the nodes log every call
            pass

        def _send(self, code: int, body: bytes, ctype: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _json(self, code: int, data) -> None:
            self._send(code, json.dumps(data).encode(), "application/json")

        def _run(self, fn, *args, **kwargs) -> None:
            try:
                self._json(200, fn(*args, **kwargs))
            except RPCError as e:
                code = e.code if 400 <= int(e.code) < 600 else 502
                self._json(code, {"error": e.message, "code": e.code, "data": e.data})
            except (OSError, ConnectionError) as e:
                self._json(503, {"error": f"node unreachable: {e}"})
            except (KeyError, ValueError, TypeError) as e:
                self._json(400, {"error": f"bad request: {e}"})

        def _body(self) -> dict:
            n = int(self.headers.get("Content-Length") or 0)
            return json.loads(self.rfile.read(n) or b"{}") if n else {}

        def do_GET(self):
            url = urlparse(self.path)
            q = {k: v[0] for k, v in parse_qs(url.query).items()}
            routes = {"/api/properties": gw.properties, "/api/bookings": gw.bookings, "/api/status": gw.status}
            if url.path in routes:
                return self._run(routes[url.path])
            if url.path == "/api/availability":
                return self._run(lambda: gw.availability(q["id"]))
            name = "index.html" if url.path in ("/", "") else url.path.lstrip("/")
            path = (STATIC / name).resolve()
            if STATIC not in path.parents or not path.is_file():
                return self._json(404, {"error": "not found"})
            self._send(200, path.read_bytes(), mimetypes.guess_type(path.name)[0] or "application/octet-stream")

        def do_POST(self):
            try:
                body = self._body()
            except ValueError:
                return self._json(400, {"error": "body must be JSON"})
            path = urlparse(self.path).path
            if path == "/api/holds":
                return self._run(lambda: gw.hold(body["property_id"]))
            if path == "/api/holds/release":
                return self._run(lambda: gw.release(body["property_id"], body["txn_id"]))
            if path == "/api/bookings":
                return self._run(lambda: gw.book(body["property_id"], body.get("guest_name", "Guest"),
                                                 body.get("nights", 1), body.get("card_last4", "4242")))
            self._json(404, {"error": "not found"})

    return Handler


def serve(port: int = 8080, host: str = HOST, gw: Gateway | None = None) -> ThreadingHTTPServer:
    httpd = ThreadingHTTPServer((host, port), make_handler(gw or Gateway()))
    httpd.daemon_threads = True
    return httpd


def main() -> None:
    ap = argparse.ArgumentParser(prog="python3 -m src.frontend.gateway")
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--host", default=HOST)
    args = ap.parse_args()
    httpd = serve(args.port, args.host)
    print(f"gateway on http://{args.host}:{args.port}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        httpd.server_close()


if __name__ == "__main__":
    main()
