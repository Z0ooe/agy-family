#!/usr/bin/env python3
"""Receive encrypted agy-family webhooks and forward them to the existing QQ bot."""

import argparse
import base64
import json
import os
import re
import sys
import threading
import time
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Callable

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

AAD = b"agy-family-qq-v1"
MAX_BODY = 16_384
MAX_IVS = 4096
MAX_WORKERS = 16
MAX_INFLIGHT = 32
SendFn = Callable[[str], dict]


class BoundedThreadingHTTPServer(HTTPServer):
    request_queue_size = 32

    def __init__(self, server_address, RequestHandlerClass):
        super().__init__(server_address, RequestHandlerClass)
        self._slots = threading.BoundedSemaphore(MAX_INFLIGHT)
        self._pool = ThreadPoolExecutor(max_workers=MAX_WORKERS, thread_name_prefix="qq-relay")

    def process_request_thread(self, request, client_address):
        try:
            self.finish_request(request, client_address)
        except Exception:
            self.handle_error(request, client_address)
        finally:
            self.shutdown_request(request)
            self._slots.release()

    def process_request(self, request, client_address):
        if not self._slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            self._pool.submit(self.process_request_thread, request, client_address)
        except Exception:
            self.shutdown_request(request)
            self._slots.release()

    def server_close(self):
        super().server_close()
        self._pool.shutdown(wait=False, cancel_futures=True)


class Relay:
    def __init__(self, key: bytes, send_fn: SendFn, *, echo: bool = False):
        self.cipher = AESGCM(key)
        self.send_fn = send_fn
        self.echo = echo
        self._seen: OrderedDict[bytes, float] = OrderedDict()
        self._lock = threading.Lock()

    def _consume(self, iv: bytes, ts: int) -> None:
        # Reserve before sending. Concurrent deliveries and retries after a
        # downstream failure must never submit a second copy of this packet.
        with self._lock:
            if type(ts) is not int or abs(time.time_ns() // 1_000_000 - ts) > 60_000:
                raise ValueError
            now = time.monotonic()
            while self._seen and next(iter(self._seen.values())) < now - 120:
                self._seen.popitem(last=False)
            if iv in self._seen or len(self._seen) >= MAX_IVS:
                raise ValueError
            self._seen[iv] = now

    def _decrypt(self, body: bytes) -> str:
        packet = json.loads(body.decode("utf-8"))
        if not isinstance(packet, dict) or type(packet.get("v")) is not int or packet["v"] != 1:
            raise ValueError
        iv = base64.b64decode(packet["iv"], validate=True)
        ct = base64.b64decode(packet["ct"], validate=True)
        if len(iv) != 12:
            raise ValueError
        plaintext = self.cipher.decrypt(iv, ct, AAD)
        data = json.loads(plaintext.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError
        self._consume(iv, data["ts"])
        title, message = data.get("title", ""), data.get("message", "")
        if not isinstance(title, str) or not isinstance(message, str):
            raise ValueError
        return "\n".join(part for part in (title, message) if part.strip())

    def receive(self, body: bytes) -> tuple[int, dict]:
        try:
            text = self._decrypt(body)
        except (InvalidTag, ValueError, KeyError, TypeError, RecursionError):
            return 403, {"ok": False, "error": "forbidden"}
        if not text:
            return 400, {"ok": False, "error": "empty message"}
        try:
            result = self.send_fn(text)
            if result.get("ok"):
                response = {"ok": True, "id": result.get("id")}
                if self.echo:
                    response["echo"] = text
                return 200, response
            error = str(result.get("error") or "qq_send_failed")[:240]
        except Exception:
            # Never expose an exception containing credentials or request data.
            error = "qq_send_failed"
        return 502, {"ok": False, "error": error}


class Handler(BaseHTTPRequestHandler):
    def setup(self):
        self.request.settimeout(5.0)
        super().setup()

    def log_message(self, format, *args):
        pass

    def _reply(self, status, payload):
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def send_error(self, code, message=None, explain=None):
        # BaseHTTPRequestHandler defaults to 501 for unknown HTTP methods.
        if code == 501:
            return self._reply(405, {"ok": False, "error": "method not allowed"})
        self._reply(code, {"ok": False, "error": "bad request"})

    def do_GET(self):
        if self.path == "/healthz":
            return self._reply(200, {"ok": True})
        if self.path == "/agy-family-qq":
            return self._reply(405, {"ok": False, "error": "method not allowed"})
        self._reply(404, {"ok": False, "error": "not found"})

    def do_POST(self):
        if self.path != "/agy-family-qq":
            return self._reply(404, {"ok": False, "error": "not found"})
        lengths = self.headers.get_all("Content-Length", [])
        if ("Transfer-Encoding" in self.headers or len(lengths) != 1
                or not re.fullmatch(r"[0-9]+", lengths[0])):
            return self._reply(400, {"ok": False, "error": "invalid content length"})
        digits = lengths[0].lstrip("0")
        if not digits:
            return self._reply(400, {"ok": False, "error": "invalid content length"})
        if len(digits) > 5 or int(digits) > MAX_BODY:
            return self._reply(413, {"ok": False, "error": "payload too large"})
        length = int(digits)
        try:
            body = self.rfile.read(length)
        except TimeoutError:
            return self._reply(400, {"ok": False, "error": "incomplete body"})
        if len(body) != length:
            return self._reply(400, {"ok": False, "error": "incomplete body"})
        self._reply(*self.server.relay.receive(body))


def create_server(send_fn: SendFn | None = None, *, self_test_echo: bool = False) -> BoundedThreadingHTTPServer:
    key_hex = os.environ.get("QQ_RELAY_KEY", "").strip()
    if not re.fullmatch(r"[0-9a-fA-F]{64}", key_hex):
        raise ValueError("QQ_RELAY_KEY must be 64 hexadecimal characters")
    bind = os.environ.get("AGY_QQ_RELAY_BIND", "0.0.0.0")
    port = int(os.environ.get("AGY_QQ_RELAY_PORT", "2095"))
    if self_test_echo:
        def send_fn(text):
            return {"ok": True, "id": "echo-1", "echo": text}
    elif send_fn is None:
        sys.path.insert(0, os.environ.get("AGY_QQ_SENTINEL_ROOT", "/opt/okx-short-sentinel"))
        from sentinel.qq_bridge import QQBridge
        send_fn = QQBridge(http_timeout=6.0).send

    server = BoundedThreadingHTTPServer((bind, port), Handler)
    server.relay = Relay(bytes.fromhex(key_hex), send_fn, echo=self_test_echo)
    return server


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--self-test-echo", action="store_true", help="Echo locally instead of sending to QQ")
    parser.add_argument("--print-port", action="store_true", help="Print the bound TCP port on startup")
    args = parser.parse_args()
    try:
        server = create_server(self_test_echo=args.self_test_echo)
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
    with server:
        if args.print_port:
            print(server.server_port, flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
