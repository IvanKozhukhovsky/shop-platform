"""Forward only this run's test operations through the authenticated Stripe CLI.

The container runs only forward(). The host owns the Unix socket and CLI
session. No account credentials are copied from the CLI into the container.
"""
import base64
from http.server import BaseHTTPRequestHandler
import json
import os
import re
import secrets
import select
import socket
import socketserver
import subprocess
import threading
from urllib.parse import parse_qsl

METHODS = {"pm_card_visa", "pm_card_chargeDeclined", "pm_card_authenticationRequired"}
REF = re.compile(r"/v1/(?:payment_intents/pi_[a-zA-Z0-9_]+|refunds/re_[a-zA-Z0-9_]+)")
UUID = re.compile(r"[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}")


def cli_env():
    # Preserve access to the desktop's session store but never override its
    # selected account, mode or endpoint with ambient Stripe variables.
    return {k: v for k, v in os.environ.items() if not k.startswith("STRIPE_")}


def account():
    result = subprocess.run(["stripe", "whoami", "--format", "json"], env=cli_env(),
                            capture_output=True, timeout=15)
    if result.returncode:
        raise RuntimeError("Stripe CLI needs whoami support and a current test session (stripe login)")
    user = json.loads(result.stdout)
    if user.get("mode") != "test" or user.get("authorized") is not True or not user.get("account_id"):
        raise RuntimeError("Stripe requires an authorized test account")
    return user["account_id"]


def run_cli(args):
    # CLI can exit successfully on an API error. Preserve the actual HTTP
    # status, including declines and idempotency conflicts, from --show-headers.
    result = subprocess.run(["stripe", *args, "--show-headers", "--color", "off"],
                            env=cli_env(), capture_output=True, timeout=7)
    status = re.findall(rb"^< HTTP(?:/[0-9.]+)? (\d{3})\b", result.stderr, re.M)
    if not status:
        raise RuntimeError("missing Stripe status")
    code = int(status[-1])
    obj = json.loads(result.stdout)
    if not isinstance(obj, dict) or obj.get("livemode", False) is not False:
        raise RuntimeError("unexpected Stripe mode")
    return code, obj


class Relay:
    def __init__(self, owner, path, password, origin):
        self.owner, self.origin = owner, origin
        self.auth = "Basic " + base64.b64encode((password + ":").encode()).decode()
        self.refs = set()
        self.path = path
        self.server = socketserver.ThreadingUnixStreamServer(str(path), Endpoint)
        self.server.relay = self
        self.server.handle_error = lambda *_: None
        path.chmod(0o600)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def call(self, method, path, payload=b"", key=""):
        args = [method.lower(), path]
        if method == "GET":
            if payload or not REF.fullmatch(path) or path.rsplit("/", 1)[1] not in self.refs:
                return 403, {}
        elif method == "POST" and UUID.fullmatch(key):
            args.extend(["--idempotency", key, "--confirm"])
            pairs = parse_qsl(payload.decode(), strict_parsing=True, keep_blank_values=True)
            fields = dict(pairs)
            if len(fields) != len(pairs):
                return 403, {}
            payment_id = fields.get("metadata[internal_payment_id]", "")
            if path == "/v1/payment_intents":
                expected = {"metadata[order_id]", "metadata[internal_payment_id]", "amount", "currency",
                            "payment_method", "confirm", "capture_method", "return_url"}
                if (set(fields) - {"use_stripe_sdk"} != expected or not UUID.fullmatch(payment_id)
                        or not UUID.fullmatch(fields["metadata[order_id]"])
                        or fields["payment_method"] not in METHODS or fields["amount"] != "2500"
                        or fields["currency"] != "usd" or fields["capture_method"] != "manual"
                        or fields["confirm"] != "true" or fields["return_url"] != self.origin + "/"
                        or fields.get("use_stripe_sdk", "true") != "true"):
                    return 403, {}
            elif path == "/v1/refunds":
                if (set(fields) != {"payment_intent", "metadata[internal_payment_id]"}
                        or not fields["payment_intent"].startswith("pi_")
                        or fields["payment_intent"] not in self.refs or not UUID.fullmatch(payment_id)):
                    return 403, {}
            else:
                match = re.fullmatch(r"/v1/payment_intents/(pi_[a-zA-Z0-9_]+)/(capture|cancel)", path)
                if fields or not match or match[1] not in self.refs:
                    return 403, {}
            for name, value in fields.items():
                args.extend(["--data", name + "=" + value])
        else:
            return 403, {}
        if account() != self.owner:
            raise RuntimeError("test account changed")
        code, obj = run_cli(args)
        if code == 200:
            self.refs.add(obj["id"])
        elif code not in (402, 409):
            print("Stripe CLI returned HTTP", code, flush=True)
        return code, obj


class Endpoint(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        relay = self.server.relay
        code, obj = 403, {}
        try:
            size = int(self.headers.get("Content-Length", 0))
            if 0 <= size <= 16384 and secrets.compare_digest(self.headers.get("Authorization", ""), relay.auth):
                code, obj = relay.call(self.command, self.path, self.rfile.read(size),
                                       self.headers.get("Idempotency-Key", ""))
        except (ValueError, OSError, subprocess.TimeoutExpired, RuntimeError, KeyError):
            code, obj = 503, {}
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(obj).encode())

    do_POST = do_GET


class Forward(socketserver.BaseRequestHandler):
    def handle(self):
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as upstream:
            upstream.connect("/run/stripe.sock")
            while True:
                ready, _, _ = select.select([self.request, upstream], [], [], 20)
                if not ready:
                    return
                for src in ready:
                    data = src.recv(65536)
                    if not data:
                        return
                    (upstream if src is self.request else self.request).sendall(data)


if __name__ == "__main__":
    with socketserver.ThreadingTCPServer(("0.0.0.0", 8088), Forward) as server:
        server.serve_forever()
