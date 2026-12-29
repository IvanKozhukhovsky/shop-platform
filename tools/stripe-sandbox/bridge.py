"""Loopback-only HTTPS callback and Stripe.js handoff for one test session."""
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import secrets
import ssl
import subprocess
from threading import Lock, Thread
import time

from relay import Relay, account, cli_env
from stack import HERE, api, check, request, wait

WEBHOOK = "/api/v1/payments/webhooks/stripe"
AUTHORIZED = "payment_intent.amount_capturable_updated"
EVENTS = (AUTHORIZED, "payment_intent.succeeded", "payment_intent.payment_failed",
          "payment_intent.canceled", "refund.created", "refund.updated", "refund.failed")
CSP = ("default-src 'none'; script-src 'self' https://js.stripe.com https://*.js.stripe.com; "
       "style-src 'self'; connect-src 'self' https://api.stripe.com; "
       "frame-src https://js.stripe.com https://*.js.stripe.com https://hooks.stripe.com; "
       "base-uri 'none'; frame-ancestors 'none'; form-action 'none'")


def test_profile():
    check(not any(os.environ.get(name) for name in ("CI", "GITHUB_ACTIONS", "GITLAB_CI", "BUILDKITE")),
          "external sandbox disabled in CI")
    key = os.getenv("SHOP_SANDBOX_PUBLISHABLE_KEY", "")
    check(not key or key.startswith("pk_test_"), "only a Stripe test publishable key is allowed")
    return account(), key


class Handler(BaseHTTPRequestHandler):
    timeout = 10

    def log_message(self, *args):
        pass  # redirect query strings can contain a client_secret

    def reply(self, status, data=b"", mime="text/plain", extra=None):
        self.send_response(status)
        for header, value in {"Content-Type": mime, "Cache-Control": "no-store",
                              "Referrer-Policy": "no-referrer", "X-Content-Type-Options": "nosniff",
                              "Content-Security-Policy": CSP, **(extra or {})}.items():
            self.send_header(header, value)
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        b = self.server.bridge
        if self.headers.get("Host") != b.host:
            return self.reply(403)
        if self.path.startswith("/?"):
            return self.reply(303, extra={"Location": "/"})
        if self.path == "/sandbox/action":
            if not any(secrets.compare_digest(part.strip(), "__Host-sandbox=" + b.session)
                       for part in self.headers.get("Cookie", "").split(";")):
                return self.reply(401)
            try:
                return self.reply(200, json.dumps(b.action()).encode(), "application/json")
            except (RuntimeError, OSError, ValueError):
                return self.reply(503)
        files = {"/": ("index.html", "text/html; charset=utf-8"),
                 "/app.js": ("app.js", "text/javascript"), "/style.css": ("style.css", "text/css")}
        if self.path not in files:
            return self.reply(404)
        path, mime = files[self.path]
        self.reply(200, (HERE / "web" / path).read_bytes(), mime)

    def do_POST(self):
        b = self.server.bridge
        if self.headers.get("Host") != b.host:
            return self.reply(403)
        length = self.headers.get("Content-Length", "")
        if not length.isdigit() or len(length) > 7 or int(length) > 1 << 20:
            return self.reply(400)
        raw = self.rfile.read(int(length))
        if self.path == "/sandbox/session":
            with b.lock:
                if not b.ticket or not secrets.compare_digest(raw, ("ticket=" + b.ticket).encode()):
                    return self.reply(403)
                b.ticket = None
                cookie = "__Host-sandbox=" + b.session + "; Path=/; Secure; HttpOnly; SameSite=Lax"
            return self.reply(303, extra={"Location": "/", "Set-Cookie": cookie})
        if self.path != WEBHOOK:
            return self.reply(404)
        try:
            status = b.deliver(raw, self.headers.get("Stripe-Signature", ""))
        except (ValueError, KeyError, TypeError):
            status = 400
        except OSError:
            status = 503
        self.reply(status)


class Bridge:
    def __init__(self, private, real=False):
        self.real, self.private = real, private
        self.token, self.gateway, self.order = "", "", ""
        self.signing = ""
        self.session = secrets.token_hex(32)
        self.ticket = None
        self.lock = Lock()
        self.suppress, self.dropped, self.replayed = set(), set(), set()
        self.listener = None
        self.known, self.known_orders, self.receipts = set(), set(), set()
        self.key = secrets.token_hex(32)
        self.owner, self.public = test_profile() if real else ("", "pk_test_stub")
        self.relay = None
        if not real:
            self.signing = secrets.token_hex(32)

    def __enter__(self):
        # Allow a trusted local certificate (with IP SAN 127.0.0.1) for a real browser.
        self.cert = self.private / "cert.pem"
        key = self.private / "cert.key"
        if self.real and os.getenv("SHOP_SANDBOX_TLS_CERT"):
            self.cert = Path(os.environ["SHOP_SANDBOX_TLS_CERT"])
            key = Path(os.environ["SHOP_SANDBOX_TLS_KEY"])
        else:
            subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                            "-keyout", key, "-out", self.cert, "-subj", "/CN=127.0.0.1",
                            "-addext", "subjectAltName=IP:127.0.0.1"], check=True, capture_output=True)
        self.client = ssl.create_default_context(cafile=str(self.cert))
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(self.cert, key)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.handle_error = lambda *_: None  # never print request data
        self.server.bridge = self
        self.server.socket = tls.wrap_socket(self.server.socket, server_side=True, do_handshake_on_connect=False)
        self.host = "127.0.0.1:" + str(self.server.server_port)
        self.origin = "https://" + self.host
        Thread(target=self.server.serve_forever, daemon=True).start()
        return self

    def listen(self):
        check(self.real, "offline mode cannot start Stripe CLI")
        # The CLI signs forwarded events. Keep its output (including whsec) off the terminal.
        self.relay = Relay(self.owner, self.private / "stripe.sock", self.key, self.origin)
        env = cli_env()
        env["SSL_CERT_FILE"] = str(self.cert)
        self.listener = subprocess.Popen(
            ["stripe", "listen", "--events", ",".join(EVENTS), "--forward-to", self.origin + WEBHOOK],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env)

        def drain():
            for line in self.listener.stdout:
                if match := re.search(rb"whsec_[A-Za-z0-9]+", line):
                    self.signing = match[0].decode()
        Thread(target=drain, daemon=True).start()
        wait(lambda: self.signing, "Stripe CLI listener (check stripe login and network)", 30)

    def __exit__(self, *exc):
        if self.listener:
            self.listener.terminate()
            try:
                self.listener.wait(5)
            except subprocess.TimeoutExpired:
                self.listener.kill()
                self.listener.wait()
        if self.relay:
            self.relay.close()
        self.server.shutdown()
        self.server.server_close()

    def action(self):
        order = api(self.gateway + "/api/v1/orders/" + self.order, token=self.token)
        result = dict(status=order.get("payment_status", "pending"), order_status=order["status"],
                      amount_cents=order["total_cents"], currency=order["currency"],
                      publishable_key=self.public)
        if result["status"] == "requires_action" and not order.get("cancellation_pending"):
            if order.get("next_action_url"):
                result["next_action_url"] = order["next_action_url"]
            else:
                result["client_secret"] = order["client_secret"]
        return result

    def deliver(self, raw, signature):
        # Filter unrelated account events. Payments still verifies the original bytes and signature.
        event = json.loads(raw)
        obj = event["data"]["object"]
        if event.get("livemode") is not False or obj.get("livemode", False) is not False:
            return 400
        ref = obj.get("payment_intent") or obj["id"]
        own_order = (obj.get("metadata") or {}).get("order_id") in self.known_orders
        if (ref not in self.known and not own_order) or event.get("type") not in EVENTS:
            return 204
        if ref in self.suppress and event["type"] == AUTHORIZED:
            # Withhold a verified delivery. Bad signatures cannot satisfy this scenario.
            fields = [part.strip().partition("=") for part in signature.split(",")]
            ts = next((v for k, _, v in fields if k == "t"), "")
            if not ts.isdigit() or abs(int(ts) - time.time()) > 300:
                return 400
            digest = hmac.new(self.signing.encode(), ts.encode() + b"." + raw, hashlib.sha256)
            if not any(hmac.compare_digest(digest.hexdigest(), v) for k, _, v in fields if k == "v1"):
                return 400
            self.dropped.add(ref)
            return 204
        headers = {"Stripe-Signature": signature, "Content-Type": "application/json"}
        status, _ = request(self.gateway + WEBHOOK, raw, headers)
        # The CLI forwards once. Like Stripe, retry a transient rejection if
        # the signed event raced the local commit of an active command.
        for delay in (.25, .5, 1, 2):
            if status != 503:
                break
            time.sleep(delay)
            status, _ = request(self.gateway + WEBHOOK, raw, headers)
        if self.real:
            print("Webhook", event["type"], "HTTP", status, flush=True)
        if status == 204 and event["type"] == "payment_intent.succeeded":
            self.receipts.add(ref)
        if status == 204 and event["type"] == AUTHORIZED:
            status, _ = request(self.gateway + WEBHOOK, raw, headers)
            if status == 204:
                self.replayed.add(ref)
        return status

    def simulate(self, obj):
        check(not self.real, "simulation requires the local double")
        raw = json.dumps({"type": AUTHORIZED, "livemode": False, "data": {"object": obj}}).encode()
        ts = str(int(time.time()))
        mac = hmac.new(self.signing.encode(), ts.encode() + b"." + raw, hashlib.sha256)
        for signature, expected in [("invalid", 400), (mac.hexdigest(), 204)]:
            code, _ = request(self.origin + WEBHOOK, raw,
                              {"Stripe-Signature": f"t={ts},v1={signature}"}, self.client)
            check(code == expected, f"unexpected webhook HTTP {code}")
