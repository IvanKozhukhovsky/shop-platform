"""Offline by default. --stripe opts into Stripe TEST mode on a trusted workstation."""
import argparse
import json
from pathlib import Path
import re
import secrets
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
import uuid

from bridge import Bridge
from stack import Stack, api, check, request, wait


class Suite:
    def __init__(self, stack, bridge):
        self.stack, self.bridge = stack, bridge
        account = {"email": "buyer@example.com", "password": secrets.token_hex(20)}
        api(stack.base + "/auth/register", account)
        bridge.token = api(stack.base + "/auth/login", account)["access_token"]
        self.product = self.buyer("/products", {"sku": "demo", "name": "Cup",
                                               "price_cents": 1250, "enabled": True})["id"]
        self.buyer("/stocks/adjust", {"product_id": self.product, "delta": 10}, "initial-stock")

    def buyer(self, path, data=None, key=""):
        return api(self.stack.base + "/api/v1" + path, data, self.bridge.token, key)

    def create(self, method):
        key = uuid.uuid4().hex
        data = {"items": [{"product_id": self.product, "qty": 2}],
                "currency": "USD", "payment_method": method}
        order = str(uuid.UUID(self.buyer("/orders", data, key)["id"]))
        self.bridge.known_orders.add(order)
        check(self.buyer("/orders", data, key)["id"] == order, "checkout duplicated")
        self.bridge.order = order
        self.path = "/orders/" + order

    def status(self, order, payment, timeout=55):
        def ready():
            row = self.buyer(self.path)
            check(row["total_cents"] == 2500 and row["currency"] == "USD", "wrong order amount")
            if row["status"] == order and row.get("payment_status") == payment:
                return row
            check(row["status"] not in ("failed", "cancelled"), "unexpected terminal order status")
        return wait(ready, f"order {order}/{payment}", timeout)

    def payment_field(self, field):
        check(field in ("transaction_id", "refund_id"), "unknown reference")
        ref = self.stack.sql(f"SELECT {field} FROM payments.payments WHERE order_id='{self.bridge.order}'")
        check(re.fullmatch(r"(pi|re)_[a-zA-Z0-9_]+", ref), "missing or duplicated provider reference")
        return ref

    def provider(self, ref, status):
        path = ("/v1/payment_intents/" if ref.startswith("pi_") else "/v1/refunds/") + ref
        if self.bridge.real:
            code, obj = self.bridge.relay.call("GET", path)
            check(code == 200, f"cannot read provider result, HTTP {code}")
        else:
            obj = api(self.stack.fake + path)
        # Stripe Refunds omit livemode. Check their parent PaymentIntent
        # separately in the same authenticated test session.
        test_mode = obj.get("livemode", not ref.startswith("re_")) is False
        check(obj["id"] == ref and test_mode and obj["status"] == status
              and obj["amount"] == 2500 and obj["currency"] == "usd", "provider and shop disagree")
        if status == "succeeded" and ref.startswith("pi_"):
            check(obj["amount_received"] == 2500, "wrong captured amount")
        return obj

    def balances(self, paid):
        # No local timezone dependency, even if the test crosses midnight.
        def settled():
            return self.stack.sql("""
                SELECT (SELECT qty FROM inventory.stocks),
                       (SELECT COALESCE(sum(amount_cents),0) FROM reporting.daily_sales WHERE currency='USD'),
                       (SELECT COALESCE(sum(order_count),0) FROM reporting.daily_sales WHERE currency='USD')
            """) == ("8|2500|1" if paid else "10|0|0")
        wait(settled, "inventory and reporting")

    def decline(self):
        self.create("pm_card_chargeDeclined")
        self.status("failed", "failed")
        check(self.stack.sql(f"""SELECT response_status FROM payments.idempotency_keys k
              JOIN payments.payments p ON p.id=k.payment_id
              WHERE p.order_id='{self.bridge.order}' AND k.operation='authorize'""") == "402",
              "decline did not come from Payments")
        self.balances(False)
        print("PASS decline and stock release")

    def void(self):
        # Orders captures immediately. Exercise a genuine uncaptured authorization
        # at the internal Payments boundary without creating a fictitious sale.
        def command(name, data):
            code, body = request(self.stack.payments + "/api/v1/payments/" + name, json.dumps(data).encode(),
                                 {"Content-Type": "application/json", "X-Service-Token": self.stack.payments_token,
                                  "Idempotency-Key": uuid.uuid4().hex})
            check(code == 200, f"unexpected {name} outcome HTTP {code}")
            return json.loads(body)
        self.bridge.order = str(uuid.uuid4())
        row = command("authorize", {"order_id": self.bridge.order, "amount_cents": 2500,
                                     "currency": "USD", "payment_method": "pm_card_visa"})
        check(row["status"] == "authorized", "authorization failed")
        ref = self.payment_field("transaction_id")
        try:
            self.provider(ref, "requires_capture")
        finally:
            result = command("void", {"payment_id": row["payment_id"]})
        check(result["status"] == "voided", "hold was not released")
        self.provider(ref, "canceled")
        print("PASS authorization and void")

    def challenge(self, drop):
        b = self.bridge
        self.status("pending", "requires_action")
        ref = self.payment_field("transaction_id")
        self.provider(ref, "requires_action")
        # Prevent scheduled polling from winning the race with a human or
        # the restart. Only the event (or the deliberate restart) can advance it.
        self.stack.sql("UPDATE payments.payments SET next_check_at=now()+interval '10 minutes' "
                       f"WHERE order_id='{b.order}' AND status='requires_action'")
        if drop:
            b.suppress.add(ref)
        b.known.add(ref)
        b.ticket, b.session = secrets.token_hex(32), secrets.token_hex(32)
        if b.real:
            # The one-use ticket lives in a private tmpfs file. Never put it in a URL or log.
            path = b.private / "start.html"
            path.write_text(f'<form method="post" action="{b.origin}/sandbox/session">'
                            f'<input type="hidden" name="ticket" value="{b.ticket}">'
                            '<button>Открыть локальный стенд 3-D Secure</button></form>')
            print("Откройте в локальном браузере", path.as_uri(), "и подтвердите тестовый 3-D Secure.",
                  "Адрес стенда", b.origin, flush=True)
        else:
            url = b.origin + "/sandbox/action"
            check(request(url, tls=b.client)[0] == 401, "unauthenticated challenge access")
            data = ("ticket=" + b.ticket).encode()
            for expected in (303, 403):
                check(request(b.origin + "/sandbox/session", data, tls=b.client)[0] == expected,
                      "one-use session ticket validation failed")
            code, payload = request(url, headers={"Cookie": "__Host-sandbox=" + b.session}, tls=b.client)
            check(code == 200 and json.loads(payload).get("client_secret"), "missing challenge")
            obj = api(self.stack.fake + "/complete/" + ref, {})
            b.simulate(obj)
        wait(lambda: ref in (b.dropped if drop else b.replayed), "signed Stripe event", 300 if b.real else 10)
        if drop:
            # Advance only the polling deadline in the disposable DB. The provider
            # and normal startup reconciliation must determine the actual outcome.
            self.stack.sql("UPDATE payments.payments SET next_check_at=now() "
                           f"WHERE order_id='{b.order}' AND status='requires_action'")
            self.stack.restart()

    def sale(self, challenge=False, drop=False):
        self.create("pm_card_authenticationRequired" if challenge else "pm_card_visa")
        if challenge:
            self.challenge(drop)
        self.status("confirmed", "captured")
        ref = self.payment_field("transaction_id")
        self.provider(ref, "succeeded")
        self.balances(True)
        self.buyer(self.path + "/cancel", {})
        self.status("cancelled", "refunded", 100)
        refund = self.provider(self.payment_field("refund_id"), "succeeded")
        check(refund["payment_intent"] == ref, "refund belongs to another payment")
        self.balances(False)
        if self.bridge.real and not challenge:
            wait(lambda: ref in self.bridge.receipts, "signed payment_intent.succeeded", 60)
        summary = self.stack.sql(f"""
            SELECT count(*) FILTER (WHERE event_type='payment.captured'),
                   count(*) FILTER (WHERE event_type='payment.refunded')
            FROM payments.outbox WHERE payload->>'order_id'='{self.bridge.order}'
        """)
        check(summary == "1|1", "duplicate or missing settlement events")
        scenario = "with missing webhook and restart" if drop else "with signed replay" if challenge else ""
        print("PASS", "3DS " + scenario if challenge else "card", "capture, refund and balances")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stripe", action="store_true", help="use only the default Stripe CLI test profile")
    parser.add_argument("--challenge", action="store_true", help="two manual 3DS challenges with --stripe")
    args = parser.parse_args()
    if args.challenge and not args.stripe:
        parser.error("--challenge requires --stripe, local simulation always includes the challenge")
    with TemporaryDirectory(prefix="shop-") as tmp, TemporaryDirectory(dir="/dev/shm") as private:
        with Bridge(Path(private), args.stripe) as bridge, Stack(Path(tmp)) as stack:
            print("Stripe test mode" if args.stripe else "Local Stripe double", flush=True)
            if args.stripe:
                bridge.listen()
            stack.launch(bridge)
            suite = Suite(stack, bridge)
            try:
                suite.sale()
                suite.decline()
                suite.void()
                if not args.stripe or args.challenge:
                    suite.sale(challenge=True)
                    suite.sale(challenge=True, drop=True)
                else:
                    print("SKIP interactive 3DS and webhook checks (add --challenge)")
            finally:
                stack.check_logs(bridge)
            print("PASS log checks")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(1))
    try:
        main()
    except RuntimeError as error:
        sys.exit(f"FAIL {error}")
    except Exception as error:
        # Stripe HTTP and CLI exceptions may contain credentials. Print the class only.
        sys.exit("FAIL " + type(error).__name__)
