"""Exercise the host relay using in-memory HTTP streams and a fake CLI only."""
from io import BytesIO
import json
import os
import subprocess
import unittest
from unittest.mock import Mock, patch
from urllib.parse import urlencode

from relay import Endpoint, Relay

INTENTS = "/v1/payment_intents"
REFUNDS = "/v1/refunds"
ORIGIN = "https://127.0.0.1:3333"
KEY = "00000000-0000-4000-b000-000000000001"
PAYMENT = "00000000-0000-4000-b000-000000000002"
ORDER = "00000000-0000-4000-b000-000000000003"
CREATE = {"metadata[internal_payment_id]": PAYMENT, "metadata[order_id]": ORDER,
          "amount": "2500", "currency": "usd", "payment_method": "pm_card_visa",
          "capture_method": "manual", "confirm": "true", "return_url": ORIGIN + "/"}
REFUND = {"payment_intent": "pi_demo", "metadata[internal_payment_id]": PAYMENT}


def identity(owner="acct_test", **fields):
    profile = dict(account_id=owner, authorized=True, mode="test")
    profile.update(fields)
    return subprocess.CompletedProcess([], 0, json.dumps(profile).encode(), b"")


def response(status, obj):
    headers = f"< HTTP/1.1 100 Continue\r\n< HTTP/2 {status}\r\n".encode()
    return subprocess.CompletedProcess([], 0, json.dumps(obj).encode(), headers)


class RelayTest(unittest.TestCase):
    def setUp(self):
        self.cli = self.enterContext(patch("relay.subprocess.run"))
        self.enterContext(patch.dict(os.environ, {"HOME": "/fake", "STRIPE_API_KEY": "ignored",
                                                 "STRIPE_API_BASE": "ignored"}, clear=True))
        with patch("relay.socketserver.ThreadingUnixStreamServer"), patch("relay.threading.Thread"):
            self.relay = Relay("acct_test", Mock(), "test-password", ORIGIN)

    def request(self, body, **headers):
        req = Mock(command="POST", path=INTENTS, rfile=BytesIO(body), wfile=BytesIO())
        req.server.relay = self.relay
        req.headers = {"Content-Length": str(len(body)), "Authorization": self.relay.auth,
                       "Idempotency-Key": KEY, **headers}
        Endpoint.do_POST(req)
        return req.send_response.call_args.args[0], json.loads(req.wfile.getvalue())

    def test_confirm_forwards_only_allowed_fields_and_idempotency(self):
        for extra in ({}, {"use_stripe_sdk": "true", "payment_method": "pm_card_authenticationRequired"}):
            with self.subTest(extra=extra):
                fields = CREATE | extra
                obj = {"id": "pi_demo", "livemode": False, "status": "requires_action"}
                self.cli.side_effect = [identity(), response(200, obj)]
                self.assertEqual(self.request(urlencode(fields).encode()), (200, obj))
                expected = ["stripe", "post", INTENTS, "--idempotency", KEY, "--confirm"]
                for name, value in fields.items():
                    expected.extend(["--data", f"{name}={value}"])
                expected.extend(["--show-headers", "--color", "off"])
                self.assertEqual(self.cli.call_args.args[0], expected)
                self.assertIn("pi_demo", self.relay.refs)
        for call in self.cli.call_args_list:
            self.assertEqual(call.kwargs["env"], {"HOME": "/fake"})

    def test_reject_unexpected_fields_before_running_cli(self):
        for name, value in [("amount", "2499"), ("currency", "eur"), ("payment_method", "pm_custom"),
                            ("capture_method", "automatic"), ("confirm", "false"),
                            ("return_url", ORIGIN + "/other"), ("use_stripe_sdk", "false"),
                            ("metadata[internal_payment_id]", "bad"), ("metadata[order_id]", "bad"),
                            ("customer", "cus_other"), ("customer", "")]:
            with self.subTest(name=name, value=value):
                self.assertEqual(self.request(urlencode(CREATE | {name: value}).encode()), (403, {}))
        for name in CREATE:
            incomplete = {k: v for k, v in CREATE.items() if k != name}
            self.assertEqual(self.request(urlencode(incomplete).encode()), (403, {}))
        body = urlencode(CREATE).encode()
        for extra in (b"amount=1&", b"amount=2500&"):
            self.assertEqual(self.request(extra + body), (403, {}))
        for name, value in [("Authorization", "Basic invalid"), ("Content-Length", "16385"),
                            ("Idempotency-Key", ""), ("Idempotency-Key", "invalid")]:
            self.assertEqual(self.request(body, **{name: value}), (403, {}))
        self.cli.assert_not_called()

    def test_methods_and_references_are_scoped_to_this_run(self):
        self.relay.refs.update({"pi_demo", "re_demo"})
        for method, path, body in [
            ("DELETE", INTENTS + "/pi_demo", b""), ("POST", "/v1/customers", b""),
            ("GET", INTENTS, b""), ("GET", INTENTS + "/pi_demo", b"amount=1"),
            ("GET", INTENTS + "/pi_other", b""), ("GET", REFUNDS + "/re_other", b""),
            ("POST", INTENTS + "/pi_demo/confirm", b""), ("POST", INTENTS + "/pi_other/cancel", b""),
            ("POST", INTENTS + "/pi_demo/capture", b"amount_to_capture=1"),
            ("POST", REFUNDS, urlencode(REFUND | {"amount": "1"}).encode()),
            ("POST", REFUNDS, urlencode(REFUND | {"payment_intent": "pi_other"}).encode()),
            ("POST", REFUNDS, urlencode(REFUND | {"payment_intent": "re_demo"}).encode()),
        ]:
            with self.subTest(method=method, path=path, body=body):
                self.assertEqual(self.relay.call(method, path, body, KEY), (403, {}))
        self.cli.assert_not_called()

    def test_check_session_before_every_operation(self):
        self.relay.refs.add("pi_demo")
        for method, path, body, ref in [
            ("GET", INTENTS + "/pi_demo", b"", "pi_demo"),
            ("POST", INTENTS + "/pi_demo/capture", b"", "pi_demo"),
            ("POST", INTENTS + "/pi_demo/cancel", b"", "pi_demo"),
            ("POST", REFUNDS, urlencode(REFUND).encode(), "re_demo"),
            ("GET", REFUNDS + "/re_demo", b"", "re_demo"),
        ]:
            self.cli.reset_mock()
            obj = {"id": ref, "livemode": False}
            self.cli.side_effect = [identity(), response(200, obj)]
            self.assertEqual(self.relay.call(method, path, body, KEY), (200, obj))
            whoami, operation = self.cli.call_args_list
            self.assertEqual(whoami.args[0], ["stripe", "whoami", "--format", "json"])
            self.assertEqual(operation.args[0][:3], ["stripe", method.lower(), path])

        for profile in [identity("acct_other"), identity(""), identity(mode="live"), identity(authorized=False)]:
            self.cli.reset_mock()
            self.cli.side_effect = [profile]
            self.assertEqual(self.request(urlencode(CREATE).encode()), (503, {}))
            self.cli.assert_called_once()

    def test_preserve_cli_errors_even_with_zero_exit_status(self):
        for code in (402, 409):
            obj = {"error": {"message": "synthetic"}}
            self.cli.side_effect = [identity(), response(code, obj)]
            fields = CREATE | {"payment_method": "pm_card_chargeDeclined"}
            self.assertEqual(self.request(urlencode(fields).encode()), (code, obj))
        self.assertFalse(self.relay.refs)

    def test_fail_closed_on_live_or_unverifiable_cli_response(self):
        for result in [response(200, {"id": "pi_live", "livemode": True}),
                       subprocess.CompletedProcess([], 0, b'{"id":"pi_no_headers"}', b""),
                       subprocess.CompletedProcess([], 1, b"invalid", b"< HTTP/2 200"),
                       subprocess.TimeoutExpired("stripe", 7)]:
            self.cli.side_effect = [identity(), result]
            self.assertEqual(self.request(urlencode(CREATE).encode()), (503, {}))
        self.assertFalse(self.relay.refs)
