"""Safety checks for the harness. No Docker, Stripe profile or network needed."""
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from bridge import Bridge, test_profile
from relay import account


class SandboxTest(unittest.TestCase):
    def test_reject_live_or_unauthorized_credentials(self):
        with patch("relay.subprocess.run") as command:
            command.return_value.returncode = 0
            for body in (b'{"authorized":true,"mode":"live","account_id":"example"}',
                         b'{"authorized":false,"mode":"test","account_id":"example"}'):
                command.return_value.stdout = body
                with self.assertRaises(RuntimeError):
                    account()
        with patch.dict(os.environ, {"SHOP_SANDBOX_PUBLISHABLE_KEY": "pk_live_synthetic"}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "test publishable key"):
                test_profile()

    def test_ci_never_reads_profile(self):
        with patch.dict(os.environ, CI="true"), patch("bridge.account", side_effect=AssertionError):
            with self.assertRaisesRegex(RuntimeError, "disabled in CI"):
                test_profile()

    def test_offline_no_stripe_auth_or_external_delivery(self):
        with TemporaryDirectory() as tmp, patch("bridge.test_profile", side_effect=AssertionError):
            b = Bridge(Path(tmp))
            with patch("bridge.request", side_effect=AssertionError):
                self.assertEqual(b.deliver(b'{"livemode":true,"data":{"object":{"id":"other"}}}', ""), 400)
                unrelated = b'{"livemode":false,"data":{"object":{"id":"other","livemode":false}}}'
                self.assertEqual(b.deliver(unrelated, ""), 204)

    def test_retries_original_event_on_active_command_only(self):
        b = Bridge(None)
        b.known.add("pi_example")
        event = (b'{"livemode":false,"type":"payment_intent.succeeded",'
                 b'"data":{"object":{"id":"pi_example","livemode":false}}}')
        with patch("bridge.request", side_effect=[(503, b""), (204, b"")]) as post, patch("bridge.time.sleep"):
            self.assertEqual(b.deliver(event, "sample"), 204)
            self.assertEqual(post.call_count, 2)
            self.assertEqual(post.call_args_list[0], post.call_args_list[1])
            self.assertIn("pi_example", b.receipts)
        b.receipts.clear()
        with patch("bridge.request", return_value=(400, b"")) as post:
            self.assertEqual(b.deliver(event, "invalid"), 400)
            post.assert_called_once()
            self.assertFalse(b.receipts)

    def test_no_challenge_secret_after_cancellation_or_capture(self):
        b = Bridge(None)
        for status, cancelling, expected in [("requires_action", False, True),
                                             ("requires_action", True, False), ("captured", False, False)]:
            order = dict(status="pending", payment_status=status, total_cents=1, currency="USD",
                         cancellation_pending=cancelling, client_secret="synthetic")
            with patch("bridge.api", return_value=order):
                self.assertEqual("client_secret" in b.action(), expected)
