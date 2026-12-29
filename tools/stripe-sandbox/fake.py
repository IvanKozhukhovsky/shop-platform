"""Small Stripe HTTP double. Only used inside the disposable Docker network."""
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import secrets
from urllib.parse import parse_qs

objects, responses = {}, {}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, code, obj):
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(obj).encode())

    def do_GET(self):
        obj = objects.get(self.path)
        self.reply(200 if obj else 404, obj)

    def do_POST(self):
        fields = dict((k, v[0]) for k, v in parse_qs(self.rfile.read(
            int(self.headers.get("Content-Length", 0))).decode()).items())
        key = self.headers.get("Idempotency-Key")
        if self.path.startswith("/complete/"):
            intent = objects["/v1/payment_intents/" + self.path.split("/")[-1]]
            if intent["status"] != "requires_action":
                return self.reply(409, {})
            intent.update(status="requires_capture", amount_capturable=intent["amount"])
            return self.reply(200, intent)
        if not key:
            return self.reply(400, {})
        if key not in responses:
            code, obj = self.perform(fields)
            responses[key] = (code, obj.copy())
        self.reply(*responses[key])

    def perform(self, fields):
        if self.path == "/v1/payment_intents":
            method = fields["payment_method"]
            if (fields.get("capture_method"), fields.get("confirm"), fields.get("use_stripe_sdk")) != (
                    "manual", "true", "true") or not fields.get("return_url", "").startswith("https://"):
                return 400, {}
            if method == "pm_card_chargeDeclined":
                return 402, {}
            challenge = method == "pm_card_authenticationRequired"
            ref = "pi_" + secrets.token_hex(12)
            amount = int(fields["amount"])
            obj = {"id": ref, "livemode": False, "amount": amount, "currency": fields["currency"],
                   "metadata": {"order_id": fields["metadata[order_id]"]},
                   "status": "requires_action" if challenge else "requires_capture",
                   "amount_received": 0, "amount_capturable": 0 if challenge else amount}
            if challenge:
                obj["client_secret"] = ref + "_secret_" + secrets.token_hex(12)
            objects[self.path + "/" + ref] = obj
            return 200, obj
        if self.path == "/v1/refunds":
            intent = objects["/v1/payment_intents/" + fields["payment_intent"]]
            if intent["status"] != "succeeded" or intent.get("refunded"):
                return 400, {}
            intent["refunded"] = True
            ref = "re_" + secrets.token_hex(12)
            obj = {"id": ref, "livemode": False, "amount": intent["amount"], "currency": intent["currency"],
                   "payment_intent": intent["id"], "status": "succeeded"}
            objects[self.path + "/" + ref] = obj
            return 200, obj
        path, action = self.path.rsplit("/", 1)
        obj = objects[path]
        if action == "capture" and obj["status"] == "requires_capture":
            obj.update(status="succeeded", amount_received=obj["amount"], amount_capturable=0)
        elif action == "cancel" and obj["status"] in ("requires_action", "requires_capture"):
            obj.update(status="canceled", amount_capturable=0)
        else:
            return 400, {}
        return 200, obj


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 8088), Handler).serve_forever()
