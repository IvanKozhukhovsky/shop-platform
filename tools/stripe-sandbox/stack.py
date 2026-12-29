"""Single-use Docker network for the checkout acceptance scenarios."""
import json
import os
from pathlib import Path
import secrets
import subprocess
import time
import urllib.error
import urllib.request

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
PG = "postgres:16"
SERVICES = {"auth": 8081, "catalog": 8082, "inventory": 8083, "payments": 8085,
            "orders": 8084, "notification": 8086, "reporting": 8087, "gateway": 8080}


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def wait(condition, name, timeout=60):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if value := condition():
                return value
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(.4)
    raise RuntimeError(f"timeout waiting for {name}")


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


# No inherited HTTP proxy for localhost, no credential forwarding to redirects.
def request(url, data=None, headers=None, tls=None):
    handlers = [urllib.request.ProxyHandler({}), NoRedirect()]
    if tls:
        handlers.append(urllib.request.HTTPSHandler(context=tls))
    req = urllib.request.Request(url, data=data, headers=headers or {})
    try:
        response = urllib.request.build_opener(*handlers).open(req, timeout=15)
    except urllib.error.HTTPError as exc:
        response = exc
    with response:
        return response.status, response.read(1 << 20)


def api(url, data=None, token="", key=""):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    if key:
        headers["Idempotency-Key"] = key
    code, raw = request(url, json.dumps(data).encode() if data is not None else None, headers)
    check(code in (200, 201, 202, 204), f"unexpected service response HTTP {code}")
    return json.loads(raw or b"{}")


def docker(*args, stdin=None, timeout=90):
    # Never include commands, postgres output or service logs in error messages.
    result = subprocess.run(["docker", *args], input=stdin, text=True, capture_output=True,
                            timeout=timeout)
    check(result.returncode == 0, f"docker {args[0]} failed, check Docker and local images")
    return (result.stdout + (result.stderr if args[0] == "logs" else "")).strip()


class Stack:
    def __init__(self, tmp):
        self.tmp = tmp
        self.bin = tmp / "bin"
        self.net = "sandbox-" + secrets.token_hex(8)
        self.running = {}
        self.payments = ""
        self.orders_token = secrets.token_hex(32)
        self.payments_token = secrets.token_hex(32)

    def __enter__(self):
        self.bin.mkdir()
        subprocess.run(["go", "build", "-mod=readonly", "-o", str(self.bin) + "/", "./cmd/..."],
                       cwd=ROOT, env={**os.environ, "CGO_ENABLED": "0"}, check=True)
        docker("network", "create", self.net)
        return self

    def __exit__(self, *err):
        try:
            if self.running:
                docker("rm", "--force", "--volumes", *self.running.values())
        finally:
            docker("network", "rm", self.net)

    def start(self, service, image, env, options=(), command=(), port=None):
        args = [v for k, value in env.items() for v in ("-e", k + "=" + str(value))]
        if port:
            args += ["-p", f"127.0.0.1::{port}"]
        name = self.net + "-" + service
        docker("create", "--name", name, "--network", self.net, "--network-alias", service,
               *args, *options, image, *command)
        self.running[service] = name
        docker("start", name)
        if port:
            return "http://" + docker("port", name, f"{port}/tcp")

    def sql(self, query):
        return docker("exec", "-i", self.running["db"], "psql", "-XqAt", "-U", "postgres",
                      "-d", "shop", "-v", "ON_ERROR_STOP=1", stdin=query)

    def launch(self, bridge):
        password, jwt = secrets.token_hex(24), secrets.token_hex(32)
        self.start("db", PG, {"POSTGRES_DB": "shop", "POSTGRES_PASSWORD": password})
        self.start("bus", "apache/kafka-native:3.9.1", {
            "KAFKA_NODE_ID": "1", "KAFKA_PROCESS_ROLES": "broker,controller",
            "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@bus:9093",
            "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
            "KAFKA_INTER_BROKER_LISTENER_NAME": "INTERNAL",
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT",
            "KAFKA_LISTENERS": "CONTROLLER://:9093,INTERNAL://:9092",
            "KAFKA_ADVERTISED_LISTENERS": "INTERNAL://bus:9092",
            "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
            "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0", "KAFKA_NUM_PARTITIONS": "1"})
        if bridge.real:
            self.start("relay", "python:3.12-alpine", {},
                       ["--read-only", "--user", f"{os.getuid()}:{os.getgid()}", "--cap-drop", "ALL",
                        "-v", f"{HERE / 'relay.py'}:/relay.py:ro",
                        "-v", f"{bridge.relay.path}:/run/stripe.sock:ro"],
                       ["python", "-B", "/relay.py"])
        else:
            self.fake = self.start("stub", "python:3.12-alpine", {},
                                   ["--read-only", "--user", "65534:65534", "--cap-drop", "ALL",
                                    "-v", f"{HERE / 'fake.py'}:/fake.py:ro"],
                                   ["python", "-B", "/fake.py"], 8088)
        wait(lambda: not subprocess.run(
            ["docker", "exec", self.running["db"], "pg_isready", "-h", "127.0.0.1", "-U", "postgres"],
            capture_output=True, timeout=5).returncode, "PostgreSQL")
        self.sql("\n".join(p.read_text() for p in sorted((ROOT / "infra/sql").glob("*/*.up.sql"))))
        wait(lambda: "Kafka Server started" in docker("logs", self.running["bus"]), "Kafka")
        urls = {s: f"http://{s}:{port}" for s, port in SERVICES.items()}
        for svc, port in SERVICES.items():
            schema = "notifications" if svc == "notification" else svc
            binary = "api-gateway" if svc == "gateway" else svc + "-service"
            env = {"ENV": "test", "PORT": port, "KAFKA_BROKERS": "bus:9092",
                   "OUTBOX_INTERVAL": "200ms", "OUTBOX_POLL_INTERVAL": "200ms"}
            if svc != "gateway":
                env["DATABASE_URL"] = f"postgres://postgres:{password}@db/shop?sslmode=disable&search_path={schema}"
            if svc in ("auth", "gateway"):
                env["JWT_SECRET"] = jwt
            if svc == "auth":
                env["JWT_REFRESH_SECRET"] = secrets.token_hex(32)
            if svc == "gateway":
                env.update({s.upper() + "_SERVICE_URL": url for s, url in urls.items()})
                env["ORDERS_SERVICE_TOKEN"] = self.orders_token
            if svc == "orders":
                env.update(CATALOG_SERVICE_URL=urls["catalog"], PAYMENT_SERVICE_URL=urls["payments"],
                           ORDERS_SERVICE_TOKEN=self.orders_token, PAYMENTS_SERVICE_TOKEN=self.payments_token)
            options = ["--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
                       "--user", f"{os.getuid()}:{os.getgid()}", "-v", f"{self.bin / binary}:/app:ro"]
            command = []
            if svc == "payments":
                env.update(PAYMENT_PROVIDER="stripe", PAYMENTS_SERVICE_TOKEN=self.payments_token,
                           PAYMENT_STRIPE_RETURN_URL=bridge.origin + "/", PAYMENT_STRIPE_USE_SDK="true" if bridge.public else "false",
                           PAYMENT_STRIPE_API_BASE="http://relay:8088" if bridge.real else "http://stub:8088")
                # Only this container receives the two credentials via read-only tmpfs files.
                for name, value in (("key", bridge.key), ("signature", bridge.signing)):
                    path = bridge.private / name
                    path.write_text(value)
                    path.chmod(0o400)
                    options += ["-v", f"{path}:/run/{name}:ro"]
                options += ["--entrypoint", "/bin/sh"]
                command = ["-ec", 'export PAYMENT_STRIPE_SECRET_KEY="$(cat /run/key)" '
                           'PAYMENT_STRIPE_WEBHOOK_SECRET="$(cat /run/signature)"; exec /app']
            else:
                options += ["--entrypoint", "/app"]
            published = self.start(svc, PG, env, options, command, port if svc in ("gateway", "payments") else None)
            if svc == "payments":
                self.payments = published
            elif svc == "gateway":
                self.base = bridge.gateway = published
        wait(lambda: request(self.base + "/health")[0] == 200, "Gateway")
        self.ready()

    def ready(self):
        # Stable retry when Kafka is still electing the first partition leaders.
        for svc in ("payments", "orders", "inventory", "catalog", "auth", "reporting"):
            def ready():
                result = subprocess.run(["docker", "exec", self.running["db"], "bash", "-c",
                                         f"echo >/dev/tcp/{svc}/{SERVICES[svc]}"],
                                        capture_output=True, timeout=5)
                return not result.returncode
            wait(ready, svc)

    def restart(self):
        docker("restart", "--time", "5", self.running["orders"], self.running["payments"])
        self.ready()

    def check_logs(self, bridge):
        for svc, name in self.running.items():
            if svc in ("bus", "db"):
                continue
            logs = docker("logs", name)
            for value in (self.orders_token, self.payments_token, bridge.key, bridge.signing,
                          bridge.token, "client_secret", "_secret_", "pm_card_", "Bearer "):
                check(not value or value not in logs, f"sensitive data in {svc} logs")
