#!/usr/bin/env python3
"""Check that hiveplane-proxy still understands omp's pi-native transport.

Runs a real omp client through a real hiveplane-proxy to a real `omp auth-gateway`,
whose only credential is a dummy Anthropic API key pointed at a mock upstream in this
process. Nothing leaves the machine and no account is used.

    client omp -p  ->  hiveplane-proxy /omp  ->  omp auth-gateway  ->  mock Anthropic

Run it before changing the omp version on either side of the proxy:

    OMP_BIN=/path/to/omp PROXY_BIN=target/debug/hiveplane-proxy scripts/omp-format-check.py

OMP_CLIENT_BIN and OMP_GATEWAY_BIN override OMP_BIN for one side, to test the pair of
versions that will actually run (the agent image's omp against the host's).
"""

import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

REPLY = "pi-native-format-check-ok"
# What the mock upstream reports. omp's pi-native usage must carry these through, and
# the proxy must count input + both cache fields + output for every model call.
UPSTREAM_USAGE = {"input": 81, "cache_read": 30, "cache_write": 5, "output": 7}
TOKENS_PER_CALL = sum(UPSTREAM_USAGE.values())
DELTAS = 40


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class MockAnthropic(BaseHTTPRequestHandler):
    calls = []

    def log_message(self, *args):
        pass

    def do_GET(self):
        body = json.dumps({"data": [], "has_more": False}).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("content-length", 0)))
        request = json.loads(raw)
        MockAnthropic.calls.append({"path": self.path, "model": request.get("model")})
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("connection", "close")
        self.end_headers()

        def event(name, payload):
            self.wfile.write(f"event: {name}\ndata: {json.dumps(payload)}\n\n".encode())
            self.wfile.flush()

        event("message_start", {"type": "message_start", "message": {
            "id": "msg_format_check", "type": "message", "role": "assistant",
            "model": request.get("model"), "content": [], "stop_reason": None,
            "stop_sequence": None,
            "usage": {"input_tokens": UPSTREAM_USAGE["input"],
                      "cache_read_input_tokens": UPSTREAM_USAGE["cache_read"],
                      "cache_creation_input_tokens": UPSTREAM_USAGE["cache_write"],
                      "output_tokens": 1}}})
        event("content_block_start", {"type": "content_block_start", "index": 0,
                                      "content_block": {"type": "text", "text": ""}})
        pieces = [REPLY] + [f" step {index} of {DELTAS}." for index in range(1, DELTAS)]
        for piece in pieces:
            event("content_block_delta", {"type": "content_block_delta", "index": 0,
                                          "delta": {"type": "text_delta", "text": piece}})
        event("content_block_stop", {"type": "content_block_stop", "index": 0})
        event("message_delta", {"type": "message_delta",
                                "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                                "usage": {"output_tokens": UPSTREAM_USAGE["output"]}})
        event("message_stop", {"type": "message_stop"})
        self.close_connection = True


def http_get(url, token=None, timeout=5):
    request = urllib.request.Request(url)
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read().decode()


def wait_for(description, probe, seconds=60):
    deadline = time.time() + seconds
    last_error = None
    while time.time() < deadline:
        try:
            result = probe()
            if result:
                return result
        except (urllib.error.URLError, ConnectionError, OSError, ValueError) as error:
            last_error = error
        time.sleep(0.25)
    raise SystemExit(f"FAIL: timed out waiting for {description} ({last_error})")


def main():
    omp_default = os.environ.get("OMP_BIN") or shutil.which("omp")
    client_bin = os.environ.get("OMP_CLIENT_BIN") or omp_default
    gateway_bin = os.environ.get("OMP_GATEWAY_BIN") or omp_default
    proxy_bin = os.environ.get("PROXY_BIN")
    if not client_bin or not gateway_bin or not proxy_bin:
        raise SystemExit("set PROXY_BIN, and OMP_BIN unless omp is on PATH")
    # Every process starts in a scratch directory, so relative paths must be resolved here.
    client_bin, gateway_bin, proxy_bin = (
        os.path.abspath(path) for path in (client_bin, gateway_bin, proxy_bin)
    )

    root = tempfile.mkdtemp(prefix="omp-format-check-")
    gateway_home = os.path.join(root, "gateway")
    client_home = os.path.join(root, "client")
    workdir = os.path.join(root, "work")
    for path in (gateway_home, os.path.join(client_home, ".omp", "agent"), workdir):
        os.makedirs(path)

    # A clean environment: omp must not see this machine's provider keys or logins.
    def env(home, **extra):
        return {"PATH": "/usr/bin:/bin", "HOME": home, "TMPDIR": root, "LANG": "C", **extra}

    upstream_port, broker_port, gateway_port, proxy_port = (free_port() for _ in range(4))
    broker_url = f"http://127.0.0.1:{broker_port}"
    gateway_url = f"http://127.0.0.1:{gateway_port}"
    proxy_url = f"http://127.0.0.1:{proxy_port}"

    upstream = ThreadingHTTPServer(("127.0.0.1", upstream_port), MockAnthropic)
    threading.Thread(target=upstream.serve_forever, daemon=True).start()

    processes = []
    logs = {}

    def spawn(name, argv, environment):
        logs[name] = open(os.path.join(root, f"{name}.log"), "w+")
        process = subprocess.Popen(argv, env=environment, stdout=logs[name],
                                   stderr=subprocess.STDOUT, cwd=workdir)
        processes.append(process)
        return process

    def fail(message):
        print(f"FAIL: {message}", file=sys.stderr)
        for name, handle in logs.items():
            handle.flush()
            handle.seek(0)
            tail = handle.read()[-1500:]
            print(f"--- {name} log tail ---\n{tail}", file=sys.stderr)
        raise SystemExit(1)

    try:
        versions = {
            side: subprocess.run([binary, "--version"], env=env(root), capture_output=True,
                                 text=True, check=True).stdout.strip()
            for side, binary in (("client", client_bin), ("gateway", gateway_bin))
        }

        spawn("broker", [gateway_bin, "auth-broker", "serve", f"--bind=127.0.0.1:{broker_port}"],
              env(gateway_home))
        wait_for("the auth-broker", lambda: http_get(f"{broker_url}/v1/healthz"))
        subprocess.run(
            [gateway_bin, "auth-broker", "migrate", "--from-local", "--include-env"],
            env=env(gateway_home, OMP_AUTH_BROKER_URL=broker_url,
                    ANTHROPIC_API_KEY="sk-ant-format-check-dummy"),
            check=True, capture_output=True, cwd=workdir)

        spawn("gateway", [gateway_bin, "auth-gateway", "serve", f"--bind=127.0.0.1:{gateway_port}"],
              env(gateway_home, OMP_AUTH_BROKER_URL=broker_url,
                  ANTHROPIC_BASE_URL=f"http://127.0.0.1:{upstream_port}"))
        wait_for("the auth-gateway", lambda: http_get(f"{gateway_url}/healthz"))
        with open(os.path.join(gateway_home, ".omp", "auth-gateway.token")) as handle:
            gateway_token = handle.read().strip()

        def served_model():
            listing = json.loads(http_get(f"{gateway_url}/v1/models", gateway_token))
            ids = [row["id"] for row in listing["data"] if row["id"].startswith("anthropic/")]
            return next((i for i in ids if "sonnet" in i), ids[0] if ids else None)

        model = wait_for("the gateway to serve an Anthropic model", served_model)

        spawn("proxy", [proxy_bin],
              env(root, PORT=str(proxy_port), OMP_GATEWAY_BASE_URL=gateway_url,
                  OMP_GATEWAY_API_KEY=gateway_token))
        wait_for("hiveplane-proxy", lambda: http_get(f"{proxy_url}/healthz") is not None)

        with open(os.path.join(client_home, ".omp", "agent", "models.yml"), "w") as handle:
            handle.write(
                "providers:\n"
                "  anthropic:\n"
                "    transport: pi-native\n"
                f"    baseUrl: {proxy_url}/omp\n"
                "    apiKey: OMP_FORMAT_CHECK_KEY\n")

        client = subprocess.run(
            [client_bin, "-p", "--no-extensions", "--model", model, "Reply with one word."],
            env=env(client_home, OMP_FORMAT_CHECK_KEY="placeholder-the-proxy-replaces"),
            capture_output=True, text=True, cwd=workdir, timeout=180)
        if client.returncode != 0 or REPLY not in client.stdout:
            fail(f"omp client exit {client.returncode}; stdout: {client.stdout[-400:]!r}; "
                 f"stderr: {client.stderr[-400:]!r}")

        if not MockAnthropic.calls:
            fail("the mock upstream received no request")

        time.sleep(0.5)  # the proxy meters a stream after its last chunk
        metrics = http_get(f"{proxy_url}/metrics")
        token_lines = [line for line in metrics.splitlines()
                       if line.startswith("hiveplane_proxy_tokens_total{")]
        if "hiveplane_proxy_usage_unreadable_total{" in metrics:
            fail(f"the proxy could not read usage from a pi-native response:\n{metrics}")
        if not any('provider="OmpGateway"' in line and f'model="{model}"' in line
                   for line in token_lines):
            fail(f"no tokens metered for provider OmpGateway, model {model}:\n{metrics}")
        metered = sum(int(line.rsplit(" ", 1)[1]) for line in token_lines)
        expected = TOKENS_PER_CALL * len(MockAnthropic.calls)
        if metered != expected:
            fail(f"metered {metered} tokens; the upstream reported {expected} "
                 f"({len(MockAnthropic.calls)} calls of {TOKENS_PER_CALL}):\n{metrics}")

        print(f"OK: client {versions['client']}, gateway {versions['gateway']}: "
              f"{len(MockAnthropic.calls)} model call(s) to {model}, {metered} tokens metered")
    finally:
        for process in reversed(processes):
            process.terminate()
        for process in processes:
            try:
                process.wait(timeout=140)
            except subprocess.TimeoutExpired:
                process.kill()
        upstream.shutdown()
        for handle in logs.values():
            handle.close()
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
