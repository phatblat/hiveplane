#!/usr/bin/env python3
"""Unit and end-to-end integration tests for examples/omp-agent/agent.py."""

from __future__ import annotations

import json
import os
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

THIS_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.abspath(os.path.join(THIS_DIR, "..", ".."))
if THIS_DIR not in sys.path:
    sys.path.insert(0, THIS_DIR)

import agent  # noqa: E402


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _http_get(url: str, token: str | None = None, timeout: float = 5.0) -> str:
    req = urllib.request.Request(url)
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8")


def _wait_for(description: str, probe, seconds: float = 60.0):
    deadline = time.time() + seconds
    last_error = None
    while time.time() < deadline:
        try:
            result = probe()
            if result:
                return result
        except (urllib.error.URLError, ConnectionError, OSError, ValueError) as exc:
            last_error = exc
        time.sleep(0.25)
    raise AssertionError(f"timed out waiting for {description} ({last_error})")


def _write_executable_script(directory: str, name: str, body: str) -> str:
    path = os.path.join(directory, name)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(body)
    os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


class FakeK8sClient:
    """In-memory stand-in for K8sClient used in fast unit tests."""

    def __init__(
        self,
        annotations: dict[str, str] | None = None,
        configmaps: dict[str, dict[str, str]] | None = None,
    ) -> None:
        self.namespace = "default"
        self.pod_name = "omp-agent-pod-0"
        self.annotations: dict[str, str] = dict(annotations or {})
        self.configmaps: dict[str, dict[str, str]] = {
            name: dict(data) for name, data in (configmaps or {}).items()
        }
        self.patches: list[dict[str, str]] = []
        self.configmap_reads: list[str] = []

    def get_pod_annotations(self) -> dict[str, str]:
        return dict(self.annotations)

    def patch_pod_annotations(self, annotations: dict[str, str]) -> dict[str, str]:
        self.patches.append(dict(annotations))
        self.annotations.update(annotations)
        return dict(self.annotations)

    def get_configmap_data(self, name: str) -> dict[str, str]:
        self.configmap_reads.append(name)
        return dict(self.configmaps.get(name, {}))


class RenderModelsYmlTests(unittest.TestCase):
    def test_derives_provider_from_model_and_deduplicates(self) -> None:
        providers = agent.parse_providers("anthropic/claude-sonnet-4-5")
        self.assertEqual(providers, ["anthropic", "openai", "google"])

        custom = agent.parse_providers(
            "bedrock/claude-sonnet",
            extra_providers="openai, vertex, bedrock, ",
        )
        self.assertEqual(custom, ["bedrock", "openai", "vertex", "anthropic", "google"])

    def test_render_models_yml_quotes_base_url_and_prevents_injection(self) -> None:
        url = 'http://localhost:9099/omp?a=1#frag "quoted"'
        rendered = agent.render_models_yml(url, ["anthropic", "openai", "anthropic"])
        expected_quoted = json.dumps(url)
        self.assertIn(f"    baseUrl: {expected_quoted}\n", rendered)
        self.assertEqual(rendered.count("  anthropic:\n"), 1)
        self.assertEqual(rendered.count("  openai:\n"), 1)
        self.assertIn("    transport: pi-native\n", rendered)
        self.assertIn("    apiKey: OMP_PROXY_KEY\n", rendered)

    def test_rejects_invalid_provider_or_control_chars_in_url(self) -> None:
        with self.assertRaises(ValueError):
            agent.parse_providers("bad provider/model")
        with self.assertRaises(ValueError):
            agent.render_models_yml("http://localhost:9099/omp\n  evil: true", ["anthropic"])
        with self.assertRaises(ValueError):
            agent.render_models_yml("http://localhost:9099/omp", ["bad:provider"])


class TruncateUtf8Tests(unittest.TestCase):
    def test_short_text_unchanged(self) -> None:
        self.assertEqual(agent.truncate_utf8("hello", max_bytes=32), "hello")

    def test_truncates_on_utf8_char_boundary_with_marker(self) -> None:
        # Each rocket emoji is 4 UTF-8 bytes.
        text = "🚀" * 10
        marker = "... [truncated]"
        # 15 bytes marker + 9 bytes remaining -> fits exactly 2 emojis (8 bytes) + marker = 23 <= 24.
        truncated = agent.truncate_utf8(text, max_bytes=24, marker=marker)
        self.assertTrue(truncated.endswith(marker))
        self.assertLessEqual(len(truncated.encode("utf-8")), 24)
        self.assertEqual(truncated, "🚀🚀" + marker)

    def test_handles_tiny_or_zero_limits(self) -> None:
        self.assertEqual(agent.truncate_utf8("abcdef", max_bytes=0), "")
        tiny = agent.truncate_utf8("abcdef", max_bytes=5, marker="... [truncated]")
        self.assertEqual(tiny, "... [")
        self.assertLessEqual(len(tiny.encode("utf-8")), 5)


class BuildOmpEnvTests(unittest.TestCase):
    def test_sanitizes_host_and_k8s_secrets(self) -> None:
        sentinel_vars = {
            "KUBERNETES_SERVICE_HOST": "10.96.0.1",
            "KUBERNETES_SERVICE_PORT": "443",
            "ANTHROPIC_API_KEY": "dummy-anthropic-host-value",
            "OPENAI_API_KEY": "dummy-openai-host-value",
            "UNRELATED_HOST_VAR": "should-not-leak",
        }
        old_values = {k: os.environ.get(k) for k in sentinel_vars}
        os.environ.update(sentinel_vars)
        try:
            env = agent.build_omp_env(home_dir="/tmp/attempt/home", tmp_dir="/tmp/attempt")
        finally:
            for key, old in old_values.items():
                if old is None:
                    os.environ.pop(key, None)
                else:
                    os.environ[key] = old

        self.assertEqual(env["HOME"], "/tmp/attempt/home")
        self.assertEqual(env["TMPDIR"], "/tmp/attempt")
        self.assertEqual(env["OMP_PROXY_KEY"], agent.OMP_PROXY_KEY_PLACEHOLDER)
        self.assertEqual(env["LANG"], "C.UTF-8")
        self.assertIn("PATH", env)
        for forbidden in sentinel_vars:
            self.assertNotIn(forbidden, env)


class ParseDurationTests(unittest.TestCase):
    def test_parses_durations(self) -> None:
        self.assertEqual(agent.parse_duration_seconds("30s"), 30.0)
        self.assertEqual(agent.parse_duration_seconds("5m"), 300.0)
        self.assertEqual(agent.parse_duration_seconds("2h"), 7200.0)
        self.assertEqual(agent.parse_duration_seconds("1d"), 86400.0)
        self.assertEqual(agent.parse_duration_seconds("45"), 45.0)
        self.assertIsNone(agent.parse_duration_seconds("0s"))
        self.assertIsNone(agent.parse_duration_seconds("-5"))
        self.assertIsNone(agent.parse_duration_seconds("not-a-duration"))


class AgentRunnerUnitTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = tempfile.mkdtemp(prefix="omp-agent-unit-")
        self.tmp_root = os.path.join(self.root, "tmp")
        os.makedirs(self.tmp_root)

    def tearDown(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)

    def test_poll_once_dispatches_dedupes_and_cleans_up_temp_dir(self) -> None:
        record_path = os.path.join(self.root, "invocations.jsonl")
        fake_omp = _write_executable_script(
            self.root,
            "fake-omp",
            f"""#!{sys.executable}
import json, os, sys
models_path = os.path.join(os.environ["HOME"], ".omp", "agent", "models.yml")
with open(models_path, encoding="utf-8") as f:
    models_yml = f.read()
record = {{
    "argv": sys.argv[1:],
    "cwd": os.getcwd(),
    "home": os.environ.get("HOME"),
    "tmpdir": os.environ.get("TMPDIR"),
    "omp_proxy_key": os.environ.get("OMP_PROXY_KEY"),
    "has_k8s_host": "KUBERNETES_SERVICE_HOST" in os.environ,
    "models_yml": models_yml,
}}
with open({record_path!r}, "a", encoding="utf-8") as f:
    f.write(json.dumps(record) + "\\n")
prompt = sys.argv[-1]
print(f"REPLY:{{prompt}}")
""",
        )

        k8s = FakeK8sClient(
            annotations={
                agent.ANN_ASSIGNED_TASK: "task-1",
                agent.ANN_TASK_INPUT_CM: "agenttask-task-1-input",
                agent.ANN_TASK_ATTEMPT: "1",
            },
            configmaps={
                "agenttask-task-1-input": {
                    "prompt": "--leading-dash prompt",
                    "taskAttempt": "1",
                }
            },
        )

        runner = agent.AgentRunner(
            k8s,
            model_name="anthropic/claude-sonnet-4-5",
            proxy_url="http://localhost:9099/omp",
            omp_bin=fake_omp,
            base_tmp_dir=self.tmp_root,
        )

        self.assertEqual(runner.poll_once(), "succeeded")
        self.assertEqual(k8s.annotations[agent.ANN_TASK_RESULT], "succeeded")
        self.assertEqual(k8s.annotations[agent.ANN_TASK_OUTPUT], "REPLY:--leading-dash prompt")
        # Isolated per-attempt directory must be removed after completion.
        self.assertEqual(os.listdir(self.tmp_root), [])

        # Polling the same task:attempt again must be a no-op (deduped).
        self.assertEqual(runner.poll_once(), "duplicate")
        self.assertEqual(len(k8s.patches), 1)
        self.assertEqual(len(k8s.configmap_reads), 1)

        with open(record_path, encoding="utf-8") as handle:
            records = [json.loads(line) for line in handle]
        self.assertEqual(len(records), 1)
        rec = records[0]
        self.assertEqual(
            rec["argv"],
            ["-p", "--no-extensions", "--model", "anthropic/claude-sonnet-4-5", "--", "--leading-dash prompt"],
        )
        self.assertEqual(rec["omp_proxy_key"], agent.OMP_PROXY_KEY_PLACEHOLDER)
        self.assertFalse(rec["has_k8s_host"])
        self.assertIn('baseUrl: "http://localhost:9099/omp"', rec["models_yml"])
        self.assertTrue(rec["cwd"].endswith(os.sep + "work"))

        # Clearing assignment resets dedupe state and returns idle.
        k8s.annotations.clear()
        self.assertEqual(runner.poll_once(), "idle")

    def test_poll_once_falls_back_to_configmap_attempt_and_handles_failure(self) -> None:
        fake_omp = _write_executable_script(
            self.root,
            "fake-omp-fail",
            f"""#!{sys.executable}
import sys
print("partial stdout")
print("boom: upstream gateway rejected request", file=sys.stderr)
sys.exit(42)
""",
        )

        k8s = FakeK8sClient(
            annotations={
                agent.ANN_ASSIGNED_TASK: "task-fail",
                agent.ANN_TASK_INPUT_CM: "agenttask-task-fail-input",
            },
            configmaps={
                "agenttask-task-fail-input": {
                    "prompt": "trigger failure",
                    "taskAttempt": "2",
                }
            },
        )

        runner = agent.AgentRunner(
            k8s,
            model_name="anthropic/claude-sonnet-4-5",
            proxy_url="http://localhost:9099/omp",
            omp_bin=fake_omp,
            base_tmp_dir=self.tmp_root,
        )

        self.assertEqual(runner.poll_once(), "failed")
        self.assertEqual(runner.last_assignment_key, "task-fail:2")
        self.assertEqual(k8s.annotations[agent.ANN_TASK_RESULT], "failed")
        self.assertIn("42", k8s.annotations[agent.ANN_TASK_ERROR])
        self.assertIn("boom: upstream gateway rejected request", k8s.annotations[agent.ANN_TASK_ERROR])
        self.assertEqual(os.listdir(self.tmp_root), [])

        # Same task:attempt is deduped even when task-attempt annotation is absent.
        self.assertEqual(runner.poll_once(), "duplicate")
        self.assertEqual(len(k8s.patches), 1)

    def test_poll_once_skips_task_already_annotated_with_result_after_restart(self) -> None:
        fake_omp = _write_executable_script(
            self.root,
            "fake-omp-should-not-run",
            f"""#!{sys.executable}
import sys
sys.exit(99)
""",
        )
        for existing_result in ("succeeded", "failed"):
            k8s = FakeK8sClient(
                annotations={
                    agent.ANN_ASSIGNED_TASK: "task-done",
                    agent.ANN_TASK_ATTEMPT: "1",
                    agent.ANN_TASK_INPUT_CM: "agenttask-task-done-input",
                    agent.ANN_TASK_RESULT: existing_result,
                },
                configmaps={"agenttask-task-done-input": {"prompt": "already done"}},
            )
            runner = agent.AgentRunner(
                k8s,
                model_name="anthropic/claude-sonnet-4-5",
                omp_bin=fake_omp,
                base_tmp_dir=self.tmp_root,
            )
            self.assertEqual(runner.poll_once(), "duplicate")
            self.assertEqual(k8s.patches, [])
            self.assertEqual(k8s.configmap_reads, [])

    def test_k8s_client_from_env_brackets_raw_ipv6_host(self) -> None:
        old_host = os.environ.get("KUBERNETES_SERVICE_HOST")
        old_port = os.environ.get("KUBERNETES_SERVICE_PORT")
        try:
            os.environ["KUBERNETES_SERVICE_HOST"] = "fd00:10:96::1"
            os.environ["KUBERNETES_SERVICE_PORT"] = "443"
            client = agent.K8sClient.from_env()
            self.assertEqual(client.base_url, "https://[fd00:10:96::1]:443")

            os.environ["KUBERNETES_SERVICE_HOST"] = "[fd00:10:96::1]"
            client_bracketed = agent.K8sClient.from_env()
            self.assertEqual(client_bracketed.base_url, "https://[fd00:10:96::1]:443")
        finally:
            if old_host is None:
                os.environ.pop("KUBERNETES_SERVICE_HOST", None)
            else:
                os.environ["KUBERNETES_SERVICE_HOST"] = old_host
            if old_port is None:
                os.environ.pop("KUBERNETES_SERVICE_PORT", None)
            else:
                os.environ["KUBERNETES_SERVICE_PORT"] = old_port

    def test_run_omp_task_handles_non_utf8_output_without_crashing(self) -> None:
        fake_omp = _write_executable_script(
            self.root,
            "fake-omp-non-utf8",
            f"""#!{sys.executable}
import sys
sys.stdout.buffer.write(b"ok-\\xff-done\\n")
sys.stdout.buffer.flush()
""",
        )
        output = agent.run_omp_task(
            prompt="hello",
            model_name="anthropic/claude-sonnet-4-5",
            omp_bin=fake_omp,
            base_tmp_dir=self.tmp_root,
        )
        self.assertEqual(output, "ok-\ufffd-done")
        self.assertEqual(os.listdir(self.tmp_root), [])

    def test_run_omp_task_timeout_kills_process_group_with_grandchild(self) -> None:
        fake_omp = _write_executable_script(
            self.root,
            "fake-omp-grandchild",
            f"""#!{sys.executable}
import subprocess, sys, time
subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
time.sleep(60)
""",
        )
        start = time.monotonic()
        with self.assertRaisesRegex(RuntimeError, "timed out"):
            agent.run_omp_task(
                prompt="hang",
                model_name="anthropic/claude-sonnet-4-5",
                omp_bin=fake_omp,
                timeout_secs=0.5,
                base_tmp_dir=self.tmp_root,
            )
        elapsed = time.monotonic() - start
        self.assertLess(elapsed, 15.0)
        self.assertEqual(os.listdir(self.tmp_root), [])

    def test_poll_once_truncates_oversized_output(self) -> None:
        fake_omp = _write_executable_script(
            self.root,
            "fake-omp-big",
            f"""#!{sys.executable}
print("x" * 200)
""",
        )
        k8s = FakeK8sClient(
            annotations={
                agent.ANN_ASSIGNED_TASK: "task-big",
                agent.ANN_TASK_INPUT_CM: "cm-big",
                agent.ANN_TASK_ATTEMPT: "1",
            },
            configmaps={"cm-big": {"prompt": "big"}},
        )
        runner = agent.AgentRunner(
            k8s,
            model_name="anthropic/claude-sonnet-4-5",
            omp_bin=fake_omp,
            max_annotation_bytes=64,
            base_tmp_dir=self.tmp_root,
        )

        self.assertEqual(runner.poll_once(), "succeeded")
        output = k8s.annotations[agent.ANN_TASK_OUTPUT]
        self.assertLessEqual(len(output.encode("utf-8")), 64)
        self.assertTrue(output.endswith(agent.TRUNCATION_MARKER))

    def test_request_shutdown_terminates_active_subprocess(self) -> None:
        started_marker = os.path.join(self.root, "started")
        fake_omp = _write_executable_script(
            self.root,
            "fake-omp-sleep",
            f"""#!{sys.executable}
import time
with open({started_marker!r}, "w", encoding="utf-8") as f:
    f.write("ready")
time.sleep(30)
""",
        )
        k8s = FakeK8sClient(
            annotations={
                agent.ANN_ASSIGNED_TASK: "task-sleep",
                agent.ANN_TASK_INPUT_CM: "cm-sleep",
                agent.ANN_TASK_ATTEMPT: "1",
            },
            configmaps={"cm-sleep": {"prompt": "sleep"}},
        )
        runner = agent.AgentRunner(
            k8s,
            model_name="anthropic/claude-sonnet-4-5",
            omp_bin=fake_omp,
            base_tmp_dir=self.tmp_root,
        )

        outcome: list[str] = []

        def run_poll() -> None:
            outcome.append(runner.poll_once())

        thread = threading.Thread(target=run_poll)
        thread.start()
        _wait_for("fake-omp to start", lambda: os.path.exists(started_marker), seconds=5.0)
        runner.request_shutdown()
        thread.join(timeout=5.0)

        self.assertFalse(thread.is_alive(), "poll_once did not exit promptly after shutdown")
        self.assertEqual(outcome, ["interrupted"])
        self.assertEqual(k8s.patches, [])
        self.assertEqual(os.listdir(self.tmp_root), [])


class RealOmpEndToEndTests(unittest.TestCase):
    """End-to-end test: AgentRunner -> real omp -> hiveplane-proxy -> omp auth-gateway."""

    REPLY = "omp-runner-e2e-ok"
    UPSTREAM_USAGE = {"input": 81, "cache_read": 30, "cache_write": 5, "output": 7}
    TOKENS_PER_CALL = sum(UPSTREAM_USAGE.values())

    @classmethod
    def _resolve_binaries(cls) -> tuple[str | None, str | None]:
        omp_bin = os.environ.get("OMP_BIN") or shutil.which("omp")
        proxy_bin = os.environ.get("PROXY_BIN")
        if not proxy_bin:
            candidate = os.path.join(REPO_ROOT, "target", "debug", "hiveplane-proxy")
            if os.path.isfile(candidate) and os.access(candidate, os.X_OK):
                proxy_bin = candidate
        return (
            os.path.abspath(omp_bin) if omp_bin else None,
            os.path.abspath(proxy_bin) if proxy_bin else None,
        )

    def test_end_to_end_task_dispatch_metering_and_cleanup(self) -> None:
        omp_bin, proxy_bin = self._resolve_binaries()
        if not omp_bin or not proxy_bin:
            self.skipTest(
                "requires omp on PATH (or OMP_BIN) and target/debug/hiveplane-proxy (or PROXY_BIN)"
            )

        root = tempfile.mkdtemp(prefix="omp-agent-e2e-")
        gateway_home = os.path.join(root, "gateway")
        runner_tmp = os.path.join(root, "runner-tmp")
        workdir = os.path.join(root, "work")
        for path in (gateway_home, runner_tmp, workdir):
            os.makedirs(path)

        upstream_calls: list[dict[str, str | None]] = []
        reply_text = self.REPLY
        usage = self.UPSTREAM_USAGE

        class MockAnthropicHandler(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def do_GET(self):
                body = json.dumps({"data": [], "has_more": False}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self):
                raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                payload = json.loads(raw.decode("utf-8"))
                upstream_calls.append({"path": self.path, "model": payload.get("model")})
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Connection", "close")
                self.end_headers()

                def send_event(name: str, data: dict) -> None:
                    self.wfile.write(f"event: {name}\ndata: {json.dumps(data)}\n\n".encode("utf-8"))
                    self.wfile.flush()

                send_event(
                    "message_start",
                    {
                        "type": "message_start",
                        "message": {
                            "id": "msg_omp_runner_e2e",
                            "type": "message",
                            "role": "assistant",
                            "model": payload.get("model"),
                            "content": [],
                            "stop_reason": None,
                            "stop_sequence": None,
                            "usage": {
                                "input_tokens": usage["input"],
                                "cache_read_input_tokens": usage["cache_read"],
                                "cache_creation_input_tokens": usage["cache_write"],
                                "output_tokens": 1,
                            },
                        },
                    },
                )
                send_event(
                    "content_block_start",
                    {
                        "type": "content_block_start",
                        "index": 0,
                        "content_block": {"type": "text", "text": ""},
                    },
                )
                send_event(
                    "content_block_delta",
                    {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "text_delta", "text": reply_text},
                    },
                )
                send_event("content_block_stop", {"type": "content_block_stop", "index": 0})
                send_event(
                    "message_delta",
                    {
                        "type": "message_delta",
                        "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                        "usage": {"output_tokens": usage["output"]},
                    },
                )
                send_event("message_stop", {"type": "message_stop"})
                self.close_connection = True

        k8s_lock = threading.Lock()
        k8s_state = {
            "annotations": {
                agent.ANN_ASSIGNED_TASK: "e2e-task-1",
                agent.ANN_TASK_INPUT_CM: "agenttask-e2e-task-1-input",
                agent.ANN_TASK_ATTEMPT: "1",
            },
            "configmaps": {
                "agenttask-e2e-task-1-input": {
                    "prompt": "Reply with one short confirmation token.",
                    "taskAttempt": "1",
                    "timeout": "3m",
                }
            },
            "patches": [],
        }

        class MockK8sHandler(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def _send_json(self, status: int, body: dict) -> None:
                raw = json.dumps(body).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self):
                if self.headers.get("Authorization") != "Bearer test-sa-token":
                    self._send_json(401, {"message": "unauthorized"})
                    return
                with k8s_lock:
                    if self.path == "/api/v1/namespaces/test-ns/pods/omp-agent-e2e":
                        self._send_json(
                            200,
                            {
                                "metadata": {
                                    "name": "omp-agent-e2e",
                                    "namespace": "test-ns",
                                    "annotations": dict(k8s_state["annotations"]),
                                }
                            },
                        )
                        return
                    cm_prefix = "/api/v1/namespaces/test-ns/configmaps/"
                    if self.path.startswith(cm_prefix):
                        cm_name = self.path[len(cm_prefix) :]
                        data = k8s_state["configmaps"].get(cm_name)
                        if data is None:
                            self._send_json(404, {"message": "not found"})
                            return
                        self._send_json(200, {"metadata": {"name": cm_name}, "data": dict(data)})
                        return
                self._send_json(404, {"message": f"unknown path {self.path}"})

            def do_PATCH(self):
                if self.headers.get("Authorization") != "Bearer test-sa-token":
                    self._send_json(401, {"message": "unauthorized"})
                    return
                if self.path != "/api/v1/namespaces/test-ns/pods/omp-agent-e2e":
                    self._send_json(404, {"message": f"unknown patch path {self.path}"})
                    return
                raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                patch = json.loads(raw.decode("utf-8"))
                patched_annotations = (patch.get("metadata") or {}).get("annotations") or {}
                with k8s_lock:
                    k8s_state["patches"].append(dict(patched_annotations))
                    k8s_state["annotations"].update(patched_annotations)
                    updated = dict(k8s_state["annotations"])
                self._send_json(200, {"metadata": {"annotations": updated}})

        upstream_port, broker_port, gateway_port, proxy_port, k8s_port = (
            _free_port() for _ in range(5)
        )
        broker_url = f"http://127.0.0.1:{broker_port}"
        gateway_url = f"http://127.0.0.1:{gateway_port}"
        proxy_url = f"http://127.0.0.1:{proxy_port}"
        k8s_url = f"http://127.0.0.1:{k8s_port}"

        upstream = ThreadingHTTPServer(("127.0.0.1", upstream_port), MockAnthropicHandler)
        k8s_server = ThreadingHTTPServer(("127.0.0.1", k8s_port), MockK8sHandler)
        threading.Thread(target=upstream.serve_forever, daemon=True).start()
        threading.Thread(target=k8s_server.serve_forever, daemon=True).start()

        processes: list[subprocess.Popen] = []
        logs: dict[str, object] = {}

        def clean_env(home: str, **extra: str) -> dict[str, str]:
            return {"PATH": "/usr/bin:/bin", "HOME": home, "TMPDIR": root, "LANG": "C", **extra}

        def spawn(name: str, argv: list[str], env: dict[str, str]) -> subprocess.Popen:
            handle = open(os.path.join(root, f"{name}.log"), "w+", encoding="utf-8")
            logs[name] = handle
            proc = subprocess.Popen(
                argv,
                env=env,
                stdout=handle,
                stderr=subprocess.STDOUT,
                cwd=workdir,
            )
            processes.append(proc)
            return proc

        def dump_logs() -> str:
            chunks = []
            for name, handle in logs.items():
                handle.flush()
                handle.seek(0)
                chunks.append(f"--- {name} ---\n{handle.read()[-1500:]}")
            return "\n".join(chunks)

        try:
            spawn(
                "broker",
                [omp_bin, "auth-broker", "serve", f"--bind=127.0.0.1:{broker_port}"],
                clean_env(gateway_home),
            )
            _wait_for("omp auth-broker", lambda: _http_get(f"{broker_url}/v1/healthz"))
            subprocess.run(
                [omp_bin, "auth-broker", "migrate", "--from-local", "--include-env"],
                env=clean_env(
                    gateway_home,
                    OMP_AUTH_BROKER_URL=broker_url,
                    ANTHROPIC_API_KEY="dummy-anthropic-runner-e2e-key",
                ),
                check=True,
                capture_output=True,
                cwd=workdir,
            )

            spawn(
                "gateway",
                [omp_bin, "auth-gateway", "serve", f"--bind=127.0.0.1:{gateway_port}"],
                clean_env(
                    gateway_home,
                    OMP_AUTH_BROKER_URL=broker_url,
                    ANTHROPIC_BASE_URL=f"http://127.0.0.1:{upstream_port}",
                ),
            )
            _wait_for("omp auth-gateway", lambda: _http_get(f"{gateway_url}/healthz"))
            with open(
                os.path.join(gateway_home, ".omp", "auth-gateway.token"),
                encoding="utf-8",
            ) as handle:
                gateway_token = handle.read().strip()

            def pick_served_model() -> str | None:
                listing = json.loads(_http_get(f"{gateway_url}/v1/models", gateway_token))
                ids = [row["id"] for row in listing["data"] if row["id"].startswith("anthropic/")]
                return next((model_id for model_id in ids if "sonnet" in model_id), ids[0] if ids else None)

            model = _wait_for("gateway to serve an Anthropic model", pick_served_model)

            spawn(
                "proxy",
                [proxy_bin],
                clean_env(
                    root,
                    PORT=str(proxy_port),
                    OMP_GATEWAY_BASE_URL=gateway_url,
                    OMP_GATEWAY_API_KEY=gateway_token,
                ),
            )
            _wait_for("hiveplane-proxy", lambda: _http_get(f"{proxy_url}/healthz") is not None)

            k8s_client = agent.K8sClient(
                base_url=k8s_url,
                namespace="test-ns",
                pod_name="omp-agent-e2e",
                token="test-sa-token",
                token_path=None,
                ca_path=None,
            )
            runner = agent.AgentRunner(
                k8s_client,
                model_name=model,
                proxy_url=f"{proxy_url}/omp",
                omp_bin=omp_bin,
                base_tmp_dir=runner_tmp,
                base_path="/usr/bin:/bin",
                agent_name="omp-agent-e2e",
            )

            status = runner.poll_once()
            self.assertEqual(
                status,
                "succeeded",
                f"expected task to succeed, got {status}; state={k8s_state}\n{dump_logs()}",
            )
            self.assertEqual(k8s_state["annotations"].get(agent.ANN_TASK_RESULT), "succeeded")
            self.assertIn(
                self.REPLY,
                k8s_state["annotations"].get(agent.ANN_TASK_OUTPUT, ""),
            )
            # Isolated per-attempt directory must be cleaned up.
            self.assertEqual(os.listdir(runner_tmp), [])

            # Repeated poll must dedupe without invoking upstream again.
            calls_after_first = len(upstream_calls)
            self.assertGreaterEqual(calls_after_first, 1)
            self.assertEqual(runner.poll_once(), "duplicate")
            self.assertEqual(len(upstream_calls), calls_after_first)

            # Give the proxy a moment to flush stream metering, then verify exact token counts.
            time.sleep(0.5)
            metrics = _http_get(f"{proxy_url}/metrics")
            self.assertNotIn(
                "hiveplane_proxy_usage_unreadable_total{",
                metrics,
                f"proxy could not read usage from pi-native response:\n{metrics}",
            )
            token_lines = [
                line
                for line in metrics.splitlines()
                if line.startswith("hiveplane_proxy_tokens_total{")
            ]
            self.assertTrue(
                any(
                    'provider="OmpGateway"' in line and f'model="{model}"' in line
                    for line in token_lines
                ),
                f"missing OmpGateway token metric for {model}:\n{metrics}",
            )
            metered = sum(int(line.rsplit(" ", 1)[1]) for line in token_lines)
            expected = self.TOKENS_PER_CALL * len(upstream_calls)
            self.assertEqual(
                metered,
                expected,
                f"metered {metered}, expected {expected} ({len(upstream_calls)} calls):\n{metrics}",
            )
        finally:
            for proc in reversed(processes):
                proc.terminate()
            for proc in processes:
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
            upstream.shutdown()
            upstream.server_close()
            k8s_server.shutdown()
            k8s_server.server_close()
            for handle in logs.values():
                handle.close()
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
