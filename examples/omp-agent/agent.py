#!/usr/bin/env python3
"""Reference long-running Hiveplane agent runner backed by `omp`.

Polls its own Pod annotations for Hiveplane task assignments, reads the task
prompt from the referenced input ConfigMap, executes `omp -p` against the
co-located `hiveplane-proxy` `/omp` endpoint inside an isolated per-attempt
temp directory, and patches the task result back onto the Pod annotations.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import signal
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from typing import Any, Callable, Iterable

DEFAULT_PROVIDERS = ("anthropic", "openai", "google")
DEFAULT_OMP_PROXY_URL = "http://localhost:9099/omp"
DEFAULT_POLL_INTERVAL_SECS = 2.0
DEFAULT_K8S_TIMEOUT_SECS = 15.0
MAX_ANNOTATION_BYTES = 64 * 1024
MAX_ERROR_STREAM_CHARS = 4096
TRUNCATION_MARKER = "... [truncated]"
OMP_PROXY_KEY_ENV = "OMP_PROXY_KEY"
OMP_PROXY_KEY_PLACEHOLDER = "placeholder-the-proxy-replaces"

TOKEN_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/token"
CA_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"

ANN_ASSIGNED_TASK = "hiveplane.dev/assigned-task"
ANN_TASK_INPUT_CM = "hiveplane.dev/task-input-configmap"
ANN_TASK_ATTEMPT = "hiveplane.dev/task-attempt"
ANN_TASK_RESULT = "hiveplane.dev/task-result"
ANN_TASK_OUTPUT = "hiveplane.dev/task-output"
ANN_TASK_ERROR = "hiveplane.dev/task-error"

PROVIDER_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
DURATION_RE = re.compile(r"^([0-9]+)(s|m|h|d)$")
DURATION_MULTIPLIERS = {"s": 1, "m": 60, "h": 3600, "d": 86400}


def log(message: str) -> None:
    print(f"[omp-agent] {message}", flush=True)


def parse_duration_seconds(raw: str | None) -> float | None:
    """Parse a positive duration string (e.g. '30s', '10m', '2h', '1d', or '120')."""
    if raw is None:
        return None
    text = raw.strip()
    if not text:
        return None
    match = DURATION_RE.match(text)
    if match:
        amount = int(match.group(1))
        if amount <= 0:
            return None
        return float(amount * DURATION_MULTIPLIERS[match.group(2)])
    try:
        seconds = float(text)
    except ValueError:
        return None
    if seconds <= 0 or seconds != seconds or seconds == float("inf"):
        return None
    return seconds


def _validate_provider_name(name: str) -> str:
    cleaned = name.strip()
    if not cleaned or not PROVIDER_NAME_RE.match(cleaned):
        raise ValueError(f"invalid omp provider name: {name!r}")
    return cleaned


def parse_providers(model_name: str, extra_providers: str | None = None) -> list[str]:
    """Build a deduplicated, ordered list of omp provider names."""
    providers: list[str] = []
    seen: set[str] = set()

    def add(candidate: str) -> None:
        validated = _validate_provider_name(candidate)
        if validated not in seen:
            seen.add(validated)
            providers.append(validated)

    model = model_name.strip()
    if "/" in model:
        prefix, _rest = model.split("/", 1)
        if prefix.strip():
            add(prefix)

    if extra_providers:
        for item in extra_providers.split(","):
            stripped = item.strip()
            if stripped:
                add(stripped)

    for default_provider in DEFAULT_PROVIDERS:
        add(default_provider)

    return providers


def render_models_yml(proxy_url: str, providers: Iterable[str]) -> str:
    """Render `.omp/agent/models.yml` pointing each provider at the proxy `/omp` route."""
    cleaned_url = proxy_url.strip()
    if not cleaned_url or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in cleaned_url):
        raise ValueError(f"invalid OMP proxy URL: {proxy_url!r}")

    ordered_providers: list[str] = []
    seen: set[str] = set()
    for provider in providers:
        validated = _validate_provider_name(provider)
        if validated not in seen:
            seen.add(validated)
            ordered_providers.append(validated)

    if not ordered_providers:
        raise ValueError("at least one provider is required for models.yml")

    # JSON double-quoted strings are valid YAML 1.2 scalars and prevent YAML injection.
    quoted_url = json.dumps(cleaned_url)
    lines = ["providers:"]
    for provider in ordered_providers:
        lines.extend(
            [
                f"  {provider}:",
                "    transport: pi-native",
                f"    baseUrl: {quoted_url}",
                f"    apiKey: {OMP_PROXY_KEY_ENV}",
            ]
        )
    return "\n".join(lines) + "\n"


def truncate_utf8(
    text: str,
    max_bytes: int = MAX_ANNOTATION_BYTES,
    marker: str = TRUNCATION_MARKER,
) -> str:
    """Truncate `text` so its UTF-8 encoding never exceeds `max_bytes`."""
    if max_bytes <= 0:
        return ""
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text

    marker_bytes = marker.encode("utf-8")
    if len(marker_bytes) >= max_bytes:
        return marker_bytes[:max_bytes].decode("utf-8", errors="ignore")

    budget = max_bytes - len(marker_bytes)
    prefix = encoded[:budget].decode("utf-8", errors="ignore")
    return prefix + marker


def build_omp_env(
    home_dir: str,
    tmp_dir: str,
    base_path: str | None = None,
) -> dict[str, str]:
    """Return a sanitized environment for the `omp` subprocess."""
    path_value = base_path if base_path is not None else os.environ.get("PATH")
    if not path_value:
        path_value = "/usr/local/bin:/usr/bin:/bin"
    return {
        "PATH": path_value,
        "HOME": home_dir,
        "TMPDIR": tmp_dir,
        "LANG": "C.UTF-8",
        OMP_PROXY_KEY_ENV: OMP_PROXY_KEY_PLACEHOLDER,
    }


def _signal_process_group(proc: subprocess.Popen[str], sig: int) -> None:
    if proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, sig)
        return
    except (AttributeError, ProcessLookupError, PermissionError, OSError):
        pass
    try:
        if sig == signal.SIGKILL:
            proc.kill()
        else:
            proc.terminate()
    except OSError:
        pass


def _close_pipes(proc: subprocess.Popen[str]) -> None:
    for stream in (proc.stdout, proc.stderr):
        if stream is not None:
            try:
                stream.close()
            except OSError:
                pass


def _terminate_process(proc: subprocess.Popen[str], grace_secs: float = 5.0) -> None:
    if proc.poll() is not None:
        return
    _signal_process_group(proc, signal.SIGTERM)
    try:
        proc.wait(timeout=grace_secs)
    except subprocess.TimeoutExpired:
        _signal_process_group(proc, signal.SIGKILL)
        try:
            proc.wait(timeout=grace_secs)
        except subprocess.TimeoutExpired:
            pass


def _drain_after_terminate(proc: subprocess.Popen[str], timeout_secs: float = 2.0) -> tuple[str, str]:
    try:
        stdout, stderr = proc.communicate(timeout=timeout_secs)
        return stdout or "", stderr or ""
    except subprocess.TimeoutExpired:
        _signal_process_group(proc, signal.SIGKILL)
        _close_pipes(proc)
        try:
            proc.wait(timeout=1.0)
        except subprocess.TimeoutExpired:
            pass
        return "", ""


def _format_omp_failure(returncode: int, stderr: str, stdout: str) -> str:
    parts = [f"omp exited with status {returncode}"]
    stderr_tail = stderr.strip()[-MAX_ERROR_STREAM_CHARS:]
    stdout_tail = stdout.strip()[-MAX_ERROR_STREAM_CHARS:]
    if stderr_tail:
        parts.append(f"stderr: {stderr_tail}")
    if stdout_tail:
        parts.append(f"stdout: {stdout_tail}")
    return "; ".join(parts)


def run_omp_task(
    prompt: str,
    model_name: str,
    proxy_url: str = DEFAULT_OMP_PROXY_URL,
    *,
    omp_bin: str = "omp",
    extra_providers: str | None = None,
    timeout_secs: float | None = None,
    base_tmp_dir: str | None = None,
    base_path: str | None = None,
    on_process_start: Callable[[subprocess.Popen[str]], None] | None = None,
    on_process_exit: Callable[[], None] | None = None,
    stop_event: threading.Event | None = None,
) -> str:
    """Execute one task attempt via `omp -p` inside an isolated temp directory."""
    cleaned_model = model_name.strip()
    if not cleaned_model or cleaned_model.startswith("-"):
        raise ValueError(f"invalid HIVEPLANE_MODEL_NAME: {model_name!r}")

    providers = parse_providers(cleaned_model, extra_providers=extra_providers)
    models_yml = render_models_yml(proxy_url, providers)

    attempt_dir = tempfile.mkdtemp(prefix="omp-attempt-", dir=base_tmp_dir)
    proc: subprocess.Popen[str] | None = None
    try:
        home_dir = os.path.join(attempt_dir, "home")
        agent_dir = os.path.join(home_dir, ".omp", "agent")
        work_dir = os.path.join(attempt_dir, "work")
        os.makedirs(agent_dir, exist_ok=True)
        os.makedirs(work_dir, exist_ok=True)

        models_path = os.path.join(agent_dir, "models.yml")
        with open(models_path, "w", encoding="utf-8") as handle:
            handle.write(models_yml)

        env = build_omp_env(home_dir=home_dir, tmp_dir=attempt_dir, base_path=base_path)
        cmd = [omp_bin, "-p", "--no-extensions", "--model", cleaned_model, "--", prompt]

        proc = subprocess.Popen(
            cmd,
            cwd=work_dir,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            start_new_session=True,
        )
        if on_process_start is not None:
            on_process_start(proc)

        deadline = (time.monotonic() + timeout_secs) if timeout_secs is not None else None
        stdout = ""
        stderr = ""
        while True:
            if stop_event is not None and stop_event.is_set():
                _terminate_process(proc)
                _drain_after_terminate(proc)
                raise RuntimeError("omp interrupted by shutdown signal")
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    _terminate_process(proc)
                    stdout, stderr = _drain_after_terminate(proc)
                    detail = _format_omp_failure(proc.returncode or -1, stderr, stdout)
                    raise RuntimeError(f"omp timed out after {timeout_secs}s ({detail})")
                wait_slice = min(0.5, remaining) if stop_event is not None else remaining
            else:
                wait_slice = 0.5 if stop_event is not None else None

            try:
                stdout, stderr = proc.communicate(timeout=wait_slice)
                break
            except subprocess.TimeoutExpired as exc:
                if deadline is not None and time.monotonic() >= deadline:
                    _terminate_process(proc)
                    stdout, stderr = _drain_after_terminate(proc)
                    detail = _format_omp_failure(proc.returncode or -1, stderr, stdout)
                    raise RuntimeError(
                        f"omp timed out after {timeout_secs}s ({detail})"
                    ) from exc

        if proc.returncode != 0:
            raise RuntimeError(_format_omp_failure(proc.returncode, stderr or "", stdout or ""))

        return (stdout or "").strip()
    finally:
        if proc is not None and proc.poll() is None:
            _terminate_process(proc)
        if on_process_exit is not None:
            on_process_exit()
        shutil.rmtree(attempt_dir, ignore_errors=True)


class K8sClient:
    """Minimal stdlib Kubernetes API client for Pod annotation polling and ConfigMaps."""

    def __init__(
        self,
        base_url: str,
        namespace: str,
        pod_name: str,
        *,
        token_path: str | None = TOKEN_PATH,
        ca_path: str | None = CA_PATH,
        token: str | None = None,
        timeout_secs: float = DEFAULT_K8S_TIMEOUT_SECS,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.namespace = namespace
        self.pod_name = pod_name
        self.token_path = token_path
        self.ca_path = ca_path
        self.token = token
        self.timeout_secs = timeout_secs

    @classmethod
    def from_env(cls) -> "K8sClient":
        k8s_host = os.environ.get("KUBERNETES_SERVICE_HOST", "kubernetes.default.svc").strip()
        if ":" in k8s_host and not (k8s_host.startswith("[") and k8s_host.endswith("]")):
            k8s_host = f"[{k8s_host}]"
        k8s_port = os.environ.get("KUBERNETES_SERVICE_PORT", "443").strip()
        namespace = os.environ.get("HIVEPLANE_NAMESPACE", "default")
        pod_name = os.environ.get("HIVEPLANE_POD_NAME") or os.environ.get("HOSTNAME", "unknown")
        return cls(
            base_url=f"https://{k8s_host}:{k8s_port}",
            namespace=namespace,
            pod_name=pod_name,
        )

    def _read_token(self) -> str | None:
        if self.token is not None:
            return self.token
        if not self.token_path:
            return None
        with open(self.token_path, encoding="utf-8") as token_file:
            return token_file.read().strip()

    def _ssl_context(self) -> ssl.SSLContext | None:
        if not self.base_url.startswith("https://"):
            return None
        if self.ca_path:
            return ssl.create_default_context(cafile=self.ca_path)
        return ssl.create_default_context()

    def request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        url = f"{self.base_url}{path}"
        headers = {
            "Content-Type": (
                "application/merge-patch+json" if method == "PATCH" else "application/json"
            ),
            "Accept": "application/json",
        }
        token = self._read_token()
        if token:
            headers["Authorization"] = f"Bearer {token}"

        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(url, data=data, headers=headers, method=method)

        with urllib.request.urlopen(
            req,
            timeout=self.timeout_secs,
            context=self._ssl_context(),
        ) as response:
            raw = response.read()
            return json.loads(raw.decode("utf-8")) if raw else {}

    def get_pod_annotations(self) -> dict[str, str]:
        pod = self.request(
            "GET",
            f"/api/v1/namespaces/{self.namespace}/pods/{self.pod_name}",
        )
        metadata = pod.get("metadata") or {}
        annotations = metadata.get("annotations") or {}
        return dict(annotations)

    def patch_pod_annotations(self, annotations: dict[str, str]) -> dict[str, Any]:
        return self.request(
            "PATCH",
            f"/api/v1/namespaces/{self.namespace}/pods/{self.pod_name}",
            {"metadata": {"annotations": annotations}},
        )

    def get_configmap_data(self, name: str) -> dict[str, str]:
        configmap = self.request(
            "GET",
            f"/api/v1/namespaces/{self.namespace}/configmaps/{name}",
        )
        return dict(configmap.get("data") or {})


class AgentRunner:
    """Polls Pod annotations and executes assigned tasks using `omp`."""

    def __init__(
        self,
        k8s: K8sClient,
        *,
        model_name: str,
        proxy_url: str = DEFAULT_OMP_PROXY_URL,
        omp_bin: str = "omp",
        extra_providers: str | None = None,
        poll_interval_secs: float = DEFAULT_POLL_INTERVAL_SECS,
        default_timeout_secs: float | None = None,
        max_annotation_bytes: int = MAX_ANNOTATION_BYTES,
        base_tmp_dir: str | None = None,
        base_path: str | None = None,
        agent_name: str = "unknown",
    ) -> None:
        self.k8s = k8s
        self.model_name = model_name
        self.proxy_url = proxy_url
        self.omp_bin = omp_bin
        self.extra_providers = extra_providers
        self.poll_interval_secs = poll_interval_secs
        self.default_timeout_secs = default_timeout_secs
        self.max_annotation_bytes = max_annotation_bytes
        self.base_tmp_dir = base_tmp_dir
        self.base_path = base_path
        self.agent_name = agent_name

        self.last_assignment_key: str | None = None
        self._stop_event = threading.Event()
        self._active_proc: subprocess.Popen[str] | None = None

    @classmethod
    def from_env(cls, k8s: K8sClient | None = None) -> "AgentRunner":
        client = k8s or K8sClient.from_env()
        poll_raw = os.environ.get("OMP_POLL_INTERVAL_SECS", str(DEFAULT_POLL_INTERVAL_SECS))
        poll_interval = parse_duration_seconds(poll_raw) or DEFAULT_POLL_INTERVAL_SECS
        default_timeout = parse_duration_seconds(os.environ.get("OMP_TASK_TIMEOUT_SECS"))
        proxy_url = os.environ.get("OMP_PROXY_URL", DEFAULT_OMP_PROXY_URL).strip()
        if not proxy_url:
            proxy_url = DEFAULT_OMP_PROXY_URL
        return cls(
            client,
            model_name=os.environ.get("HIVEPLANE_MODEL_NAME", ""),
            proxy_url=proxy_url,
            omp_bin=os.environ.get("OMP_BIN", "omp"),
            extra_providers=os.environ.get("OMP_PROVIDERS"),
            poll_interval_secs=poll_interval,
            default_timeout_secs=default_timeout,
            agent_name=os.environ.get("HIVEPLANE_AGENT_NAME", "unknown"),
        )

    def request_shutdown(self) -> None:
        """Signal the runner loop to stop and terminate any active `omp` subprocess group."""
        self._stop_event.set()
        proc = self._active_proc
        if proc is not None and proc.poll() is None:
            _signal_process_group(proc, signal.SIGTERM)

    def _on_process_start(self, proc: subprocess.Popen[str]) -> None:
        self._active_proc = proc
        if self._stop_event.is_set() and proc.poll() is None:
            _signal_process_group(proc, signal.SIGTERM)

    def _on_process_exit(self) -> None:
        self._active_proc = None

    def poll_once(self) -> str:
        """Inspect Pod annotations once and run a newly assigned task if present."""
        annotations = self.k8s.get_pod_annotations()
        task_name = annotations.get(ANN_ASSIGNED_TASK)
        if not task_name:
            self.last_assignment_key = None
            return "idle"

        annotated_attempt = annotations.get(ANN_TASK_ATTEMPT)
        if annotations.get(ANN_TASK_RESULT) in {"succeeded", "failed"}:
            if annotated_attempt:
                self.last_assignment_key = f"{task_name}:{annotated_attempt}"
            return "duplicate"

        if annotated_attempt and f"{task_name}:{annotated_attempt}" == self.last_assignment_key:
            return "duplicate"

        configmap_name = annotations.get(ANN_TASK_INPUT_CM, "")
        configmap_data = self.k8s.get_configmap_data(configmap_name) if configmap_name else {}
        attempt = annotated_attempt or configmap_data.get("taskAttempt", "1")
        assignment_key = f"{task_name}:{attempt}"

        if assignment_key == self.last_assignment_key:
            return "duplicate"

        prompt = configmap_data.get("prompt", "")
        task_timeout = parse_duration_seconds(configmap_data.get("timeout"))
        timeout_secs = task_timeout if task_timeout is not None else self.default_timeout_secs

        log(
            f"received task={task_name} attempt={attempt} "
            f"configmap={configmap_name} model={self.model_name}"
        )

        try:
            raw_output = run_omp_task(
                prompt=prompt,
                model_name=self.model_name,
                proxy_url=self.proxy_url,
                omp_bin=self.omp_bin,
                extra_providers=self.extra_providers,
                timeout_secs=timeout_secs,
                base_tmp_dir=self.base_tmp_dir,
                base_path=self.base_path,
                on_process_start=self._on_process_start,
                on_process_exit=self._on_process_exit,
                stop_event=self._stop_event,
            )
        except Exception as exc:  # pylint: disable=broad-except
            if self._stop_event.is_set():
                log(f"task {task_name} attempt={attempt} interrupted by shutdown signal")
                return "interrupted"
            error_text = truncate_utf8(str(exc), self.max_annotation_bytes)
            log(f"task {task_name} attempt={attempt} failed: {error_text[:200]}")
            self.k8s.patch_pod_annotations(
                {
                    ANN_TASK_RESULT: "failed",
                    ANN_TASK_ERROR: error_text,
                }
            )
            self.last_assignment_key = assignment_key
            return "failed"

        if self._stop_event.is_set():
            log(f"task {task_name} attempt={attempt} interrupted during shutdown")
            return "interrupted"

        output = truncate_utf8(raw_output, self.max_annotation_bytes)
        log(f"task {task_name} attempt={attempt} succeeded ({len(output.encode('utf-8'))} bytes)")
        self.k8s.patch_pod_annotations(
            {
                ANN_TASK_RESULT: "succeeded",
                ANN_TASK_OUTPUT: output,
            }
        )
        self.last_assignment_key = assignment_key
        return "succeeded"

    def run_forever(self) -> None:
        log(
            f"starting agent={self.agent_name} pod={self.k8s.pod_name} "
            f"ns={self.k8s.namespace} model={self.model_name} proxy={self.proxy_url}"
        )
        while not self._stop_event.is_set():
            try:
                self.poll_once()
            except Exception as exc:  # pylint: disable=broad-except
                print(f"[omp-agent] poll error: {exc}", file=sys.stderr, flush=True)
            self._stop_event.wait(self.poll_interval_secs)
        log("shutdown complete")


def main() -> None:
    runner = AgentRunner.from_env()

    def handle_signal(_sig: int, _frame: Any) -> None:
        runner.request_shutdown()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    runner.run_forever()


if __name__ == "__main__":
    main()
