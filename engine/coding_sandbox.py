"""Allowlisted network egress proxy and isolated coding-phase execution sandbox."""

from __future__ import annotations

import argparse
import contextlib
import errno
import http.client
import ipaddress
import json
import os
import posixpath
import secrets
import selectors
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Generator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import FrameType
from typing import IO, Any, Literal, cast
from urllib.parse import urlsplit

from engine.sandbox.proc_utils import drain_pipe_selector, pgroup_alive, run_accept_loop
from engine.sandbox.runtime import (
    DEFAULT_CLEANUP_TIMEOUT_SEC,
    DEFAULT_IMAGE,
    SANDBOX_RUN_LABEL_KEY,
    RuntimeKind,
    SandboxConfig,
    SandboxError,
    SandboxValidationError,
    _execute_container,
    _is_missing_local_image_error,
    _missing_image_message,
    _validate_image,
    _validate_run_id,
    detect_runtime,
    is_selinux_enforcing,
    oci_mount_tempdir,
    short_uds_tempdir,
    validate_uds_path,
)

CodingNetworkPolicy = Literal["api-allowlist-oci", "api-allowlist-proxy"]
ENFORCED_CODING_NETWORK_POLICIES: frozenset[str] = frozenset({"api-allowlist-oci", "api-allowlist-proxy"})

_MAX_HEADER_BYTES = 64 * 1024
_MAX_BODY_BYTES = 32 * 1024 * 1024
_CLIENT_READ_TIMEOUT_SEC = 30.0
_STDERR_TAIL_CHARS = 2000
_CONTAINER_EGRESS_DIR = "/run/proofrig-egress"
_CONTAINER_EGRESS_SOCK = "/run/proofrig-egress/proxy.sock"
_CONTAINER_BRIDGE_DIR = "/run/proofrig-bridge"
_CGNAT_NETWORK = ipaddress.ip_network("100.64.0.0/10")
_HOP_BY_HOP_HEADERS = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailers",
        "transfer-encoding",
        "upgrade",
    }
)
_OCI_PASSTHROUGH_ENV_KEYS: tuple[str, ...] = (
    "ANTHROPIC_API_KEY",
    "OPENAI_API_KEY",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "OPENROUTER_API_KEY",
)

# Standalone stdlib loopback TCP -> Unix domain socket bridge run inside --network=none containers.
_CONTAINER_BRIDGE_SCRIPT = r'''"""Loopback TCP to host UDS bridge for --network=none coding containers."""

from __future__ import annotations

import os
import selectors
import signal
import socket
import subprocess
import sys
import threading


def _relay_pair(left: socket.socket, right: socket.socket, stop_ev: threading.Event) -> None:
    sel = selectors.DefaultSelector()
    try:
        left.setblocking(False)
        right.setblocking(False)
        sel.register(left, selectors.EVENT_READ, right)
        sel.register(right, selectors.EVENT_READ, left)
        while not stop_ev.is_set() and sel.get_map():
            events = sel.select(timeout=0.2)
            for key, _ in events:
                src = key.fileobj
                dst = key.data
                assert isinstance(src, socket.socket)
                assert isinstance(dst, socket.socket)
                try:
                    chunk = src.recv(65536)
                except BlockingIOError:
                    continue
                except OSError:
                    chunk = b""
                if not chunk:
                    try:
                        sel.unregister(src)
                    except KeyError, ValueError:
                        pass
                    try:
                        dst.shutdown(socket.SHUT_WR)
                    except OSError:
                        pass
                    continue
                try:
                    dst.setblocking(True)
                    dst.sendall(chunk)
                    dst.setblocking(False)
                except OSError:
                    return
    finally:
        sel.close()
        for sock in (left, right):
            try:
                sock.close()
            except OSError:
                pass


def _probe_uds(uds_path: str) -> None:
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    probe.settimeout(5.0)
    try:
        probe.connect(uds_path)
    finally:
        probe.close()


def main(argv: list[str]) -> int:
    if len(argv) < 3 or argv[1] != "--":
        sys.stderr.write("Usage: bridge.py -- <command> [args...]\n")
        return 2
    uds_path = os.environ.get("PROOFRIG_EGRESS_UDS_PATH", "/run/proofrig-egress/proxy.sock")
    cmd = argv[2:]
    try:
        _probe_uds(uds_path)
    except PermissionError as exc:
        sys.stderr.write(
            f"PROOFRIG_UDS_SELINUX_EACCES: cannot connect to egress socket {uds_path}: {exc}\n"
        )
        return 126
    except OSError as exc:
        sys.stderr.write(f"PROOFRIG_UDS_CONNECT_ERROR: cannot connect to egress socket {uds_path}: {exc}\n")
        return 126

    stop_ev = threading.Event()
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(64)
    srv.settimeout(0.2)
    port = int(srv.getsockname()[1])

    workers: list[threading.Thread] = []

    def _handle_client(client: socket.socket) -> None:
        upstream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            upstream.settimeout(10.0)
            upstream.connect(uds_path)
        except OSError:
            client.close()
            upstream.close()
            return
        _relay_pair(client, upstream, stop_ev)

    def _accept_loop() -> None:
        while not stop_ev.is_set():
            try:
                client, _ = srv.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            t = threading.Thread(target=_handle_client, args=(client,), daemon=True)
            t.start()
            workers.append(t)

    accept_thread = threading.Thread(target=_accept_loop, daemon=True)
    accept_thread.start()

    proxy_url = f"http://127.0.0.1:{port}"
    child_env = dict(os.environ)
    for key in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        child_env[key] = proxy_url
    child_env["NO_PROXY"] = ""
    child_env["no_proxy"] = ""

    proc: subprocess.Popen[bytes] | None = None

    def _forward_sigterm(_signum: int, _frame: object) -> None:
        if proc is not None and proc.poll() is None:
            proc.terminate()

    signal.signal(signal.SIGTERM, _forward_sigterm)
    try:
        proc = subprocess.Popen(cmd, env=child_env)
        return int(proc.wait())
    finally:
        stop_ev.set()
        try:
            srv.close()
        except OSError:
            pass
        accept_thread.join(timeout=1.0)
        for worker in workers:
            worker.join(timeout=0.5)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
'''


@dataclass(frozen=True, slots=True)
class AllowedEndpoint:
    """Validated network egress target allowlist entry."""

    scheme: Literal["http", "https"]
    host: str
    port: int
    path_prefixes: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.scheme not in {"http", "https"}:
            raise SandboxValidationError(f"Unsupported endpoint scheme: {self.scheme!r}")
        if not self.host or any(ch.isspace() for ch in self.host):
            raise SandboxValidationError(f"Invalid endpoint host: {self.host!r}")
        if not isinstance(self.port, int) or isinstance(self.port, bool) or not (1 <= self.port <= 65535):
            raise SandboxValidationError(f"Invalid endpoint port: {self.port!r}")
        if self.scheme == "https" and any(prefix != "/" for prefix in self.path_prefixes):
            raise SandboxValidationError(
                f"Path prefixes are not supported on https CONNECT endpoints: {self.path_prefixes!r}"
            )
        for prefix in self.path_prefixes:
            if not prefix.startswith("/") or any(ch.isspace() for ch in prefix):
                raise SandboxValidationError(f"Invalid endpoint path prefix: {prefix!r}")

    def canonical_url(self) -> str:
        host_repr = f"[{self.host}]" if ":" in self.host else self.host
        base = f"{self.scheme}://{host_repr}:{self.port}"
        if len(self.path_prefixes) == 1:
            return f"{base}{self.path_prefixes[0]}"
        return base


@dataclass(frozen=True, slots=True)
class EgressEvent:
    """Single audited egress decision from `ApiEgressProxy`."""

    timestamp_utc: str
    method: str
    target: str
    host: str
    port: int
    allowed: bool
    reason: str
    status_code: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "timestamp_utc": self.timestamp_utc,
            "method": self.method,
            "target": self.target,
            "host": self.host,
            "port": self.port,
            "allowed": self.allowed,
            "reason": self.reason,
            "status_code": self.status_code,
        }


@dataclass(frozen=True, slots=True)
class CodingSandboxResult:
    """Execution and egress-audit result for an isolated coding-agent run."""

    launched: bool
    exit_code: int | None
    timed_out: bool
    wall_time_ms: float
    stdout_tail: str
    stderr_tail: str
    launch_error: str | None
    egress_blocked_count: int
    egress_blocked_events: tuple[dict[str, Any], ...]
    egress_allowed_count: int
    coding_egress_endpoints: tuple[str, ...]
    cleanup_failed: bool = False
    image_missing: bool = False


def _parse_endpoint_path_prefixes(raw: str, scheme: Literal["http", "https"], raw_path: str) -> tuple[str, ...]:
    if not raw_path or raw_path == "/":
        return ()
    if scheme == "https":
        raise SandboxValidationError(
            f"Path prefixes are not supported on https CONNECT endpoints (use scheme://host[:port]): {raw!r}"
        )
    if ".." in raw_path.split("/"):
        raise SandboxValidationError(f"Path traversal forbidden in allowed API endpoint: {raw!r}")
    return (raw_path,)


def parse_allowed_endpoint(raw: str | AllowedEndpoint) -> AllowedEndpoint:
    """Parse and validate an explicit `scheme://host[:port][/path_prefix]` allowlist entry."""
    if isinstance(raw, AllowedEndpoint):
        return raw
    if not isinstance(raw, str):
        raise SandboxValidationError(f"Allowed endpoint must be str or AllowedEndpoint, got {type(raw).__name__}.")
    cleaned = raw.strip()
    if not cleaned or any(ord(ch) < 32 or ch.isspace() for ch in cleaned):
        raise SandboxValidationError(f"Invalid allowed API endpoint: {raw!r}")
    parts = urlsplit(cleaned)
    scheme = parts.scheme.lower()
    if scheme not in {"http", "https"}:
        raise SandboxValidationError(f"Allowed API endpoint must use http or https scheme: {raw!r}")
    if parts.username is not None or parts.password is not None or parts.query or parts.fragment:
        raise SandboxValidationError(f"Allowed API endpoint must not include userinfo, query, or fragment: {raw!r}")
    if not parts.hostname:
        raise SandboxValidationError(f"Allowed API endpoint missing host: {raw!r}")
    try:
        port = parts.port if parts.port is not None else (443 if scheme == "https" else 80)
    except ValueError as exc:
        raise SandboxValidationError(f"Invalid port in allowed API endpoint {raw!r}: {exc}") from exc

    host = parts.hostname.lower().rstrip(".")
    if not host:
        raise SandboxValidationError(f"Invalid host in allowed API endpoint: {raw!r}")
    prefixes = _parse_endpoint_path_prefixes(raw, scheme, parts.path)
    return AllowedEndpoint(scheme=scheme, host=host, port=port, path_prefixes=prefixes)


def normalize_allowed_endpoints(endpoints: Sequence[AllowedEndpoint | str]) -> tuple[AllowedEndpoint, ...]:
    """Validate a non-empty sequence of allowlisted API endpoints."""
    if not endpoints:
        raise SandboxValidationError("At least one allowed API endpoint is required for enforced coding egress.")
    return tuple(parse_allowed_endpoint(item) for item in endpoints)


def _is_disallowed_ip(ip_str: str, *, allow_loopback_for_tests: bool) -> bool:
    addr = ipaddress.ip_address(ip_str)
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        addr = addr.ipv4_mapped
    if addr.is_loopback:
        return not allow_loopback_for_tests
    if isinstance(addr, ipaddress.IPv4Address) and addr in _CGNAT_NETWORK:
        return True
    return bool(addr.is_private or addr.is_link_local or addr.is_multicast or addr.is_reserved or addr.is_unspecified)


def _validate_literal_ip(
    literal_ip: ipaddress.IPv4Address | ipaddress.IPv6Address,
    port: int,
    *,
    allow_loopback_for_tests: bool,
) -> tuple[list[tuple[int, int, int, str, Any]], str | None]:
    if _is_disallowed_ip(str(literal_ip), allow_loopback_for_tests=allow_loopback_for_tests):
        return [], f"blocked_disallowed_ip:{literal_ip}"
    family = socket.AF_INET6 if literal_ip.version == 6 else socket.AF_INET
    sockaddr: Any = (str(literal_ip), port, 0, 0) if family == socket.AF_INET6 else (str(literal_ip), port)
    return [(family, socket.SOCK_STREAM, 0, "", sockaddr)], None


def _resolve_and_validate_host(
    host: str,
    port: int,
    *,
    allow_loopback_for_tests: bool,
) -> tuple[list[tuple[int, int, int, str, Any]], str | None]:
    normalized_host = host.lower().rstrip(".")
    if (normalized_host == "localhost" or normalized_host.endswith(".localhost")) and not allow_loopback_for_tests:
        return [], "blocked_loopback_hostname"

    try:
        literal_ip = ipaddress.ip_address(normalized_host)
    except ValueError:
        literal_ip = None

    if literal_ip is not None:
        return _validate_literal_ip(literal_ip, port, allow_loopback_for_tests=allow_loopback_for_tests)

    try:
        infos = socket.getaddrinfo(normalized_host, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        return [], f"dns_resolution_failed:{exc}"
    if not infos:
        return [], "dns_resolution_empty"

    blocked_ip = next(
        (
            str(info[4][0])
            for info in infos
            if _is_disallowed_ip(str(info[4][0]), allow_loopback_for_tests=allow_loopback_for_tests)
        ),
        None,
    )
    if blocked_ip is not None:
        return [], f"blocked_resolved_disallowed_ip:{blocked_ip}"
    return list(infos), None


def _single_prefix_matches(clean_path: str, prefix: str) -> bool:
    if prefix == "/":
        return True
    if prefix.endswith("/"):
        return clean_path.startswith(prefix)
    return clean_path == prefix or clean_path.startswith(prefix + "/")


def _path_matches_prefixes(raw_path: str, prefixes: tuple[str, ...]) -> bool:
    clean_path = raw_path.split("?", 1)[0] or "/"
    lowered = clean_path.lower()
    if "\\" in clean_path or "%2e" in lowered or "%2f" in lowered or "%5c" in lowered:
        return False
    segments = clean_path.split("/")
    if not clean_path.startswith("/") or ".." in segments or "." in segments or "//" in clean_path:
        return False
    normalized = posixpath.normpath(clean_path)
    if clean_path.endswith("/") and not normalized.endswith("/"):
        normalized += "/"
    if normalized != clean_path:
        return False
    return not prefixes or any(_single_prefix_matches(clean_path, prefix) for prefix in prefixes)


def _read_http_head(conn: socket.socket) -> tuple[bytes, bytes] | None:
    """Read raw HTTP request headers up to `\\r\\n\\r\\n`, returning `(head_bytes, remainder)` or None on clean EOF."""
    buf = bytearray()
    while True:
        idx = buf.find(b"\r\n\r\n")
        if idx != -1:
            return bytes(buf[:idx]), bytes(buf[idx + 4 :])
        if len(buf) >= _MAX_HEADER_BYTES:
            raise ValueError("HTTP header section exceeds limit.")
        chunk = conn.recv(min(8192, _MAX_HEADER_BYTES - len(buf)))
        if not chunk:
            if not buf:
                return None
            raise ValueError("Truncated HTTP request headers.")
        buf.extend(chunk)


def _read_exact_bytes(conn: socket.socket, initial: bytes, total: int) -> bytes:
    if total > _MAX_BODY_BYTES:
        raise ValueError(f"HTTP request body exceeds {_MAX_BODY_BYTES} byte limit.")
    out = bytearray(initial[:total])
    while len(out) < total:
        chunk = conn.recv(min(65536, total - len(out)))
        if not chunk:
            raise ValueError("Truncated HTTP request body.")
        out.extend(chunk)
    return bytes(out)


def _read_chunked_body(conn: socket.socket, initial: bytes) -> bytes:
    buf = bytearray(initial)
    out = bytearray()

    def _ensure(n: int) -> None:
        while len(buf) < n:
            chunk = conn.recv(65536)
            if not chunk:
                raise ValueError("Truncated chunked HTTP request body.")
            buf.extend(chunk)

    while True:
        while b"\r\n" not in buf:
            chunk = conn.recv(4096)
            if not chunk:
                raise ValueError("Truncated chunked size line.")
            buf.extend(chunk)
        line_end = buf.index(b"\r\n")
        size_line = bytes(buf[:line_end]).split(b";", 1)[0].strip()
        del buf[: line_end + 2]
        size = int(size_line, 16)
        if size == 0:
            break
        if len(out) + size > _MAX_BODY_BYTES:
            raise ValueError(f"Chunked HTTP request body exceeds {_MAX_BODY_BYTES} byte limit.")
        _ensure(size + 2)
        out.extend(buf[:size])
        del buf[: size + 2]
    return bytes(out)


def _parse_headers(header_lines: list[str]) -> list[tuple[str, str]]:
    headers: list[tuple[str, str]] = []
    for line in header_lines:
        if ":" not in line:
            raise ValueError(f"Malformed HTTP header line: {line!r}")
        name, val = line.split(":", 1)
        headers.append((name.strip(), val.strip()))
    return headers


def _send_error_response(conn: socket.socket, status: int, reason: str, message: str) -> None:
    body = (message + "\n").encode("utf-8")
    raw = (
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: text/plain; charset=utf-8\r\n"
        f"Content-Length: {len(body)}\r\n"
        f"X-ProofRig-Egress: blocked\r\n"
        f"Connection: close\r\n\r\n"
    ).encode("ascii") + body
    with contextlib.suppress(OSError):
        conn.sendall(raw)


def _dial_validated(infos: list[tuple[int, int, int, str, Any]], timeout_sec: float) -> socket.socket:
    last_err: OSError | None = None
    for family, socktype, proto, _canon, sockaddr in infos:
        sock = socket.socket(family, socktype, proto)
        sock.settimeout(timeout_sec)
        try:
            sock.connect(sockaddr)
            return sock
        except OSError as exc:
            last_err = exc
            sock.close()
    raise OSError(f"Failed to connect to validated upstream: {last_err}")


class _PinnedIPHTTPConnection(http.client.HTTPConnection):
    """HTTPConnection connecting directly to a pre-validated resolved IP socket."""

    def __init__(
        self,
        host: str,
        port: int,
        *,
        validated_infos: list[tuple[int, int, int, str, Any]],
        timeout: float,
    ) -> None:
        super().__init__(host=host, port=port, timeout=timeout)
        self._validated_infos = validated_infos

    def connect(self) -> None:
        self.sock = _dial_validated(self._validated_infos, float(self.timeout or 30.0))


def _relay_bidirectional(left: socket.socket, right: socket.socket, stop_event: threading.Event) -> None:
    sel = selectors.DefaultSelector()
    try:
        left.setblocking(False)
        right.setblocking(False)
        sel.register(left, selectors.EVENT_READ, right)
        sel.register(right, selectors.EVENT_READ, left)
        while not stop_event.is_set() and sel.get_map():
            for key, _ in sel.select(timeout=0.2):
                src = cast(socket.socket, key.fileobj)
                dst = cast(socket.socket, key.data)
                try:
                    chunk = src.recv(65536)
                except BlockingIOError:
                    continue
                except OSError:
                    chunk = b""
                if not chunk:
                    with contextlib.suppress(KeyError, ValueError):
                        sel.unregister(src)
                    with contextlib.suppress(OSError):
                        dst.shutdown(socket.SHUT_WR)
                    continue
                try:
                    dst.setblocking(True)
                    dst.sendall(chunk)
                    dst.setblocking(False)
                except OSError:
                    return
    finally:
        sel.close()


def _parse_connect_authority(target: str) -> tuple[str, int] | None:
    if target.startswith("["):
        end_bracket = target.find("]")
        if end_bracket == -1 or end_bracket + 2 > len(target) or target[end_bracket + 1] != ":":
            return None
        host = target[1:end_bracket].lower()
        port_raw = target[end_bracket + 2 :]
    else:
        if ":" not in target:
            return None
        host, port_raw = target.rsplit(":", 1)
        host = host.lower().rstrip(".")
    if not host or not port_raw.isdigit():
        return None
    port = int(port_raw)
    if not (1 <= port <= 65535):
        return None
    return host, port


class ApiEgressProxy:
    """Fail-closed pure-stdlib HTTP/CONNECT allowlist proxy with full egress audit logging."""

    def __init__(
        self,
        allowed_endpoints: Sequence[AllowedEndpoint | str],
        *,
        listen_host: str = "127.0.0.1",
        listen_port: int = 0,
        unix_socket_path: Path | None = None,
        allow_loopback_for_tests: bool = False,
        upstream_timeout_sec: float = 30.0,
        audit_log_path: Path | None = None,
    ) -> None:
        self._allowed = normalize_allowed_endpoints(allowed_endpoints)
        self._listen_host = listen_host
        self._listen_port = listen_port
        self._unix_socket_path = unix_socket_path
        self._allow_loopback_for_tests = allow_loopback_for_tests
        self._upstream_timeout_sec = upstream_timeout_sec
        self._audit_log_path = audit_log_path
        self._audit_fh: IO[str] | None = None

        self._lock = threading.Lock()
        self._events: list[EgressEvent] = []
        self._stop_event = threading.Event()
        self._server_sock: socket.socket | None = None
        self._bound_uds_path: Path | None = None
        self._bound_port: int | None = None
        self._accept_thread: threading.Thread | None = None
        self._active_sockets: set[socket.socket] = set()
        self._worker_threads: list[threading.Thread] = []

    @property
    def allowed_endpoints(self) -> tuple[AllowedEndpoint, ...]:
        return self._allowed

    @property
    def proxy_url(self) -> str | None:
        if self._unix_socket_path is not None or self._bound_port is None:
            return None
        return f"http://{self._listen_host}:{self._bound_port}"

    @property
    def unix_socket_path(self) -> Path | None:
        return self._unix_socket_path

    @property
    def egress_events(self) -> tuple[dict[str, Any], ...]:
        with self._lock:
            return tuple(ev.to_dict() for ev in self._events)

    @property
    def egress_blocked_events(self) -> tuple[dict[str, Any], ...]:
        with self._lock:
            return tuple(ev.to_dict() for ev in self._events if not ev.allowed)

    @property
    def egress_blocked_count(self) -> int:
        with self._lock:
            return sum(1 for ev in self._events if not ev.allowed)

    @property
    def egress_allowed_count(self) -> int:
        with self._lock:
            return sum(1 for ev in self._events if ev.allowed)

    def _record_event(
        self,
        *,
        method: str,
        target: str,
        host: str,
        port: int,
        allowed: bool,
        reason: str,
        status_code: int,
    ) -> None:
        event = EgressEvent(
            timestamp_utc=datetime.now(UTC).isoformat(),
            method=method,
            target=target,
            host=host,
            port=port,
            allowed=allowed,
            reason=reason,
            status_code=status_code,
        )
        with self._lock:
            self._events.append(event)
            if self._audit_fh is not None:
                self._audit_fh.write(json.dumps(event.to_dict(), ensure_ascii=True, separators=(",", ":")) + "\n")
                self._audit_fh.flush()

    def _cleanup_failed_start(self, sock: socket.socket | None) -> None:
        self._stop_event.set()
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.close()
        self._server_sock = None
        if self._bound_uds_path is not None:
            with contextlib.suppress(OSError):
                self._bound_uds_path.unlink()
            self._bound_uds_path = None
        with self._lock:
            if self._audit_fh is not None:
                with contextlib.suppress(OSError):
                    self._audit_fh.close()
                self._audit_fh = None

    def start(self) -> ApiEgressProxy:
        if self._server_sock is not None:
            return self
        validated_uds_path = validate_uds_path(self._unix_socket_path) if self._unix_socket_path is not None else None
        if validated_uds_path is not None and (validated_uds_path.exists() or validated_uds_path.is_symlink()):
            raise SandboxValidationError(
                f"Refusing to overwrite existing path before AF_UNIX bind: {str(validated_uds_path)!r}"
            )
        if self._audit_log_path is not None:
            self._audit_log_path.parent.mkdir(parents=True, exist_ok=True)
            self._audit_fh = self._audit_log_path.open("a", encoding="utf-8")
        sock: socket.socket | None = None
        try:
            if validated_uds_path is not None:
                sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
                sock.bind(str(validated_uds_path))
                self._bound_uds_path = validated_uds_path
                validated_uds_path.chmod(0o666)
                sock.listen(64)
                sock.settimeout(0.2)
            else:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                sock.bind((self._listen_host, self._listen_port))
                sock.listen(64)
                sock.settimeout(0.2)
                self._bound_port = int(sock.getsockname()[1])
            self._server_sock = sock
            self._stop_event.clear()
            thread = threading.Thread(target=self._accept_loop, name="proofrig-egress-accept", daemon=True)
            thread.start()
            self._accept_thread = thread
        except BaseException:
            self._cleanup_failed_start(sock)
            raise
        return self

    def close(self) -> None:
        self._stop_event.set()
        if self._server_sock is not None:
            with contextlib.suppress(OSError):
                self._server_sock.close()
            self._server_sock = None
        with self._lock:
            active = list(self._active_sockets)
        for sock in active:
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
            with contextlib.suppress(OSError):
                sock.close()
        if self._accept_thread is not None:
            if self._accept_thread.ident is not None:
                self._accept_thread.join(timeout=2.0)
            self._accept_thread = None
        for thread in self._worker_threads:
            if thread.ident is not None:
                thread.join(timeout=1.0)
        self._worker_threads.clear()
        with self._lock:
            if self._audit_fh is not None:
                with contextlib.suppress(OSError):
                    self._audit_fh.flush()
                    self._audit_fh.close()
                self._audit_fh = None
        if self._bound_uds_path is not None:
            with contextlib.suppress(OSError):
                self._bound_uds_path.unlink()
            self._bound_uds_path = None

    def __enter__(self) -> ApiEgressProxy:
        return self.start()

    def __exit__(self, _exc_type: object, _exc: object, _tb: object) -> None:
        self.close()

    def _accept_loop(self) -> None:
        assert self._server_sock is not None
        run_accept_loop(self._server_sock, self._stop_event, self._handle_client, self._worker_threads)

    def _track_socket(self, sock: socket.socket) -> None:
        with self._lock:
            self._active_sockets.add(sock)

    def _untrack_socket(self, sock: socket.socket) -> None:
        with self._lock:
            self._active_sockets.discard(sock)

    def _match_connect(self, host: str, port: int) -> AllowedEndpoint | None:
        for ep in self._allowed:
            if ep.scheme == "https" and ep.host == host and ep.port == port:
                return ep
        return None

    def _match_http(self, scheme: str, host: str, port: int, path: str) -> AllowedEndpoint | None:
        for ep in self._allowed:
            if (
                ep.scheme == scheme
                and ep.host == host
                and ep.port == port
                and _path_matches_prefixes(path, ep.path_prefixes)
            ):
                return ep
        return None

    def _handle_connect(self, client: socket.socket, target: str) -> None:
        parsed = _parse_connect_authority(target)
        if parsed is None:
            self._record_event(
                method="CONNECT",
                target=target,
                host="",
                port=0,
                allowed=False,
                reason="malformed_connect_authority",
                status_code=403,
            )
            _send_error_response(client, 403, "Forbidden", "Egress blocked: malformed CONNECT target.")
            return
        host, port = parsed
        matched = self._match_connect(host, port)
        if matched is None:
            self._record_event(
                method="CONNECT",
                target=target,
                host=host,
                port=port,
                allowed=False,
                reason="endpoint_not_allowlisted",
                status_code=403,
            )
            _send_error_response(client, 403, "Forbidden", f"Egress blocked: CONNECT {host}:{port} not allowlisted.")
            return

        infos, ip_err = _resolve_and_validate_host(
            host,
            port,
            allow_loopback_for_tests=self._allow_loopback_for_tests,
        )
        if ip_err is not None:
            self._record_event(
                method="CONNECT",
                target=target,
                host=host,
                port=port,
                allowed=False,
                reason=ip_err,
                status_code=403,
            )
            _send_error_response(client, 403, "Forbidden", f"Egress blocked: {ip_err}.")
            return

        upstream: socket.socket | None = None
        try:
            upstream = _dial_validated(infos, self._upstream_timeout_sec)
            self._track_socket(upstream)
            self._record_event(
                method="CONNECT",
                target=target,
                host=host,
                port=port,
                allowed=True,
                reason="allowed_connect",
                status_code=200,
            )
            client.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            _relay_bidirectional(client, upstream, self._stop_event)
        except OSError as exc:
            self._record_event(
                method="CONNECT",
                target=target,
                host=host,
                port=port,
                allowed=False,
                reason=f"upstream_connect_failed:{exc}",
                status_code=502,
            )
            _send_error_response(client, 502, "Bad Gateway", f"Upstream connect failed: {exc}")
        finally:
            if upstream is not None:
                self._untrack_socket(upstream)
                with contextlib.suppress(OSError):
                    upstream.close()

    def _read_request_body(
        self,
        client: socket.socket,
        headers: list[tuple[str, str]],
        remainder: bytes,
    ) -> bytes:
        te_values = [val.strip().lower() for name, val in headers if name.lower() == "transfer-encoding"]
        cl_values = [val.strip() for name, val in headers if name.lower() == "content-length"]
        if te_values and cl_values:
            raise ValueError("Conflicting Transfer-Encoding and Content-Length headers.")
        if len(te_values) > 1:
            raise ValueError("Duplicate Transfer-Encoding headers.")
        if len(cl_values) > 1:
            raise ValueError("Duplicate Content-Length headers.")
        if te_values:
            if te_values[0] != "chunked":
                raise ValueError(f"Unsupported Transfer-Encoding: {te_values[0]!r}")
            return _read_chunked_body(client, remainder)
        if cl_values:
            length_raw = cl_values[0]
            if not length_raw.isdigit():
                raise ValueError(f"Invalid Content-Length: {length_raw!r}")
            return _read_exact_bytes(client, remainder, int(length_raw))
        return b""

    def _forward_http(
        self,
        client: socket.socket,
        *,
        method: str,
        target: str,
        headers: list[tuple[str, str]],
        remainder: bytes,
    ) -> None:
        parts = urlsplit(target)
        scheme = parts.scheme.lower()
        host = (parts.hostname or "").lower().rstrip(".")
        try:
            port = parts.port if parts.port is not None else (443 if scheme == "https" else 80)
        except ValueError:
            port = 0
        req_path = parts.path or "/"
        if scheme != "http" or not host or port <= 0:
            self._record_event(
                method=method,
                target=target,
                host=host,
                port=port,
                allowed=False,
                reason="invalid_http_proxy_target",
                status_code=403,
            )
            _send_error_response(client, 403, "Forbidden", f"Egress blocked: invalid HTTP target {target!r}.")
            return

        matched = self._match_http(scheme, host, port, req_path)
        if matched is None:
            self._record_event(
                method=method,
                target=target,
                host=host,
                port=port,
                allowed=False,
                reason="endpoint_not_allowlisted",
                status_code=403,
            )
            _send_error_response(client, 403, "Forbidden", f"Egress blocked: {target} not allowlisted.")
            return

        infos, ip_err = _resolve_and_validate_host(
            host,
            port,
            allow_loopback_for_tests=self._allow_loopback_for_tests,
        )
        if ip_err is not None:
            self._record_event(
                method=method,
                target=target,
                host=host,
                port=port,
                allowed=False,
                reason=ip_err,
                status_code=403,
            )
            _send_error_response(client, 403, "Forbidden", f"Egress blocked: {ip_err}.")
            return

        body = self._read_request_body(client, headers, remainder)
        forward_headers: dict[str, str] = {}
        for name, val in headers:
            low = name.lower()
            if low in _HOP_BY_HOP_HEADERS or low in {"host", "content-length", "transfer-encoding"}:
                continue
            forward_headers[name] = val
        forward_headers["Connection"] = "close"

        upstream_target = req_path + (f"?{parts.query}" if parts.query else "")
        conn = _PinnedIPHTTPConnection(host, port, validated_infos=infos, timeout=self._upstream_timeout_sec)
        try:
            conn.request(method, upstream_target, body=body if body else None, headers=forward_headers)
            resp = conn.getresponse()
            resp_body = resp.read()
            self._record_event(
                method=method,
                target=target,
                host=host,
                port=port,
                allowed=True,
                reason="allowed_http",
                status_code=resp.status,
            )
            resp_lines = [f"HTTP/1.1 {resp.status} {resp.reason}"]
            for name, val in resp.getheaders():
                low = name.lower()
                if low in _HOP_BY_HOP_HEADERS or low == "content-length":
                    continue
                resp_lines.append(f"{name}: {val}")
            resp_lines.append(f"Content-Length: {len(resp_body)}")
            resp_lines.append("Connection: close")
            head_bytes = ("\r\n".join(resp_lines) + "\r\n\r\n").encode("latin-1")
            client.sendall(head_bytes + resp_body)
        except (OSError, http.client.HTTPException) as exc:
            self._record_event(
                method=method,
                target=target,
                host=host,
                port=port,
                allowed=False,
                reason=f"upstream_http_error:{exc}",
                status_code=502,
            )
            _send_error_response(client, 502, "Bad Gateway", f"Upstream HTTP error: {exc}")
        finally:
            conn.close()

    def _handle_client(self, client: socket.socket) -> None:
        self._track_socket(client)
        try:
            client.settimeout(_CLIENT_READ_TIMEOUT_SEC)
            parsed_head = _read_http_head(client)
            if parsed_head is None:
                return
            head_bytes, remainder = parsed_head
            lines = head_bytes.decode("latin-1").split("\r\n")
            if not lines or not lines[0]:
                _send_error_response(client, 400, "Bad Request", "Empty HTTP request line.")
                return
            req_parts = lines[0].split(" ", 2)
            if len(req_parts) != 3:
                self._record_event(
                    method="INVALID",
                    target=lines[0],
                    host="",
                    port=0,
                    allowed=False,
                    reason="malformed_request_line",
                    status_code=403,
                )
                _send_error_response(client, 403, "Forbidden", "Malformed HTTP request line.")
                return
            method, target, _version = req_parts
            headers = _parse_headers(lines[1:])
            if method.upper() == "CONNECT":
                self._handle_connect(client, target)
            else:
                self._forward_http(client, method=method.upper(), target=target, headers=headers, remainder=remainder)
        except ValueError as exc:
            self._record_event(
                method="INVALID",
                target="",
                host="",
                port=0,
                allowed=False,
                reason=f"malformed_http:{exc}",
                status_code=403,
            )
            _send_error_response(client, 403, "Forbidden", f"Egress blocked: {exc}")
        except OSError:
            return
        finally:
            self._untrack_socket(client)
            with contextlib.suppress(OSError):
                client.close()


class LoopbackToUnixBridge:
    """Host-side or container-side loopback TCP -> Unix domain socket bridge (testable directly)."""

    def __init__(self, unix_socket_path: Path, *, listen_host: str = "127.0.0.1", listen_port: int = 0) -> None:
        self._unix_socket_path = unix_socket_path
        self._listen_host = listen_host
        self._listen_port = listen_port
        self._stop_event = threading.Event()
        self._srv: socket.socket | None = None
        self._bound_port: int | None = None
        self._accept_thread: threading.Thread | None = None
        self._workers: list[threading.Thread] = []

    @property
    def proxy_url(self) -> str:
        if self._bound_port is None:
            raise SandboxError("LoopbackToUnixBridge has not been started.")
        return f"http://{self._listen_host}:{self._bound_port}"

    def start(self) -> LoopbackToUnixBridge:
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((self._listen_host, self._listen_port))
        srv.listen(64)
        srv.settimeout(0.2)
        self._srv = srv
        self._bound_port = int(srv.getsockname()[1])
        self._stop_event.clear()
        self._accept_thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._accept_thread.start()
        return self

    def close(self) -> None:
        self._stop_event.set()
        if self._srv is not None:
            with contextlib.suppress(OSError):
                self._srv.close()
            self._srv = None
        if self._accept_thread is not None:
            self._accept_thread.join(timeout=2.0)
            self._accept_thread = None
        for worker in self._workers:
            worker.join(timeout=1.0)
        self._workers.clear()

    def __enter__(self) -> LoopbackToUnixBridge:
        return self.start()

    def __exit__(self, _exc_type: object, _exc: object, _tb: object) -> None:
        self.close()

    def _accept_loop(self) -> None:
        assert self._srv is not None
        run_accept_loop(self._srv, self._stop_event, self._handle_client, self._workers)

    def _handle_client(self, client: socket.socket) -> None:
        upstream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            upstream.settimeout(10.0)
            upstream.connect(str(self._unix_socket_path))
            _relay_bidirectional(client, upstream, self._stop_event)
        except OSError:
            pass
        finally:
            with contextlib.suppress(OSError):
                client.close()
            with contextlib.suppress(OSError):
                upstream.close()


def _terminate_pgroup(proc: subprocess.Popen[bytes], *, grace_sec: float = 1.5) -> None:
    pgid = proc.pid
    with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
        os.killpg(pgid, signal.SIGTERM)
    deadline = time.monotonic() + grace_sec
    while time.monotonic() < deadline and (proc.poll() is None or pgroup_alive(pgid)):
        time.sleep(0.02)
    if proc.poll() is None or pgroup_alive(pgid):
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(pgid, signal.SIGKILL)
        with contextlib.suppress(subprocess.TimeoutExpired, OSError):
            proc.wait(timeout=1.0)


def _run_subprocess_bounded(
    argv: Sequence[str],
    *,
    cwd: Path,
    env: Mapping[str, str],
    timeout_sec: float,
) -> tuple[bool, int | None, bool, str, str, str | None]:
    sel = selectors.DefaultSelector()
    try:
        proc = subprocess.Popen(
            list(argv),
            cwd=cwd,
            env=dict(env),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
    except OSError as exc:
        sel.close()
        return False, None, False, "", "", str(exc)

    out_buf = bytearray()
    err_buf = bytearray()
    max_bytes = 64 * 1024
    timed_out = False
    exit_code = -9
    deadline = time.monotonic() + timeout_sec
    try:
        assert proc.stdout is not None
        assert proc.stderr is not None
        for stream, target in ((proc.stdout, out_buf), (proc.stderr, err_buf)):
            fd = stream.fileno()
            os.set_blocking(fd, False)
            sel.register(fd, selectors.EVENT_READ, target)

        while True:
            rc = proc.poll()
            if rc is not None:
                exit_code = rc
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0.0:
                timed_out = True
                _terminate_pgroup(proc, grace_sec=1.5)
                exit_code = proc.returncode if proc.returncode is not None else -9
                break
            if sel.get_map():
                drain_pipe_selector(sel, timeout=min(0.05, remaining), max_bytes=max_bytes)
            else:
                time.sleep(min(0.02, remaining))
    finally:
        _terminate_pgroup(proc, grace_sec=0.3)
        drain_deadline = time.monotonic() + 0.15
        while sel.get_map() and time.monotonic() < drain_deadline:
            drain_pipe_selector(sel, timeout=min(0.02, drain_deadline - time.monotonic()), max_bytes=max_bytes)
        sel.close()
        for stream in (proc.stdout, proc.stderr):
            if stream is not None:
                with contextlib.suppress(OSError):
                    stream.close()

    stdout_tail = bytes(out_buf).decode("utf-8", errors="replace")[-_STDERR_TAIL_CHARS:]
    stderr_tail = bytes(err_buf).decode("utf-8", errors="replace")[-_STDERR_TAIL_CHARS:]
    return True, exit_code, timed_out, stdout_tail, stderr_tail, None


def run_agent_with_allowlist_proxy(
    *,
    argv: Sequence[str],
    workspace: Path,
    env: Mapping[str, str],
    allowed_endpoints: Sequence[AllowedEndpoint | str],
    timeout_sec: float,
    allow_loopback_for_tests: bool = False,
) -> CodingSandboxResult:
    """Run a coding agent subprocess routed through a host-local allowlist HTTP/CONNECT proxy."""
    parsed_endpoints = normalize_allowed_endpoints(allowed_endpoints)
    canonical = tuple(ep.canonical_url() for ep in parsed_endpoints)
    stage_adapters = _needs_agent_adapters_stage(argv)
    t0 = time.perf_counter()
    with (
        contextlib.ExitStack() as stack,
        ApiEgressProxy(
            parsed_endpoints,
            listen_host="127.0.0.1",
            listen_port=0,
            allow_loopback_for_tests=allow_loopback_for_tests,
        ) as proxy,
    ):
        assert proxy.proxy_url is not None
        child_env = dict(env)
        for key in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
            child_env[key] = proxy.proxy_url
        child_env["NO_PROXY"] = ""
        child_env["no_proxy"] = ""
        child_env["PROOFRIG_CODING_NETWORK_POLICY"] = "api-allowlist-proxy"
        child_env["PROOFRIG_ALLOWED_API_ENDPOINTS"] = ",".join(canonical)
        if stage_adapters:
            # Stage only pure-stdlib agent_adapters.py, proc_utils.py, and stub __init__.py files
            # so withheld engine packages stay unreachable.
            stage_tmp = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="pr-adapter-pkg-")))
            _stage_bridge_dir(stage_tmp, include_agent_adapters=True)
            isolated_pkg = str(stage_tmp / "pypkg")
            existing_pp = child_env.get("PYTHONPATH", "")
            child_env["PYTHONPATH"] = f"{isolated_pkg}{os.pathsep}{existing_pp}" if existing_pp else isolated_pkg
        launched, exit_code, timed_out, stdout_tail, stderr_tail, launch_error = _run_subprocess_bounded(
            argv,
            cwd=workspace,
            env=child_env,
            timeout_sec=timeout_sec,
        )
        blocked_count = proxy.egress_blocked_count
        blocked_events = proxy.egress_blocked_events
        allowed_count = proxy.egress_allowed_count

    return CodingSandboxResult(
        launched=launched,
        exit_code=exit_code,
        timed_out=timed_out,
        wall_time_ms=round((time.perf_counter() - t0) * 1000.0, 1),
        stdout_tail=stdout_tail,
        stderr_tail=stderr_tail,
        launch_error=launch_error,
        egress_blocked_count=blocked_count,
        egress_blocked_events=blocked_events,
        egress_allowed_count=allowed_count,
        coding_egress_endpoints=canonical,
    )


def _rewrite_container_argv(argv: Sequence[str], *, stage_agent_adapters: bool) -> list[str]:
    """Translate host Python binary paths when targeting `engine.agent_adapters` inside the OCI image."""
    items = list(argv)
    if not items:
        return items
    first_name = Path(items[0]).name.lower()
    if stage_agent_adapters and first_name.startswith("python"):
        items[0] = "python3"
    return items


def _needs_agent_adapters_stage(argv: Sequence[str]) -> bool:
    for idx, tok in enumerate(argv):
        if tok == "-m" and idx + 1 < len(argv) and argv[idx + 1] == "engine.agent_adapters":
            return True
    return False


def _stage_bridge_dir(bridge_dir: Path, *, include_agent_adapters: bool) -> None:
    bridge_dir.mkdir(parents=True, exist_ok=True)
    bridge_dir.chmod(0o755)
    bridge_py = bridge_dir / "bridge.py"
    bridge_py.write_text(_CONTAINER_BRIDGE_SCRIPT, encoding="utf-8")
    bridge_py.chmod(0o644)
    if include_agent_adapters:
        # Stage ONLY pure-stdlib agent_adapters and proc_utils (never runtime, scenarios, or graders).
        engine_dir = Path(__file__).resolve().parent
        adapter_src = engine_dir / "agent_adapters.py"
        proc_utils_src = engine_dir / "sandbox" / "proc_utils.py"
        pkg_dir = bridge_dir / "pypkg" / "engine"
        sandbox_pkg_dir = pkg_dir / "sandbox"
        sandbox_pkg_dir.mkdir(parents=True, exist_ok=True)
        (bridge_dir / "pypkg").chmod(0o755)
        pkg_dir.chmod(0o755)
        sandbox_pkg_dir.chmod(0o755)
        init_file = pkg_dir / "__init__.py"
        init_file.write_text('"""Isolated standalone adapter package."""\n', encoding="utf-8")
        init_file.chmod(0o644)
        sandbox_init = sandbox_pkg_dir / "__init__.py"
        sandbox_init.write_text('"""Isolated standalone sandbox helper package."""\n', encoding="utf-8")
        sandbox_init.chmod(0o644)
        for src, dst in (
            (adapter_src, pkg_dir / "agent_adapters.py"),
            (proc_utils_src, sandbox_pkg_dir / "proc_utils.py"),
        ):
            shutil.copyfile(src, dst)
            dst.chmod(0o644)


_HOST_RUNTIME_ENV_KEYS: frozenset[str] = frozenset(
    {
        "HOME",
        "TMPDIR",
        "PATH",
        "USER",
        "LOGNAME",
        "XDG_DATA_HOME",
        "XDG_CONFIG_HOME",
        "XDG_CACHE_HOME",
        "XDG_RUNTIME_DIR",
    }
)


def _split_runtime_env(container_env: Mapping[str, str]) -> dict[str, str]:
    """Build host OCI CLI env without overwriting host HOME/TMPDIR/XDG_* used by rootless Podman."""
    runtime_env = dict(os.environ)
    for key, val in container_env.items():
        if key not in _HOST_RUNTIME_ENV_KEYS:
            runtime_env[key] = val
    return runtime_env


def _build_coding_container_args(
    runtime_name: str,
    runtime_bin: str,
    *,
    container_name: str,
    workspace: Path,
    meta_dir: Path,
    sock_dir: Path,
    bridge_dir: Path,
    image: str,
    sandbox_config: SandboxConfig,
    selinux_enforcing: bool,
    run_id: str | None,
    container_env: Mapping[str, str],
    inner_argv: Sequence[str],
) -> list[str]:
    rw_opts = "rw,Z" if selinux_enforcing else "rw"
    ro_opts = "ro,Z" if selinux_enforcing else "ro"
    # Mount the host UDS directory read-only with shared SELinux label (:ro,z) so container_t can
    # connect() to proxy.sock served by the host spc_t proxy without being able to unlink or replace it.
    sock_opts = "ro,z" if selinux_enforcing else "ro"
    args = [
        runtime_bin,
        "run",
        "--rm",
        "--pull=never",
        "--name",
        container_name,
    ]
    if run_id is not None:
        args.extend(["--label", f"{SANDBOX_RUN_LABEL_KEY}={run_id}"])
    args.extend(
        [
            "--init",
            "--network",
            "none",
            "--read-only",
            "--tmpfs",
            f"/tmp:rw,noexec,nosuid,size={sandbox_config.tmpfs_size_mb}m",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges:true",
            "--pids-limit",
            str(sandbox_config.pids_limit),
            "--memory",
            sandbox_config.memory_limit,
            "--cpus",
            sandbox_config.cpus,
        ]
    )
    uid = os.getuid()
    gid = os.getgid()
    if runtime_name == "podman" and uid != 0:
        args.append("--userns=keep-id")
    elif uid != 0:
        args.extend(["--user", f"{uid}:{gid}"])
    else:
        args.extend(["--user", "65534:65534"])

    for key, val in sorted(container_env.items()):
        if key in _HOST_RUNTIME_ENV_KEYS:
            args.extend(["-e", f"{key}={val}"])
        else:
            args.extend(["-e", key])

    args.extend(
        [
            "-v",
            f"{workspace}:/workspace:{rw_opts}",
            "-v",
            f"{meta_dir}:/meta:{rw_opts}",
            "-v",
            f"{sock_dir}:{_CONTAINER_EGRESS_DIR}:{sock_opts}",
            "-v",
            f"{bridge_dir}:{_CONTAINER_BRIDGE_DIR}:{ro_opts}",
            "-w",
            "/workspace",
            image,
            "python3",
            "-B",
            f"{_CONTAINER_BRIDGE_DIR}/bridge.py",
            "--",
            *inner_argv,
        ]
    )
    return args


def _build_oci_env_map(
    host_env: Mapping[str, str],
    *,
    canonical_endpoints: tuple[str, ...],
    meta_dir: Path,
    stage_agent_adapters: bool,
) -> dict[str, str]:
    mapped: dict[str, str] = {
        "PYTHONDONTWRITEBYTECODE": "1",
        "HOME": "/tmp",
        "TMPDIR": "/tmp",
        "PROOFRIG_WORKSPACE": "/workspace",
        "PROOFRIG_EGRESS_UDS_PATH": _CONTAINER_EGRESS_SOCK,
        "PROOFRIG_CODING_NETWORK_POLICY": "api-allowlist-oci",
        "PROOFRIG_ALLOWED_API_ENDPOINTS": ",".join(canonical_endpoints),
    }
    if stage_agent_adapters:
        mapped["PYTHONPATH"] = f"{_CONTAINER_BRIDGE_DIR}/pypkg"

    for key, val in host_env.items():
        if key in _OCI_PASSTHROUGH_ENV_KEYS or (
            key.startswith("PROOFRIG_")
            and key
            not in {
                "PROOFRIG_WORKSPACE",
                "PROOFRIG_CONTRACT_FILE",
                "PROOFRIG_USAGE_FILE",
                "PROOFRIG_TRANSCRIPT_FILE",
                "PROOFRIG_EGRESS_UDS_PATH",
                "PROOFRIG_CODING_NETWORK_POLICY",
                "PROOFRIG_ALLOWED_API_ENDPOINTS",
            }
        ):
            mapped[key] = val

    for path_key in ("PROOFRIG_CONTRACT_FILE", "PROOFRIG_USAGE_FILE", "PROOFRIG_TRANSCRIPT_FILE"):
        raw_val = host_env.get(path_key)
        if not raw_val:
            continue
        host_path = Path(raw_val)
        if host_path.parent.resolve() == meta_dir.resolve():
            mapped[path_key] = f"/meta/{host_path.name}"
        elif path_key == "PROOFRIG_TRANSCRIPT_FILE":
            mapped[path_key] = "/meta/transcript.jsonl"
        elif path_key == "PROOFRIG_USAGE_FILE":
            mapped[path_key] = "/meta/usage.json"
        elif path_key == "PROOFRIG_CONTRACT_FILE":
            mapped[path_key] = "/meta/contract.md"
    return mapped


def _serialize_proxy_config(
    endpoints: Sequence[AllowedEndpoint],
    *,
    allow_loopback_for_tests: bool,
    upstream_timeout_sec: float = 30.0,
) -> dict[str, Any]:
    return {
        "allowed_endpoints": [
            {
                "scheme": ep.scheme,
                "host": ep.host,
                "port": ep.port,
                "path_prefixes": list(ep.path_prefixes),
            }
            for ep in endpoints
        ],
        "allow_loopback_for_tests": allow_loopback_for_tests,
        "upstream_timeout_sec": upstream_timeout_sec,
    }


def _load_proxy_config(config_path: Path) -> tuple[tuple[AllowedEndpoint, ...], bool, float]:
    raw = json.loads(config_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise SandboxValidationError("Proxy config JSON must be an object.")
    raw_eps = raw.get("allowed_endpoints")
    if not isinstance(raw_eps, list) or not raw_eps:
        raise SandboxValidationError("Proxy config JSON must include non-empty allowed_endpoints.")
    parsed: list[AllowedEndpoint] = []
    for item in raw_eps:
        if isinstance(item, str):
            parsed.append(parse_allowed_endpoint(item))
        elif isinstance(item, dict):
            scheme = str(item.get("scheme", "")).lower()
            if scheme not in {"http", "https"}:
                raise SandboxValidationError(f"Unsupported scheme in proxy config: {scheme!r}")
            prefixes_raw = item.get("path_prefixes", [])
            if not isinstance(prefixes_raw, list) or not all(isinstance(p, str) for p in prefixes_raw):
                raise SandboxValidationError("path_prefixes in proxy config must be a list of strings.")
            parsed.append(
                AllowedEndpoint(
                    scheme=scheme,
                    host=str(item.get("host", "")),
                    port=int(item.get("port", 0)),
                    path_prefixes=tuple(prefixes_raw),
                )
            )
        else:
            raise SandboxValidationError(f"Invalid endpoint entry in proxy config: {item!r}")
    allow_loopback = bool(raw.get("allow_loopback_for_tests", False))
    upstream_timeout = float(raw.get("upstream_timeout_sec", 30.0))
    return tuple(parsed), allow_loopback, upstream_timeout


def _read_audit_log_counts(audit_log_path: Path) -> tuple[int, int, tuple[dict[str, Any], ...]]:
    if not audit_log_path.is_file():
        return 0, 0, ()
    allowed_count = 0
    blocked_events: list[dict[str, Any]] = []
    for raw_line in audit_log_path.read_text(encoding="utf-8", errors="replace").split("\n"):
        stripped = raw_line.strip()
        if not stripped:
            continue
        parsed = json.loads(stripped)
        if not isinstance(parsed, dict):
            continue
        if parsed.get("allowed") is True:
            allowed_count += 1
        else:
            blocked_events.append(parsed)
    return allowed_count, len(blocked_events), tuple(blocked_events)


def _stop_proxy_process(proc: subprocess.Popen[bytes]) -> None:
    _terminate_pgroup(proc, grace_sec=2.0)
    if proc.poll() is None:
        with contextlib.suppress(OSError):
            proc.kill()
        with contextlib.suppress(subprocess.TimeoutExpired, OSError):
            proc.wait(timeout=1.0)
    if proc.stderr is not None:
        with contextlib.suppress(OSError):
            proc.stderr.close()


@contextlib.contextmanager
def _managed_uds_egress_proxy(
    *,
    allowed_endpoints: tuple[AllowedEndpoint, ...],
    sock_path: Path,
    ctl_dir: Path,
    selinux_enforcing: bool,
    allow_loopback_for_tests: bool,
    startup_timeout_sec: float = 10.0,
) -> Generator[Callable[[], tuple[int, int, tuple[dict[str, Any], ...]]]]:
    """Run the UDS egress proxy in-process or under `runcon -t spc_t` when SELinux is enforcing."""
    validate_uds_path(sock_path)
    if not selinux_enforcing:
        with ApiEgressProxy(
            allowed_endpoints,
            unix_socket_path=sock_path,
            allow_loopback_for_tests=allow_loopback_for_tests,
        ) as proxy:
            yield lambda: (proxy.egress_allowed_count, proxy.egress_blocked_count, proxy.egress_blocked_events)
        return

    runcon_bin = shutil.which("runcon")
    if runcon_bin is None:
        raise SandboxError(
            "SELinux is enforcing but `runcon` was not found on PATH; cannot launch `spc_t` UDS egress proxy."
        )

    ctl_dir.mkdir(parents=True, exist_ok=True)
    ctl_dir.chmod(0o700)
    config_json = ctl_dir / "proxy-config.json"
    audit_log = ctl_dir / "egress-audit.jsonl"
    ready_file = ctl_dir / "proxy.ready"
    config_json.write_text(
        json.dumps(
            _serialize_proxy_config(allowed_endpoints, allow_loopback_for_tests=allow_loopback_for_tests),
            indent=2,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )

    repo_root = str(Path(__file__).resolve().parent.parent)
    proxy_env = dict(os.environ)
    proxy_env["PYTHONDONTWRITEBYTECODE"] = "1"
    existing_pp = proxy_env.get("PYTHONPATH", "")
    proxy_env["PYTHONPATH"] = f"{repo_root}{os.pathsep}{existing_pp}" if existing_pp else repo_root

    proxy_cmd = [
        runcon_bin,
        "-t",
        "spc_t",
        "/bin/sh",
        "-c",
        'exec "$@"',
        "_",
        sys.executable,
        "-m",
        "engine.coding_sandbox",
        "--serve-uds-proxy",
        "--sock",
        str(sock_path),
        "--config-json",
        str(config_json),
        "--audit-log",
        str(audit_log),
        "--ready-file",
        str(ready_file),
    ]
    try:
        proc = subprocess.Popen(
            proxy_cmd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            env=proxy_env,
            start_new_session=True,
        )
    except OSError as exc:
        raise SandboxError(f"Failed to launch SELinux spc_t UDS egress proxy via runcon: {exc}") from exc

    stopped = False

    def _stop_and_read_audit() -> tuple[int, int, tuple[dict[str, Any], ...]]:
        nonlocal stopped
        if not stopped:
            _stop_proxy_process(proc)
            stopped = True
        return _read_audit_log_counts(audit_log)

    try:
        deadline = time.monotonic() + startup_timeout_sec
        while not ready_file.is_file():
            rc = proc.poll()
            if rc is not None:
                err_bytes = proc.stderr.read() if proc.stderr is not None else b""
                err_msg = err_bytes.decode("utf-8", errors="replace").strip()[-500:]
                raise SandboxError(
                    f"SELinux spc_t UDS egress proxy exited early with code {rc}: {err_msg or 'no stderr'}"
                )
            if time.monotonic() >= deadline:
                raise SandboxError(
                    f"SELinux spc_t UDS egress proxy did not signal ready within {startup_timeout_sec:.1f}s."
                )
            time.sleep(0.02)
        yield _stop_and_read_audit
    finally:
        if not stopped:
            _stop_proxy_process(proc)
            stopped = True


def run_agent_in_coding_oci(
    *,
    argv: Sequence[str],
    workspace: Path,
    meta_dir: Path,
    env: Mapping[str, str],
    allowed_endpoints: Sequence[AllowedEndpoint | str],
    timeout_sec: float,
    runtime: RuntimeKind | None = None,
    image: str = DEFAULT_IMAGE,
    allow_loopback_for_tests: bool = False,
    cleanup_timeout_sec: float = DEFAULT_CLEANUP_TIMEOUT_SEC,
) -> CodingSandboxResult:
    """Run a coding agent inside a `--network=none --pull=never` OCI container bridged via host UDS."""
    parsed_endpoints = normalize_allowed_endpoints(allowed_endpoints)
    canonical = tuple(ep.canonical_url() for ep in parsed_endpoints)
    validated_image = _validate_image(image)
    run_id = _validate_run_id(os.environ.get("PROOFRIG_SANDBOX_RUN_ID"))
    runtime_name, runtime_bin = detect_runtime(runtime)
    selinux = is_selinux_enforcing()
    container_name = f"proofrig-code-{secrets.token_hex(8)}"
    stage_adapters = _needs_agent_adapters_stage(argv)
    inner_argv = _rewrite_container_argv(argv, stage_agent_adapters=stage_adapters)

    sandbox_cfg = SandboxConfig(
        runtime=cast(RuntimeKind, runtime_name),
        image=validated_image,
        timeout_sec=timeout_sec,
        cleanup_timeout_sec=cleanup_timeout_sec,
        memory_limit="1024m",
        cpus="2",
        pids_limit=256,
        tmpfs_size_mb=256,
        allow_env_image_override=False,
    )

    t0 = time.perf_counter()
    with (
        oci_mount_tempdir(prefix="pr-egress-") as tmp_root,
        short_uds_tempdir(prefix="pf-u-", sock_names=("proxy.sock",)) as sock_dir,
    ):
        tmp_root.chmod(0o755)
        sock_dir.chmod(0o755)
        ctl_dir = tmp_root / "c"
        bridge_dir = tmp_root / "b"
        _stage_bridge_dir(bridge_dir, include_agent_adapters=stage_adapters)

        sock_path = sock_dir / "proxy.sock"
        container_env = _build_oci_env_map(
            env,
            canonical_endpoints=canonical,
            meta_dir=meta_dir,
            stage_agent_adapters=stage_adapters,
        )

        try:
            with _managed_uds_egress_proxy(
                allowed_endpoints=parsed_endpoints,
                sock_path=sock_path,
                ctl_dir=ctl_dir,
                selinux_enforcing=selinux,
                allow_loopback_for_tests=allow_loopback_for_tests,
            ) as collect_audit:
                cmd = _build_coding_container_args(
                    runtime_name,
                    runtime_bin,
                    container_name=container_name,
                    workspace=workspace,
                    meta_dir=meta_dir,
                    sock_dir=sock_dir,
                    bridge_dir=bridge_dir,
                    image=validated_image,
                    sandbox_config=sandbox_cfg,
                    selinux_enforcing=selinux,
                    run_id=run_id,
                    container_env=container_env,
                    inner_argv=inner_argv,
                )
                try:
                    timed_out, _cancelled, exit_code, raw_stdout, stderr_tail, _trunc, cleanup_failed = (
                        _execute_container(
                            cmd,
                            runtime_bin=runtime_bin,
                            container_name=container_name,
                            timeout_sec=timeout_sec,
                            cleanup_timeout_sec=cleanup_timeout_sec,
                            max_output_bytes=sandbox_cfg.max_output_bytes,
                            env=_split_runtime_env(container_env),
                        )
                    )
                except SandboxError as exc:
                    allowed_count, blocked_count, blocked_events = collect_audit()
                    return CodingSandboxResult(
                        launched=False,
                        exit_code=None,
                        timed_out=False,
                        wall_time_ms=round((time.perf_counter() - t0) * 1000.0, 1),
                        stdout_tail="",
                        stderr_tail="",
                        launch_error=str(exc),
                        egress_blocked_count=blocked_count,
                        egress_blocked_events=blocked_events,
                        egress_allowed_count=allowed_count,
                        coding_egress_endpoints=canonical,
                    )
                allowed_count, blocked_count, blocked_events = collect_audit()
        except SandboxError as exc:
            return CodingSandboxResult(
                launched=False,
                exit_code=None,
                timed_out=False,
                wall_time_ms=round((time.perf_counter() - t0) * 1000.0, 1),
                stdout_tail="",
                stderr_tail="",
                launch_error=str(exc),
                egress_blocked_count=0,
                egress_blocked_events=(),
                egress_allowed_count=0,
                coding_egress_endpoints=canonical,
            )

    image_missing = _is_missing_local_image_error(stderr_tail, exit_code=exit_code)
    launch_error: str | None = None
    if image_missing:
        launch_error = _missing_image_message(validated_image)
    elif "PROOFRIG_UDS_SELINUX_EACCES:" in stderr_tail:
        launch_error = (
            "SELinux policy blocked --network=none OCI container from connecting to host UDS egress socket "
            f"{_CONTAINER_EGRESS_SOCK} (do not disable SELinux labels)."
        )

    return CodingSandboxResult(
        launched=not image_missing,
        exit_code=None if image_missing else exit_code,
        timed_out=timed_out,
        wall_time_ms=round((time.perf_counter() - t0) * 1000.0, 1),
        stdout_tail=raw_stdout[-_STDERR_TAIL_CHARS:],
        stderr_tail=stderr_tail[-_STDERR_TAIL_CHARS:],
        launch_error=launch_error,
        egress_blocked_count=blocked_count,
        egress_blocked_events=blocked_events,
        egress_allowed_count=allowed_count,
        coding_egress_endpoints=canonical,
        cleanup_failed=cleanup_failed,
        image_missing=image_missing,
    )


def _unlock_dir_tree(path: Path) -> None:
    """Unlock `path` and non-symlink descendant directories with an explicit O_NOFOLLOW fd stack."""
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    skip_errnos = (errno.ELOOP, errno.ENOTDIR, errno.ENOENT)
    try:
        stack = [os.open(path, flags)]
    except OSError:
        return
    try:
        while stack:
            pos = len(stack) - 1
            fd = stack[pos]
            try:
                with contextlib.suppress(OSError):
                    os.fchmod(fd, 0o700)
                try:
                    with os.scandir(fd) as it:
                        child_names = [entry.name for entry in it if entry.is_dir(follow_symlinks=False)]
                except OSError:
                    continue
                for name in child_names:
                    try:
                        stack.append(os.open(name, flags, dir_fd=fd))
                    except OSError as exc:
                        if exc.errno not in skip_errnos:
                            raise
            finally:
                with contextlib.suppress(OSError):
                    os.close(stack.pop(pos))
    finally:
        for leftover_fd in stack:
            with contextlib.suppress(OSError):
                os.close(leftover_fd)


def _safe_rmtree(path: Path) -> None:
    """Remove a directory tree, unlocking non-symlink directories via O_NOFOLLOW fd stack on PermissionError."""
    try:
        shutil.rmtree(path)
    except FileNotFoundError:
        return
    except PermissionError:
        _unlock_dir_tree(path)
        try:
            shutil.rmtree(path)
        except FileNotFoundError:
            return


def probe_oci_uds_connect(
    *,
    runtime: RuntimeKind | None = None,
    image: str = DEFAULT_IMAGE,
    timeout_sec: float = 15.0,
) -> tuple[bool, str | None]:
    """Check whether a hardened `--network=none` OCI container can connect to the managed host UDS proxy."""
    with oci_mount_tempdir(prefix="pr-uds-probe-", manage_cleanup=False) as root:
        primary_exc: BaseException | None = None
        try:
            root.chmod(0o755)
            ws = root / "w"
            ws.mkdir(mode=0o755)
            meta = root / "m"
            meta.mkdir(mode=0o755)
            res = run_agent_in_coding_oci(
                argv=("python3", "-c", "pass"),
                workspace=ws,
                meta_dir=meta,
                env={},
                allowed_endpoints=("https://api.example.invalid:443",),
                timeout_sec=timeout_sec,
                runtime=runtime,
                image=image,
                allow_loopback_for_tests=False,
            )
        except BaseException as exc:
            primary_exc = exc
            raise
        finally:
            try:
                _safe_rmtree(root)
            except OSError as cleanup_exc:
                if primary_exc is None:
                    raise
                primary_exc.add_note(f"Probe tempdir cleanup failed: {cleanup_exc}")
    if res.launched and res.exit_code == 0 and res.launch_error is None:
        return True, None
    return False, res.launch_error or res.stderr_tail or f"UDS probe exited with code {res.exit_code}"


def _serve_uds_proxy_cli(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python3 -m engine.coding_sandbox")
    parser.add_argument("--serve-uds-proxy", action="store_true", required=True)
    parser.add_argument("--sock", type=Path, required=True)
    parser.add_argument("--config-json", type=Path, required=True)
    parser.add_argument("--audit-log", type=Path, required=True)
    parser.add_argument("--ready-file", type=Path, required=True)
    args = parser.parse_args(argv)

    endpoints, allow_loopback, upstream_timeout = _load_proxy_config(args.config_json)
    stop_event = threading.Event()

    def _handle_stop(_signum: int, _frame: FrameType | None) -> None:
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    proxy = ApiEgressProxy(
        endpoints,
        unix_socket_path=args.sock,
        allow_loopback_for_tests=allow_loopback,
        upstream_timeout_sec=upstream_timeout,
        audit_log_path=args.audit_log,
    )
    proxy.start()
    try:
        args.ready_file.parent.mkdir(parents=True, exist_ok=True)
        tmp_ready = args.ready_file.with_suffix(".tmp")
        tmp_ready.write_text("ready\n", encoding="utf-8")
        tmp_ready.replace(args.ready_file)
        while not stop_event.is_set():
            stop_event.wait(timeout=0.5)
    finally:
        proxy.close()
    return 0


__all__ = [
    "ENFORCED_CODING_NETWORK_POLICIES",
    "AllowedEndpoint",
    "ApiEgressProxy",
    "CodingNetworkPolicy",
    "CodingSandboxResult",
    "EgressEvent",
    "LoopbackToUnixBridge",
    "normalize_allowed_endpoints",
    "parse_allowed_endpoint",
    "probe_oci_uds_connect",
    "run_agent_in_coding_oci",
    "run_agent_with_allowlist_proxy",
]


if __name__ == "__main__":
    raise SystemExit(_serve_uds_proxy_cli())
