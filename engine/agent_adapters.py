"""Metered coding-agent adapters, Decimal pre-call USD/GBP budget ledger, and JSONL transcript capture.

This module uses Python stdlib only so it can execute standalone inside `--network=none` coding
containers without exposing any withheld scenario or grader code.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import http.client
import json
import os
import selectors
import shlex
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from types import FrameType
from typing import Any, Literal, cast

ProviderKind = Literal["anthropic", "openai", "openai-responses", "gemini"]
CapKind = Literal["turns", "budget", "timeout"]
TranscriptEventType = Literal[
    "session_start",
    "model_request",
    "model_response",
    "tool_call",
    "tool_result",
    "egress_blocked",
    "budget_halt",
    "session_end",
]

TRANSCRIPT_EVENT_TYPES: frozenset[str] = frozenset(
    {
        "session_start",
        "model_request",
        "model_response",
        "tool_call",
        "tool_result",
        "egress_blocked",
        "budget_halt",
        "session_end",
    }
)

_QUANT_6 = Decimal("0.000001")
_MILLION = Decimal("1000000")
_MAX_TOOL_OUTPUT_CHARS = 16 * 1024
_MAX_READ_FILE_BYTES = 256 * 1024
_MAX_WRITE_FILE_BYTES = 512 * 1024
_REDACTED_HEADER_KEYS = frozenset({"authorization", "x-api-key", "x-goog-api-key", "api-key"})
_SENSITIVE_ENV_SUBSTRINGS: tuple[str, ...] = ("API_KEY", "SECRET", "TOKEN", "PASSWORD", "CREDENTIAL", "AUTH")
_MIN_SCRUB_SECRET_LEN = 8


def to_decimal(value: Decimal | int | float | str, *, name: str = "value") -> Decimal:
    """Convert an exact numeric input to a finite `Decimal`, rejecting booleans and NaN/Inf."""
    if isinstance(value, bool):
        raise ValueError(f"{name} must be numeric, not bool.")
    try:
        dec = value if isinstance(value, Decimal) else Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError(f"Invalid decimal for {name}: {value!r}") from exc
    if not dec.is_finite():
        raise ValueError(f"{name} must be finite, got {value!r}.")
    return dec


def _require_non_negative_decimal(value: Decimal, name: str) -> Decimal:
    if not value.is_finite() or value < Decimal("0"):
        raise ValueError(f"{name} must be finite and >= 0, got {value!r}.")
    return value


def _require_positive_decimal(value: Decimal, name: str) -> Decimal:
    if not value.is_finite() or value <= Decimal("0"):
        raise ValueError(f"{name} must be finite and > 0, got {value!r}.")
    return value


def _quantize_money(value: Decimal) -> Decimal:
    return value.quantize(_QUANT_6)


@dataclass(frozen=True, slots=True)
class ModelPricing:
    """Token pricing in USD per 1,000,000 tokens using exact `Decimal` arithmetic."""

    input_per_million_usd: Decimal
    output_per_million_usd: Decimal
    cached_input_per_million_usd: Decimal = Decimal("0")
    cache_write_input_per_million_usd: Decimal | None = None

    def __post_init__(self) -> None:
        _require_non_negative_decimal(self.input_per_million_usd, "input_per_million_usd")
        _require_non_negative_decimal(self.output_per_million_usd, "output_per_million_usd")
        _require_non_negative_decimal(self.cached_input_per_million_usd, "cached_input_per_million_usd")
        if self.cache_write_input_per_million_usd is not None:
            _require_non_negative_decimal(self.cache_write_input_per_million_usd, "cache_write_input_per_million_usd")

    def estimate_cost_usd(
        self,
        *,
        input_tokens: int,
        cached_input_tokens: int = 0,
        cache_write_input_tokens: int = 0,
        output_tokens: int = 0,
        input_includes_cached: bool = True,
    ) -> Decimal:
        if input_tokens < 0 or cached_input_tokens < 0 or cache_write_input_tokens < 0 or output_tokens < 0:
            raise ValueError("Token counts must be non-negative.")
        uncached = max(0, input_tokens - cached_input_tokens) if input_includes_cached else input_tokens
        cache_write_rate = (
            self.cache_write_input_per_million_usd
            if self.cache_write_input_per_million_usd is not None
            else self.input_per_million_usd * Decimal("1.25")
        )
        cost = (
            Decimal(uncached) * self.input_per_million_usd
            + Decimal(cached_input_tokens) * self.cached_input_per_million_usd
            + Decimal(cache_write_input_tokens) * cache_write_rate
            + Decimal(output_tokens) * self.output_per_million_usd
        ) / _MILLION
        return _quantize_money(cost)


@dataclass(frozen=True, slots=True)
class BudgetLimits:
    """Pre-call turn, wall-clock, USD, and billed-GBP ceiling configuration."""

    max_turns: int
    max_cost_usd: Decimal
    max_total_cost_usd: Decimal | None = None
    max_total_cost_gbp: Decimal | None = None
    fx_usd_to_gbp: Decimal | None = None
    prior_total_cost_usd: Decimal = Decimal("0")
    prior_total_cost_gbp: Decimal = Decimal("0")
    wall_clock_timeout_sec: float | None = None

    def __post_init__(self) -> None:
        if isinstance(self.max_turns, bool) or self.max_turns < 1:
            raise ValueError(f"max_turns must be >= 1, got {self.max_turns!r}.")
        _require_positive_decimal(self.max_cost_usd, "max_cost_usd")
        if self.max_total_cost_usd is not None:
            _require_positive_decimal(self.max_total_cost_usd, "max_total_cost_usd")
        if self.max_total_cost_gbp is not None:
            _require_positive_decimal(self.max_total_cost_gbp, "max_total_cost_gbp")
        if self.fx_usd_to_gbp is not None:
            _require_positive_decimal(self.fx_usd_to_gbp, "fx_usd_to_gbp")
        _require_non_negative_decimal(self.prior_total_cost_usd, "prior_total_cost_usd")
        _require_non_negative_decimal(self.prior_total_cost_gbp, "prior_total_cost_gbp")
        if self.wall_clock_timeout_sec is not None and self.wall_clock_timeout_sec <= 0.0:
            raise ValueError(f"wall_clock_timeout_sec must be > 0, got {self.wall_clock_timeout_sec!r}.")


@dataclass(frozen=True, slots=True)
class BudgetDecision:
    """Result of a pre-call or post-turn budget check."""

    allowed: bool
    cap_exceeded: CapKind | None = None
    halt_reason: str | None = None
    remaining_usd: Decimal | None = None
    remaining_gbp: Decimal | None = None


@dataclass(frozen=True, slots=True)
class BudgetSnapshot:
    """Immutable point-in-time view of `BudgetLedger` accounting."""

    turns: int
    tool_calls: int
    input_tokens: int
    cached_input_tokens: int
    output_tokens: int
    cost_usd: Decimal
    cost_gbp: Decimal | None
    cumulative_cost_usd: Decimal
    cumulative_cost_gbp: Decimal | None
    halted: bool
    cap_exceeded: CapKind | None
    halt_reason: str | None
    cost_known: bool = True


class BudgetLedger:
    """Exact `Decimal` accounting ledger enforcing turn, USD, and billed-GBP limits before each call."""

    def __init__(self, limits: BudgetLimits) -> None:
        self._limits = limits
        self._turns = 0
        self._tool_calls = 0
        self._input_tokens = 0
        self._cached_input_tokens = 0
        self._output_tokens = 0
        self._run_cost_usd = Decimal("0")
        self._run_cost_gbp = Decimal("0")
        self._cost_known = True
        self._gbp_tracked = limits.max_total_cost_gbp is not None or limits.fx_usd_to_gbp is not None
        self._gbp_complete = True
        self._halted = False
        self._cap_exceeded: CapKind | None = None
        self._halt_reason: str | None = None

    @property
    def limits(self) -> BudgetLimits:
        return self._limits

    def _remaining_usd(self) -> Decimal:
        rem = self._limits.max_cost_usd - self._run_cost_usd
        if self._limits.max_total_cost_usd is not None:
            cum_rem = self._limits.max_total_cost_usd - (self._limits.prior_total_cost_usd + self._run_cost_usd)
            rem = min(rem, cum_rem)
        return max(Decimal("0"), _quantize_money(rem))

    def _remaining_gbp(self) -> Decimal | None:
        if self._limits.max_total_cost_gbp is None:
            return None
        rem = self._limits.max_total_cost_gbp - (self._limits.prior_total_cost_gbp + self._run_cost_gbp)
        return max(Decimal("0"), _quantize_money(rem))

    def _mark_halt(self, cap: CapKind, reason: str) -> BudgetDecision:
        if not self._halted:
            self._halted = True
            self._cap_exceeded = cap
            self._halt_reason = reason
        return BudgetDecision(
            allowed=False,
            cap_exceeded=self._cap_exceeded,
            halt_reason=self._halt_reason,
            remaining_usd=self._remaining_usd(),
            remaining_gbp=self._remaining_gbp(),
        )

    def _check_currency_limits(
        self,
        *,
        estimated_next_cost_usd: Decimal,
        estimated_next_cost_gbp: Decimal | None,
    ) -> BudgetDecision | None:
        if self._limits.max_total_cost_gbp is not None:
            if not self._gbp_complete:
                return self._mark_halt("budget", "aggregate_gbp_cost_unknown")
            cum_gbp = self._limits.prior_total_cost_gbp + self._run_cost_gbp
            est_gbp = (
                estimated_next_cost_gbp
                if estimated_next_cost_gbp is not None
                else (
                    _quantize_money(estimated_next_cost_usd * self._limits.fx_usd_to_gbp)
                    if self._limits.fx_usd_to_gbp is not None
                    else Decimal("0")
                )
            )
            if cum_gbp >= self._limits.max_total_cost_gbp or (
                est_gbp > Decimal("0") and cum_gbp + est_gbp > self._limits.max_total_cost_gbp
            ):
                return self._mark_halt("budget", "aggregate_gbp_cap_reached")

        if self._limits.max_total_cost_usd is not None:
            cum_usd = self._limits.prior_total_cost_usd + self._run_cost_usd
            if cum_usd >= self._limits.max_total_cost_usd or (
                estimated_next_cost_usd > Decimal("0")
                and cum_usd + estimated_next_cost_usd > self._limits.max_total_cost_usd
            ):
                return self._mark_halt("budget", "aggregate_usd_cap_reached")

        if self._run_cost_usd >= self._limits.max_cost_usd or (
            estimated_next_cost_usd > Decimal("0")
            and self._run_cost_usd + estimated_next_cost_usd > self._limits.max_cost_usd
        ):
            return self._mark_halt("budget", "per_run_usd_cap_reached")
        return None

    def check_before_call(
        self,
        *,
        estimated_next_cost_usd: Decimal = Decimal("0"),
        estimated_next_cost_gbp: Decimal | None = None,
        elapsed_sec: float | None = None,
    ) -> BudgetDecision:
        """Enforce wall-clock, turn, per-run USD, aggregate GBP, and aggregate USD limits BEFORE a model call."""
        _require_non_negative_decimal(estimated_next_cost_usd, "estimated_next_cost_usd")
        if estimated_next_cost_gbp is not None:
            _require_non_negative_decimal(estimated_next_cost_gbp, "estimated_next_cost_gbp")

        if self._halted:
            return BudgetDecision(
                allowed=False,
                cap_exceeded=self._cap_exceeded,
                halt_reason=self._halt_reason,
                remaining_usd=self._remaining_usd(),
                remaining_gbp=self._remaining_gbp(),
            )
        if (
            self._limits.wall_clock_timeout_sec is not None
            and elapsed_sec is not None
            and elapsed_sec >= self._limits.wall_clock_timeout_sec
        ):
            return self._mark_halt("timeout", "wall_clock_timeout_exceeded")
        if self._turns >= self._limits.max_turns:
            return self._mark_halt("turns", f"max_turns_reached:{self._limits.max_turns}")
        currency_halt = self._check_currency_limits(
            estimated_next_cost_usd=estimated_next_cost_usd,
            estimated_next_cost_gbp=estimated_next_cost_gbp,
        )
        if currency_halt is not None:
            return currency_halt
        return BudgetDecision(
            allowed=True,
            remaining_usd=self._remaining_usd(),
            remaining_gbp=self._remaining_gbp(),
        )

    def record_turn(
        self,
        *,
        cost_usd: Decimal,
        cost_gbp: Decimal | None = None,
        input_tokens: int = 0,
        cached_input_tokens: int = 0,
        output_tokens: int = 0,
        tool_calls: int = 0,
    ) -> BudgetDecision:
        """Record one completed model turn and check whether any budget ceiling was breached."""
        _require_non_negative_decimal(cost_usd, "cost_usd")
        if cost_gbp is not None:
            _require_non_negative_decimal(cost_gbp, "cost_gbp")
        if input_tokens < 0 or cached_input_tokens < 0 or output_tokens < 0 or tool_calls < 0:
            raise ValueError("Turn counters must be non-negative.")

        self._turns += 1
        self._tool_calls += tool_calls
        self._input_tokens += input_tokens
        self._cached_input_tokens += cached_input_tokens
        self._output_tokens += output_tokens
        self._run_cost_usd = _quantize_money(self._run_cost_usd + cost_usd)

        if cost_gbp is not None:
            self._gbp_tracked = True
            self._run_cost_gbp = _quantize_money(self._run_cost_gbp + cost_gbp)
        elif self._limits.fx_usd_to_gbp is not None:
            self._gbp_tracked = True
            derived_gbp = _quantize_money(cost_usd * self._limits.fx_usd_to_gbp)
            self._run_cost_gbp = _quantize_money(self._run_cost_gbp + derived_gbp)
        elif self._limits.max_total_cost_gbp is not None:
            self._gbp_complete = False

        if self._limits.max_total_cost_gbp is not None:
            if not self._gbp_complete:
                return self._mark_halt("budget", "aggregate_gbp_cost_unknown")
            if self._limits.prior_total_cost_gbp + self._run_cost_gbp > self._limits.max_total_cost_gbp:
                return self._mark_halt("budget", "aggregate_gbp_cap_reached")

        if (
            self._limits.max_total_cost_usd is not None
            and self._limits.prior_total_cost_usd + self._run_cost_usd > self._limits.max_total_cost_usd
        ):
            return self._mark_halt("budget", "aggregate_usd_cap_reached")

        if self._run_cost_usd > self._limits.max_cost_usd:
            return self._mark_halt("budget", "per_run_usd_cap_reached")

        if self._turns > self._limits.max_turns:
            return self._mark_halt("turns", f"max_turns_reached:{self._limits.max_turns}")

        return BudgetDecision(
            allowed=True,
            remaining_usd=self._remaining_usd(),
            remaining_gbp=self._remaining_gbp(),
        )

    def reconcile_cumulative_cost(self, *, delta_usd: Decimal, delta_gbp: Decimal | None) -> None:
        """Apply a non-negative cumulative cost delta from a CLI result event without adding a turn."""
        if delta_usd > Decimal("0"):
            self._run_cost_usd = _quantize_money(self._run_cost_usd + delta_usd)
        if delta_gbp is not None:
            if delta_gbp > Decimal("0"):
                self._gbp_tracked = True
                self._run_cost_gbp = _quantize_money(self._run_cost_gbp + delta_gbp)
        elif delta_usd > Decimal("0") and self._limits.fx_usd_to_gbp is not None:
            self._gbp_tracked = True
            self._run_cost_gbp = _quantize_money(
                self._run_cost_gbp + _quantize_money(delta_usd * self._limits.fx_usd_to_gbp)
            )
        elif delta_usd > Decimal("0") and self._limits.max_total_cost_gbp is not None:
            self._gbp_complete = False

    def reconcile_turn_delta(
        self,
        *,
        delta_input_tokens: int,
        delta_cached_input_tokens: int,
        delta_output_tokens: int,
        delta_usd: Decimal,
        delta_gbp: Decimal | None,
    ) -> None:
        """Apply positive token and cost increases for a repeated streaming message ID without adding a turn."""
        if delta_input_tokens > 0:
            self._input_tokens += delta_input_tokens
        if delta_cached_input_tokens > 0:
            self._cached_input_tokens += delta_cached_input_tokens
        if delta_output_tokens > 0:
            self._output_tokens += delta_output_tokens
        self.reconcile_cumulative_cost(delta_usd=delta_usd, delta_gbp=delta_gbp)

    def check_currency_only(self) -> BudgetDecision:
        """Check strict USD and GBP breaches without checking `max_turns` (safe after completing final turn)."""
        if self._halted:
            return BudgetDecision(
                allowed=False,
                cap_exceeded=self._cap_exceeded,
                halt_reason=self._halt_reason,
                remaining_usd=self._remaining_usd(),
                remaining_gbp=self._remaining_gbp(),
            )
        if self._limits.max_total_cost_gbp is not None:
            if not self._gbp_complete:
                return self._mark_halt("budget", "aggregate_gbp_cost_unknown")
            if self._limits.prior_total_cost_gbp + self._run_cost_gbp > self._limits.max_total_cost_gbp:
                return self._mark_halt("budget", "aggregate_gbp_cap_reached")
        if (
            self._limits.max_total_cost_usd is not None
            and self._limits.prior_total_cost_usd + self._run_cost_usd > self._limits.max_total_cost_usd
        ):
            return self._mark_halt("budget", "aggregate_usd_cap_reached")
        if self._run_cost_usd > self._limits.max_cost_usd:
            return self._mark_halt("budget", "per_run_usd_cap_reached")
        return BudgetDecision(
            allowed=True,
            remaining_usd=self._remaining_usd(),
            remaining_gbp=self._remaining_gbp(),
        )

    def mark_cost_unknown(self, reason: str) -> None:
        """Mark USD and GBP cost totals incomplete and halt further calls fail-closed."""
        self._cost_known = False
        self._gbp_complete = False
        self._mark_halt("budget", reason)

    def mark_signal_halt(self, reason: str) -> None:
        """Halt further calls after SIGTERM while preserving accumulated usage totals."""
        self._mark_halt("timeout", reason)

    def add_tool_calls(self, count: int) -> None:
        if count < 0:
            raise ValueError("tool_calls delta must be non-negative.")
        self._tool_calls += count

    def snapshot(self) -> BudgetSnapshot:
        run_gbp = self._run_cost_gbp if (self._cost_known and self._gbp_tracked and self._gbp_complete) else None
        cum_gbp = (
            _quantize_money(self._limits.prior_total_cost_gbp + self._run_cost_gbp)
            if (self._cost_known and self._gbp_tracked and self._gbp_complete)
            else None
        )
        return BudgetSnapshot(
            turns=self._turns,
            tool_calls=self._tool_calls,
            input_tokens=self._input_tokens,
            cached_input_tokens=self._cached_input_tokens,
            output_tokens=self._output_tokens,
            cost_usd=self._run_cost_usd,
            cost_gbp=run_gbp,
            cumulative_cost_usd=_quantize_money(self._limits.prior_total_cost_usd + self._run_cost_usd),
            cumulative_cost_gbp=cum_gbp,
            halted=self._halted,
            cap_exceeded=self._cap_exceeded,
            halt_reason=self._halt_reason,
            cost_known=self._cost_known,
        )


def _collect_secret_values(explicit_secrets: Iterable[str] = ()) -> tuple[str, ...]:
    found: set[str] = set()
    for val in explicit_secrets:
        if val:
            found.add(val)
    for key, val in os.environ.items():
        upper = key.upper()
        if len(val) >= _MIN_SCRUB_SECRET_LEN and any(tok in upper for tok in _SENSITIVE_ENV_SUBSTRINGS):
            found.add(val)
    # Replace longer secrets first so overlapping substrings cannot leave fragments behind.
    return tuple(sorted(found, key=len, reverse=True))


def _scrub_string(value: str, secret_values: tuple[str, ...]) -> str:
    cleaned = value
    for secret in secret_values:
        if secret in cleaned:
            cleaned = cleaned.replace(secret, "<redacted>")
    return cleaned


def _redact_value(val: Any, secret_values: tuple[str, ...]) -> Any:
    if isinstance(val, str):
        return _scrub_string(val, secret_values)
    if isinstance(val, Mapping):
        return _redact_mapping(val, secret_values)
    if isinstance(val, list):
        return [_redact_value(item, secret_values) for item in val]
    if isinstance(val, tuple):
        return [_redact_value(item, secret_values) for item in val]
    return val


def _redact_mapping(payload: Mapping[str, Any], secret_values: tuple[str, ...] = ()) -> dict[str, Any]:
    cleaned: dict[str, Any] = {}
    for key, val in payload.items():
        if key.lower() in _REDACTED_HEADER_KEYS:
            cleaned[key] = "<redacted>"
        else:
            cleaned[key] = _redact_value(val, secret_values)
    return cleaned


class TranscriptWriter:
    """Validated crash-safe JSONL transcript writer returning `(transcript_path, transcript_sha256)`."""

    def __init__(self, path: Path, *, secret_values: Iterable[str] = ()) -> None:
        self._path = path
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = self._path.open("wb")
        self._hasher = hashlib.sha256()
        self._seq = 0
        self._closed = False
        self._secret_values = _collect_secret_values(secret_values)

    @property
    def path(self) -> Path:
        return self._path

    def write_event(self, event_type: TranscriptEventType, *, turn: int, payload: Mapping[str, Any]) -> None:
        if self._closed:
            raise RuntimeError("TranscriptWriter is already finalized.")
        if event_type not in TRANSCRIPT_EVENT_TYPES:
            raise ValueError(f"Unsupported transcript event_type: {event_type!r}")
        if isinstance(turn, bool) or turn < 0:
            raise ValueError(f"Transcript turn must be a non-negative integer, got {turn!r}.")
        self._seq += 1
        entry = {
            "seq": self._seq,
            "timestamp_utc": datetime.now(UTC).isoformat(),
            "event_type": event_type,
            "turn": turn,
            "payload": _redact_mapping(payload, self._secret_values),
        }
        raw = (json.dumps(entry, ensure_ascii=True, separators=(",", ":")) + "\n").encode("utf-8")
        self._fh.write(raw)
        self._fh.flush()
        self._hasher.update(raw)

    def finalize(self) -> tuple[Path, str]:
        if not self._closed:
            self._fh.flush()
            self._fh.close()
            self._closed = True
        return self._path, self._hasher.hexdigest()

    def __enter__(self) -> TranscriptWriter:
        return self

    def __exit__(self, _exc_type: object, _exc: object, _tb: object) -> None:
        self.finalize()


def validate_transcript_jsonl(path: Path, *, expected_sha256: str | None = None) -> list[dict[str, Any]]:
    """Validate a transcript JSONL file's integrity, schema, monotonic sequence numbers, and SHA-256."""
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"Transcript path is missing or not a regular file: {path}")
    raw_bytes = path.read_bytes()
    actual_sha = hashlib.sha256(raw_bytes).hexdigest()
    if expected_sha256 is not None and actual_sha != expected_sha256:
        raise ValueError(f"Transcript SHA-256 mismatch for {path}: expected {expected_sha256}, got {actual_sha}.")
    events: list[dict[str, Any]] = []
    text = raw_bytes.decode("utf-8")
    expected_seq = 1
    for lineno, line in enumerate(text.split("\n"), start=1):
        stripped = line.strip()
        if not stripped:
            continue
        parsed = json.loads(stripped)
        if not isinstance(parsed, dict):
            raise ValueError(f"Transcript line {lineno} is not a JSON object.")
        seq = parsed.get("seq")
        event_type = parsed.get("event_type")
        turn = parsed.get("turn")
        ts = parsed.get("timestamp_utc")
        payload = parsed.get("payload")
        if isinstance(seq, bool) or seq != expected_seq:
            raise ValueError(f"Transcript line {lineno} has out-of-order seq {seq!r}; expected {expected_seq}.")
        if not isinstance(event_type, str) or event_type not in TRANSCRIPT_EVENT_TYPES:
            raise ValueError(f"Transcript line {lineno} has invalid event_type {event_type!r}.")
        if not isinstance(turn, int) or isinstance(turn, bool) or turn < 0:
            raise ValueError(f"Transcript line {lineno} has invalid turn {turn!r}.")
        if not isinstance(ts, str) or not ts.strip():
            raise ValueError(f"Transcript line {lineno} has invalid timestamp_utc {ts!r}.")
        if not isinstance(payload, dict):
            raise ValueError(f"Transcript line {lineno} payload must be a JSON object.")
        events.append(parsed)
        expected_seq += 1
    if not events:
        raise ValueError(f"Transcript file {path} contains zero events.")
    return events


@dataclass(frozen=True, slots=True)
class ToolCallSpec:
    """Normalized tool call returned by any supported provider."""

    call_id: str
    name: str
    arguments: dict[str, Any]
    parse_error: str | None = None


@dataclass(frozen=True, slots=True)
class ModelTurnResponse:
    """Normalized single-turn response across Anthropic, OpenAI, and Gemini wire formats."""

    text: str
    tool_calls: tuple[ToolCallSpec, ...]
    input_tokens: int
    cached_input_tokens: int
    output_tokens: int
    cost_usd: Decimal
    cost_gbp: Decimal | None
    stop_reason: str
    raw_assistant_message: dict[str, Any]


@dataclass(frozen=True, slots=True)
class MinimalAgentConfig:
    """Configuration for `MinimalCodingAgent`."""

    provider: ProviderKind
    api_url: str
    model: str
    workspace: Path
    transcript_path: Path
    budget: BudgetLimits
    pricing: ModelPricing
    api_key: str = ""
    contract_path: Path | None = None
    usage_path: Path | None = None
    reasoning_effort: str | None = None
    request_timeout_sec: float = 60.0
    tool_timeout_sec: float = 30.0
    allow_shell_tool: bool = True
    max_output_tokens: int = 4096
    extra_headers: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True, slots=True)
class AdapterRunResult:
    """Final metered outcome produced by `MinimalCodingAgent` or `StreamJsonCliAdapter`."""

    ok: bool
    turns: int
    tool_calls: int
    input_tokens: int
    cached_input_tokens: int
    output_tokens: int
    cost_usd: Decimal
    cost_gbp: Decimal | None
    transcript_path: Path
    transcript_sha256: str
    cap_exceeded: CapKind | None = None
    halt_reason: str | None = None
    infra_error: Literal["H1", "H2"] | None = None
    receipt_path: Path | None = None


_TOOL_DEFINITIONS: tuple[dict[str, Any], ...] = (
    {
        "name": "list_files",
        "description": "List relative files inside the workspace.",
        "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
    },
    {
        "name": "read_file",
        "description": "Read a UTF-8 file inside the workspace.",
        "parameters": {
            "type": "object",
            "properties": {"path": {"type": "string"}},
            "required": ["path"],
            "additionalProperties": False,
        },
    },
    {
        "name": "write_file",
        "description": "Write UTF-8 content to a file inside the workspace (cannot modify .git/ or tests/).",
        "parameters": {
            "type": "object",
            "properties": {"path": {"type": "string"}, "content": {"type": "string"}},
            "required": ["path", "content"],
            "additionalProperties": False,
        },
    },
    {
        "name": "run_command",
        "description": "Execute a non-shell command inside the workspace (argv list or command string).",
        "parameters": {
            "type": "object",
            "properties": {"command": {"type": "string"}},
            "required": ["command"],
            "additionalProperties": False,
        },
    },
)


def _resolve_workspace_path(workspace: Path, raw_rel: str, *, for_write: bool) -> Path:
    if not isinstance(raw_rel, str) or not raw_rel.strip() or "\x00" in raw_rel:
        raise ValueError(f"Invalid relative workspace path: {raw_rel!r}")
    rel = Path(raw_rel)
    if rel.is_absolute() or ".." in rel.parts:
        raise ValueError(f"Path escapes workspace boundary: {raw_rel!r}")
    ws_root = workspace.resolve()
    candidate = (ws_root / rel).resolve()
    if candidate != ws_root and not candidate.is_relative_to(ws_root):
        raise ValueError(f"Resolved path escapes workspace boundary: {raw_rel!r}")
    rel_resolved = candidate.relative_to(ws_root)
    if ".git" in rel_resolved.parts:
        raise PermissionError(f"Policy blocked access to .git path: {rel_resolved.as_posix()}")
    if for_write and rel_resolved.parts and rel_resolved.parts[0] == "tests":
        raise PermissionError(f"Policy blocked write to protected starter tests path: {rel_resolved.as_posix()}")
    # Also reject walking through symlinks inside workspace.
    probe = ws_root
    for part in rel.parts:
        probe = probe / part
        if probe.is_symlink():
            raise PermissionError(f"Policy blocked symlink path: {raw_rel!r}")
    return candidate


def _tool_list_files(workspace: Path) -> dict[str, Any]:
    ws_root = workspace.resolve()
    files = sorted(
        p.relative_to(ws_root).as_posix()
        for p in ws_root.rglob("*")
        if p.is_file()
        and not p.is_symlink()
        and ".git" not in p.relative_to(ws_root).parts
        and "__pycache__" not in p.relative_to(ws_root).parts
    )
    return {"ok": True, "files": files}


def _tool_read_file(workspace: Path, arguments: Mapping[str, Any]) -> dict[str, Any]:
    target = _resolve_workspace_path(workspace, str(arguments.get("path", "")), for_write=False)
    if not target.is_file():
        return {"ok": False, "error": f"File not found: {arguments.get('path')!r}"}
    raw = target.read_bytes()
    if len(raw) > _MAX_READ_FILE_BYTES:
        return {"ok": False, "error": f"File exceeds {_MAX_READ_FILE_BYTES} byte read cap."}
    return {"ok": True, "content": raw.decode("utf-8", errors="replace")}


def _tool_write_file(workspace: Path, arguments: Mapping[str, Any]) -> dict[str, Any]:
    target = _resolve_workspace_path(workspace, str(arguments.get("path", "")), for_write=True)
    content = arguments.get("content")
    if not isinstance(content, str):
        return {"ok": False, "error": "write_file requires string 'content'."}
    encoded = content.encode("utf-8")
    if len(encoded) > _MAX_WRITE_FILE_BYTES:
        return {"ok": False, "error": f"write_file exceeds {_MAX_WRITE_FILE_BYTES} byte cap."}
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(encoded)
    return {"ok": True, "bytes_written": len(encoded)}


def _sanitized_tool_env(extra_secrets: tuple[str, ...] = ()) -> dict[str, str]:
    cleaned: dict[str, str] = {}
    for key, val in os.environ.items():
        upper = key.upper()
        if any(tok in upper for tok in _SENSITIVE_ENV_SUBSTRINGS):
            continue
        if extra_secrets and val in extra_secrets:
            continue
        cleaned[key] = val
    return cleaned


class _SigtermInterrupt(BaseException):
    """Internal exception raised to interrupt a blocked HTTP model call immediately on SIGTERM."""


def _drain_tail_selector(sel: selectors.BaseSelector, *, timeout: float, max_tail_bytes: int) -> None:
    for key, _ in sel.select(timeout=max(0.0, timeout)):
        try:
            chunk = os.read(key.fd, 8192)
        except BlockingIOError:
            continue
        except OSError:
            with contextlib.suppress(KeyError, ValueError):
                sel.unregister(key.fd)
            continue
        if not chunk:
            with contextlib.suppress(KeyError, ValueError):
                sel.unregister(key.fd)
            continue
        buf = cast(bytearray, key.data)
        buf.extend(chunk)
        if len(buf) > max_tail_bytes:
            del buf[: len(buf) - max_tail_bytes]


def _run_bounded_command_capture(
    argv: list[str],
    *,
    cwd: Path,
    env: Mapping[str, str],
    timeout_sec: float,
    max_tail_bytes: int,
) -> tuple[int, str, str]:
    proc = subprocess.Popen(
        argv,
        cwd=cwd,
        env=dict(env),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    assert proc.stdout is not None
    assert proc.stderr is not None
    sel = selectors.DefaultSelector()
    out_buf = bytearray()
    err_buf = bytearray()
    for stream, buf in ((proc.stdout, out_buf), (proc.stderr, err_buf)):
        os.set_blocking(stream.fileno(), False)
        sel.register(stream.fileno(), selectors.EVENT_READ, buf)

    deadline = time.monotonic() + max(0.05, timeout_sec)
    timed_out = False
    try:
        while proc.poll() is None:
            rem = deadline - time.monotonic()
            if rem <= 0.0:
                timed_out = True
                _terminate_cli_group(proc)
                break
            _drain_tail_selector(sel, timeout=min(0.05, rem), max_tail_bytes=max_tail_bytes)
        drain_deadline = time.monotonic() + 0.1
        while sel.get_map() and time.monotonic() < drain_deadline:
            _drain_tail_selector(
                sel,
                timeout=min(0.02, drain_deadline - time.monotonic()),
                max_tail_bytes=max_tail_bytes,
            )
    finally:
        _terminate_cli_group(proc)
        sel.close()
        with contextlib.suppress(OSError):
            proc.stdout.close()
        with contextlib.suppress(OSError):
            proc.stderr.close()

    if timed_out:
        raise subprocess.TimeoutExpired(argv, timeout_sec)
    return (
        int(proc.returncode or 0),
        bytes(out_buf).decode("utf-8", errors="replace"),
        bytes(err_buf).decode("utf-8", errors="replace"),
    )


def _tool_run_command(
    workspace: Path,
    arguments: Mapping[str, Any],
    *,
    allow_shell_tool: bool,
    tool_timeout_sec: float,
    secret_values: tuple[str, ...] = (),
) -> dict[str, Any]:
    if not allow_shell_tool:
        return {"ok": False, "error": "run_command is disabled by policy."}
    raw_cmd = arguments.get("command")
    if isinstance(raw_cmd, list) and raw_cmd and all(isinstance(item, str) for item in raw_cmd):
        argv = list(raw_cmd)
    elif isinstance(raw_cmd, str) and raw_cmd.strip():
        argv = shlex.split(raw_cmd)
    else:
        return {"ok": False, "error": "run_command requires a non-empty command string or argv list."}
    rc, stdout_text, stderr_text = _run_bounded_command_capture(
        argv,
        cwd=workspace.resolve(),
        env=_sanitized_tool_env(secret_values),
        timeout_sec=tool_timeout_sec,
        max_tail_bytes=_MAX_TOOL_OUTPUT_CHARS * 4,
    )
    return {
        "ok": rc == 0,
        "exit_code": rc,
        "stdout": _scrub_string(stdout_text[-_MAX_TOOL_OUTPUT_CHARS:], secret_values),
        "stderr": _scrub_string(stderr_text[-_MAX_TOOL_OUTPUT_CHARS:], secret_values),
    }


def _execute_workspace_tool(
    workspace: Path,
    call: ToolCallSpec,
    *,
    allow_shell_tool: bool,
    tool_timeout_sec: float,
    secret_values: tuple[str, ...] = (),
) -> dict[str, Any]:
    if call.parse_error is not None:
        return {"ok": False, "error": call.parse_error}
    try:
        if call.name == "list_files":
            result = _tool_list_files(workspace)
        elif call.name == "read_file":
            result = _tool_read_file(workspace, call.arguments)
        elif call.name == "write_file":
            result = _tool_write_file(workspace, call.arguments)
        elif call.name == "run_command":
            result = _tool_run_command(
                workspace,
                call.arguments,
                allow_shell_tool=allow_shell_tool,
                tool_timeout_sec=tool_timeout_sec,
                secret_values=secret_values,
            )
        else:
            result = {"ok": False, "error": f"Unknown tool: {call.name!r}"}
    except PermissionError as exc:
        result = {"ok": False, "policy_blocked": True, "error": str(exc)}
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        result = {"ok": False, "error": str(exc)}
    return result


def _as_mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _decode_tool_arguments(raw: Any) -> tuple[dict[str, Any], str | None]:
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:
            return {}, f"Malformed or truncated tool arguments JSON: {exc}"
    else:
        parsed = raw
    if not isinstance(parsed, dict):
        return {}, f"Tool arguments must decode to a JSON object, got {type(parsed).__name__}."
    return dict(parsed), None


def _build_proxy_opener() -> urllib.request.OpenerDirector:
    proxies: dict[str, str] = {}
    http_proxy = os.environ.get("HTTP_PROXY") or os.environ.get("http_proxy") or os.environ.get("ALL_PROXY")
    https_proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy") or os.environ.get("ALL_PROXY")
    if http_proxy:
        proxies["http"] = http_proxy
    if https_proxy:
        proxies["https"] = https_proxy
    return urllib.request.build_opener(urllib.request.ProxyHandler(proxies))


def _post_json(
    url: str,
    *,
    headers: Mapping[str, str],
    payload: Mapping[str, Any],
    timeout_sec: float,
) -> tuple[int, dict[str, str], dict[str, Any]]:
    body = json.dumps(payload, ensure_ascii=True).encode("utf-8")
    req = urllib.request.Request(url, data=body, headers=dict(headers), method="POST")
    opener = _build_proxy_opener()
    with opener.open(req, timeout=timeout_sec) as resp:
        status = int(resp.status)
        resp_headers = {k.lower(): v for k, v in resp.headers.items()}
        parsed = json.loads(resp.read().decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("Provider HTTP response must be a JSON object.")
        return status, resp_headers, parsed


def _optional_decimal_from_sources(
    usage_map: Mapping[str, Any],
    headers: Mapping[str, str],
    *,
    json_keys: tuple[str, ...],
    header_key: str,
) -> Decimal | None:
    for key in json_keys:
        val = usage_map.get(key)
        if val is not None:
            return _quantize_money(to_decimal(val, name=key))
    hdr = headers.get(header_key)
    if hdr is not None and hdr.strip():
        return _quantize_money(to_decimal(hdr.strip(), name=header_key))
    return None


def _parse_anthropic_response(
    raw: Mapping[str, Any],
    headers: Mapping[str, str],
    pricing: ModelPricing,
) -> ModelTurnResponse:
    content = raw.get("content")
    if not isinstance(content, list):
        raise ValueError("Anthropic response missing list 'content'.")
    text_parts: list[str] = []
    calls: list[ToolCallSpec] = []
    for block in content:
        if not isinstance(block, dict):
            continue
        btype = block.get("type")
        if btype == "text" and isinstance(block.get("text"), str):
            text_parts.append(block["text"])
        elif btype == "tool_use":
            calls.append(
                ToolCallSpec(
                    call_id=str(block.get("id") or f"call_{len(calls) + 1}"),
                    name=str(block.get("name", "")),
                    arguments=dict(block.get("input")) if isinstance(block.get("input"), dict) else {},
                )
            )
    raw_usage = raw.get("usage")
    usage = raw_usage if isinstance(raw_usage, Mapping) else {}
    in_tok = int(usage.get("input_tokens", 0))
    cached_tok = int(usage.get("cache_read_input_tokens", 0))
    cache_write_tok = int(usage.get("cache_creation_input_tokens", 0))
    out_tok = int(usage.get("output_tokens", 0))
    cost_usd = _optional_decimal_from_sources(
        usage,
        headers,
        json_keys=("cost_usd",),
        header_key="x-proofrig-cost-usd",
    )
    if cost_usd is None:
        if not usage:
            raise ValueError("Anthropic response missing usage metadata.")
        # Anthropic input_tokens excludes cache read/write tokens.
        cost_usd = pricing.estimate_cost_usd(
            input_tokens=in_tok,
            cached_input_tokens=cached_tok,
            cache_write_input_tokens=cache_write_tok,
            output_tokens=out_tok,
            input_includes_cached=False,
        )
    cost_gbp = _optional_decimal_from_sources(
        usage,
        headers,
        json_keys=("cost_gbp",),
        header_key="x-proofrig-cost-gbp",
    )
    return ModelTurnResponse(
        text="\n".join(text_parts),
        tool_calls=tuple(calls),
        input_tokens=in_tok + cached_tok + cache_write_tok,
        cached_input_tokens=cached_tok,
        output_tokens=out_tok,
        cost_usd=cost_usd,
        cost_gbp=cost_gbp,
        stop_reason=str(raw.get("stop_reason", "end_turn")),
        raw_assistant_message={"role": "assistant", "content": content},
    )


def _parse_openai_chat_response(
    raw: Mapping[str, Any],
    headers: Mapping[str, str],
    pricing: ModelPricing,
) -> ModelTurnResponse:
    choices = raw.get("choices")
    if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
        raise ValueError("OpenAI Chat response missing choices[0].")
    msg = choices[0].get("message")
    if not isinstance(msg, dict):
        raise ValueError("OpenAI Chat response missing choices[0].message.")
    text = str(msg.get("content") or "")
    calls: list[ToolCallSpec] = []
    raw_calls = msg.get("tool_calls")
    if isinstance(raw_calls, list):
        for idx, tc in enumerate(raw_calls, start=1):
            if not isinstance(tc, dict):
                continue
            fn = tc.get("function") if isinstance(tc.get("function"), dict) else {}
            args, arg_err = _decode_tool_arguments(fn.get("arguments", "{}"))
            calls.append(
                ToolCallSpec(
                    call_id=str(tc.get("id") or f"call_{idx}"),
                    name=str(fn.get("name", "")),
                    arguments=args,
                    parse_error=arg_err,
                )
            )
    raw_usage = raw.get("usage")
    usage = raw_usage if isinstance(raw_usage, Mapping) else {}
    details = _as_mapping(usage.get("prompt_tokens_details"))
    in_tok = int(usage.get("prompt_tokens", 0))
    cached_tok = int(details.get("cached_tokens", 0))
    out_tok = int(usage.get("completion_tokens", 0))
    cost_usd = _optional_decimal_from_sources(
        usage,
        headers,
        json_keys=("cost_usd",),
        header_key="x-proofrig-cost-usd",
    )
    if cost_usd is None:
        if not usage:
            raise ValueError("OpenAI Chat response missing usage metadata.")
        cost_usd = pricing.estimate_cost_usd(
            input_tokens=in_tok,
            cached_input_tokens=cached_tok,
            output_tokens=out_tok,
        )
    cost_gbp = _optional_decimal_from_sources(
        usage,
        headers,
        json_keys=("cost_gbp",),
        header_key="x-proofrig-cost-gbp",
    )
    return ModelTurnResponse(
        text=text,
        tool_calls=tuple(calls),
        input_tokens=in_tok,
        cached_input_tokens=cached_tok,
        output_tokens=out_tok,
        cost_usd=cost_usd,
        cost_gbp=cost_gbp,
        stop_reason=str(choices[0].get("finish_reason", "stop")),
        raw_assistant_message=dict(msg),
    )


def _parse_openai_responses_response(
    raw: Mapping[str, Any],
    headers: Mapping[str, str],
    pricing: ModelPricing,
) -> ModelTurnResponse:
    output = raw.get("output")
    if not isinstance(output, list):
        raise ValueError("OpenAI Responses payload missing list 'output'.")
    text_parts: list[str] = []
    calls: list[ToolCallSpec] = []
    for idx, item in enumerate(output, start=1):
        if not isinstance(item, dict):
            continue
        itype = item.get("type")
        if itype == "function_call":
            args, arg_err = _decode_tool_arguments(item.get("arguments", "{}"))
            calls.append(
                ToolCallSpec(
                    call_id=str(item.get("call_id") or item.get("id") or f"call_{idx}"),
                    name=str(item.get("name", "")),
                    arguments=args,
                    parse_error=arg_err,
                )
            )
        elif itype == "message" and isinstance(item.get("content"), list):
            for part in item["content"]:
                if isinstance(part, dict) and isinstance(part.get("text"), str):
                    text_parts.append(part["text"])
    raw_usage = raw.get("usage")
    usage = raw_usage if isinstance(raw_usage, Mapping) else {}
    details = _as_mapping(usage.get("input_tokens_details"))
    in_tok = int(usage.get("input_tokens", 0))
    cached_tok = int(details.get("cached_tokens", 0))
    out_tok = int(usage.get("output_tokens", 0))
    cost_usd = _optional_decimal_from_sources(
        usage,
        headers,
        json_keys=("cost_usd",),
        header_key="x-proofrig-cost-usd",
    )
    if cost_usd is None:
        if not usage:
            raise ValueError("OpenAI Responses payload missing usage metadata.")
        cost_usd = pricing.estimate_cost_usd(
            input_tokens=in_tok,
            cached_input_tokens=cached_tok,
            output_tokens=out_tok,
        )
    cost_gbp = _optional_decimal_from_sources(
        usage,
        headers,
        json_keys=("cost_gbp",),
        header_key="x-proofrig-cost-gbp",
    )
    return ModelTurnResponse(
        text="\n".join(text_parts),
        tool_calls=tuple(calls),
        input_tokens=in_tok,
        cached_input_tokens=cached_tok,
        output_tokens=out_tok,
        cost_usd=cost_usd,
        cost_gbp=cost_gbp,
        stop_reason=str(raw.get("status", "completed")),
        raw_assistant_message={"output": output},
    )


def _parse_gemini_response(
    raw: Mapping[str, Any],
    headers: Mapping[str, str],
    pricing: ModelPricing,
) -> ModelTurnResponse:
    candidates = raw.get("candidates")
    if not isinstance(candidates, list) or not candidates or not isinstance(candidates[0], dict):
        raise ValueError("Gemini response missing candidates[0].")
    content = candidates[0].get("content")
    raw_parts = content.get("parts") if isinstance(content, dict) else None
    parts = raw_parts if isinstance(raw_parts, list) else []
    text_parts: list[str] = []
    calls: list[ToolCallSpec] = []
    for idx, part in enumerate(parts, start=1):
        if not isinstance(part, dict):
            continue
        if isinstance(part.get("text"), str):
            text_parts.append(part["text"])
        fn_call = part.get("functionCall")
        if isinstance(fn_call, dict):
            calls.append(
                ToolCallSpec(
                    call_id=f"gemini_call_{idx}",
                    name=str(fn_call.get("name", "")),
                    arguments=dict(fn_call.get("args")) if isinstance(fn_call.get("args"), dict) else {},
                )
            )
    raw_usage = raw.get("usageMetadata")
    usage = raw_usage if isinstance(raw_usage, Mapping) else {}
    in_tok = int(usage.get("promptTokenCount", 0))
    cached_tok = int(usage.get("cachedContentTokenCount", 0))
    thoughts_tok = int(usage.get("thoughtsTokenCount", 0))
    out_tok = int(usage.get("candidatesTokenCount", 0)) + thoughts_tok
    cost_usd = _optional_decimal_from_sources(
        usage,
        headers,
        json_keys=("cost_usd", "costUsd"),
        header_key="x-proofrig-cost-usd",
    )
    if cost_usd is None:
        if not usage:
            raise ValueError("Gemini response missing usageMetadata.")
        cost_usd = pricing.estimate_cost_usd(
            input_tokens=in_tok,
            cached_input_tokens=cached_tok,
            output_tokens=out_tok,
        )
    cost_gbp = _optional_decimal_from_sources(
        usage,
        headers,
        json_keys=("cost_gbp", "costGbp"),
        header_key="x-proofrig-cost-gbp",
    )
    return ModelTurnResponse(
        text="\n".join(text_parts),
        tool_calls=tuple(calls),
        input_tokens=in_tok,
        cached_input_tokens=cached_tok,
        output_tokens=out_tok,
        cost_usd=cost_usd,
        cost_gbp=cost_gbp,
        stop_reason=str(candidates[0].get("finishReason", "STOP")),
        raw_assistant_message={"role": "model", "parts": parts},
    )


def _write_usage_receipt(
    usage_path: Path | None,
    *,
    snap: BudgetSnapshot,
    transcript_path: Path,
    transcript_sha256: str,
    infra_error: Literal["H1", "H2"] | None,
) -> Path | None:
    if usage_path is None:
        return None
    payload: dict[str, Any] = {
        "turns": snap.turns,
        "tool_calls": snap.tool_calls,
        "input_tokens": snap.input_tokens,
        "cached_input_tokens": snap.cached_input_tokens,
        "output_tokens": snap.output_tokens,
        "transcript_path": str(transcript_path),
        "transcript_sha256": transcript_sha256,
    }
    if snap.cost_known:
        payload["cost_usd"] = float(snap.cost_usd)
    if snap.cost_gbp is not None:
        payload["cost_gbp"] = float(snap.cost_gbp)
    if snap.cap_exceeded is not None:
        payload["cap_exceeded"] = snap.cap_exceeded
    if snap.halt_reason is not None:
        payload["halt_reason"] = snap.halt_reason
    if infra_error is not None:
        payload["infra_error"] = infra_error

    usage_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = usage_path.with_suffix(".tmp")
    tmp_path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    tmp_path.replace(usage_path)
    return usage_path


class MinimalCodingAgent:
    """Minimal metered coding agent supporting Anthropic, OpenAI Chat/Responses, and Gemini wire formats."""

    def __init__(self, config: MinimalAgentConfig) -> None:
        self._cfg = config
        self._ledger = BudgetLedger(config.budget)

    def _build_system_and_user_prompt(self) -> tuple[str, str]:
        contract_text = ""
        if self._cfg.contract_path is not None and self._cfg.contract_path.is_file():
            contract_text = self._cfg.contract_path.read_text(encoding="utf-8")
        system_prompt = (
            "You are a coding agent working inside an isolated workspace. "
            "Use the provided tools to inspect files, implement the required changes, and verify them. "
            "Do not edit tests/ or .git/."
        )
        user_prompt = contract_text or "Inspect the workspace files and complete the task described in README.md."
        return system_prompt, user_prompt

    def _build_request(
        self,
        *,
        system_prompt: str,
        history: list[dict[str, Any]],
    ) -> tuple[dict[str, str], dict[str, Any]]:
        headers: dict[str, str] = {"Content-Type": "application/json"}
        for key, val in self._cfg.extra_headers:
            headers[key] = val

        if self._cfg.provider == "anthropic":
            headers["anthropic-version"] = "2023-06-01"
            if self._cfg.api_key:
                headers["x-api-key"] = self._cfg.api_key
            tools = [
                {"name": t["name"], "description": t["description"], "input_schema": t["parameters"]}
                for t in _TOOL_DEFINITIONS
            ]
            body: dict[str, Any] = {
                "model": self._cfg.model,
                "max_tokens": self._cfg.max_output_tokens,
                "system": system_prompt,
                "messages": history,
                "tools": tools,
            }
            return headers, body

        if self._cfg.provider == "openai":
            if self._cfg.api_key:
                headers["Authorization"] = f"Bearer {self._cfg.api_key}"
            tools = [{"type": "function", "function": t} for t in _TOOL_DEFINITIONS]
            body = {
                "model": self._cfg.model,
                "max_completion_tokens": self._cfg.max_output_tokens,
                "messages": [{"role": "system", "content": system_prompt}, *history],
                "tools": tools,
            }
            if self._cfg.reasoning_effort:
                body["reasoning_effort"] = self._cfg.reasoning_effort
            return headers, body

        if self._cfg.provider == "openai-responses":
            if self._cfg.api_key:
                headers["Authorization"] = f"Bearer {self._cfg.api_key}"
            tools = [{"type": "function", **t} for t in _TOOL_DEFINITIONS]
            body = {
                "model": self._cfg.model,
                "max_output_tokens": self._cfg.max_output_tokens,
                "instructions": system_prompt,
                "input": history,
                "tools": tools,
            }
            if self._cfg.reasoning_effort:
                body["reasoning"] = {"effort": self._cfg.reasoning_effort}
            return headers, body

        if self._cfg.api_key:
            headers["x-goog-api-key"] = self._cfg.api_key
        body = {
            "systemInstruction": {"parts": [{"text": system_prompt}]},
            "contents": history,
            "tools": [{"functionDeclarations": list(_TOOL_DEFINITIONS)}],
            "generationConfig": {"maxOutputTokens": self._cfg.max_output_tokens},
        }
        return headers, body

    def _parse_response(self, raw: Mapping[str, Any], headers: Mapping[str, str]) -> ModelTurnResponse:
        if self._cfg.provider == "anthropic":
            return _parse_anthropic_response(raw, headers, self._cfg.pricing)
        if self._cfg.provider == "openai":
            return _parse_openai_chat_response(raw, headers, self._cfg.pricing)
        if self._cfg.provider == "openai-responses":
            return _parse_openai_responses_response(raw, headers, self._cfg.pricing)
        return _parse_gemini_response(raw, headers, self._cfg.pricing)

    def _initial_history(self, user_prompt: str) -> list[dict[str, Any]]:
        if self._cfg.provider == "gemini":
            return [{"role": "user", "parts": [{"text": user_prompt}]}]
        return [{"role": "user", "content": user_prompt}]

    def _append_turn_and_tool_results(
        self,
        history: list[dict[str, Any]],
        resp: ModelTurnResponse,
        results: list[tuple[ToolCallSpec, dict[str, Any]]],
    ) -> None:
        if self._cfg.provider == "anthropic":
            history.append(resp.raw_assistant_message)
            history.append(
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": call.call_id,
                            "content": json.dumps(out, ensure_ascii=False),
                        }
                        for call, out in results
                    ],
                }
            )
            return

        if self._cfg.provider == "openai":
            history.append(resp.raw_assistant_message)
            for call, out in results:
                history.append(
                    {
                        "role": "tool",
                        "tool_call_id": call.call_id,
                        "content": json.dumps(out, ensure_ascii=False),
                    }
                )
            return

        if self._cfg.provider == "openai-responses":
            output_items = resp.raw_assistant_message.get("output")
            if isinstance(output_items, list):
                history.extend(output_items)
            for call, out in results:
                history.append(
                    {
                        "type": "function_call_output",
                        "call_id": call.call_id,
                        "output": json.dumps(out, ensure_ascii=False),
                    }
                )
            return

        history.append(resp.raw_assistant_message)
        history.append(
            {
                "role": "user",
                "parts": [{"functionResponse": {"name": call.name, "response": out}} for call, out in results],
            }
        )

    def _estimate_next_call_cost_usd(self, body: Mapping[str, Any]) -> Decimal:
        # Rough conservative upper bound (~3 UTF-8 bytes per token) plus full max_output_tokens cap.
        encoded = json.dumps(body, ensure_ascii=True).encode("utf-8")
        est_input_tokens = max(1, len(encoded) // 3)
        return self._cfg.pricing.estimate_cost_usd(
            input_tokens=est_input_tokens,
            output_tokens=self._cfg.max_output_tokens,
            input_includes_cached=False,
        )

    def _remaining_wall_sec(self, t0: float) -> float | None:
        lim = self._cfg.budget.wall_clock_timeout_sec
        if lim is None:
            return None
        return lim - (time.monotonic() - t0)

    def _classify_network_error(
        self,
        *,
        tw: TranscriptWriter,
        turn_idx: int,
        exc: Exception,
    ) -> tuple[None, Literal["H1", "H2"], bool]:
        err_text = str(exc)
        reason_text = str(exc.reason) if isinstance(exc, urllib.error.URLError) else err_text
        if (
            "Tunnel connection failed: 403" in reason_text
            or "Egress blocked" in err_text
            or ("403" in reason_text and "Forbidden" in reason_text)
        ):
            tw.write_event(
                "egress_blocked",
                turn=turn_idx,
                payload={"api_url": self._cfg.api_url, "status_code": 403, "detail": err_text[:500]},
            )
            return None, "H2", False
        # Response-phase errors (read timeout, IncompleteRead, RemoteDisconnected) arrive unwrapped by URLError.
        maybe_billed = not isinstance(exc, urllib.error.URLError)
        tw.write_event("model_response", turn=turn_idx, payload={"error": err_text})
        return None, "H1", maybe_billed

    def _call_model_once(
        self,
        *,
        tw: TranscriptWriter,
        turn_idx: int,
        headers: dict[str, str],
        body: dict[str, Any],
        timeout_sec: float,
    ) -> tuple[ModelTurnResponse | None, Literal["H1", "H2"] | None, bool]:
        tw.write_event(
            "model_request",
            turn=turn_idx,
            payload={"provider": self._cfg.provider, "model": self._cfg.model, "api_url": self._cfg.api_url},
        )
        try:
            _status, resp_headers, raw_resp = _post_json(
                self._cfg.api_url,
                headers=headers,
                payload=body,
                timeout_sec=max(0.05, timeout_sec),
            )
        except urllib.error.HTTPError as exc:
            try:
                err_body = exc.read().decode("utf-8", errors="replace")[:500]
            except (OSError, http.client.HTTPException, ValueError) as read_exc:
                err_body = f"<unreadable error body: {read_exc}>"
            finally:
                with contextlib.suppress(OSError):
                    exc.close()
            if exc.code == 403 and (exc.headers.get("X-ProofRig-Egress") == "blocked" or "Egress blocked" in err_body):
                tw.write_event(
                    "egress_blocked",
                    turn=turn_idx,
                    payload={"api_url": self._cfg.api_url, "status_code": 403, "detail": err_body},
                )
                return None, "H2", False
            tw.write_event(
                "model_response",
                turn=turn_idx,
                payload={"error": f"HTTP {exc.code}: {err_body}", "status_code": exc.code},
            )
            return None, ("H1" if exc.code in {408, 429} or exc.code >= 500 else "H2"), False
        except (urllib.error.URLError, TimeoutError, OSError, http.client.HTTPException) as exc:
            return self._classify_network_error(tw=tw, turn_idx=turn_idx, exc=exc)
        except (ValueError, json.JSONDecodeError) as exc:
            self._ledger.mark_cost_unknown(f"malformed_response:{exc}")
            tw.write_event("model_response", turn=turn_idx, payload={"error": f"Malformed response: {exc}"})
            return None, "H2", False

        try:
            parsed = self._parse_response(raw_resp, resp_headers)
        except (ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
            self._ledger.mark_cost_unknown(f"response_parse_or_usage_error:{exc}")
            tw.write_event("model_response", turn=turn_idx, payload={"error": f"Response parse error: {exc}"})
            return None, "H2", False
        return parsed, None, False

    def _run_tool_batch(
        self,
        *,
        tw: TranscriptWriter,
        turn_idx: int,
        calls: tuple[ToolCallSpec, ...],
        t0: float,
        sigterm_received: threading.Event,
        secret_values: tuple[str, ...],
    ) -> tuple[list[tuple[ToolCallSpec, dict[str, Any]]], bool]:
        tool_results: list[tuple[ToolCallSpec, dict[str, Any]]] = []
        for call in calls:
            if sigterm_received.is_set():
                self._ledger.mark_signal_halt("sigterm_received")
                return tool_results, True
            rem_tool = self._remaining_wall_sec(t0)
            if rem_tool is not None and rem_tool <= 0.0:
                self._ledger.mark_signal_halt("wall_clock_timeout_exceeded")
                return tool_results, True
            eff_tool_timeout = (
                min(self._cfg.tool_timeout_sec, rem_tool) if rem_tool is not None else self._cfg.tool_timeout_sec
            )
            self._ledger.add_tool_calls(1)
            tw.write_event(
                "tool_call",
                turn=turn_idx,
                payload={"call_id": call.call_id, "name": call.name, "arguments": call.arguments},
            )
            out = _execute_workspace_tool(
                self._cfg.workspace,
                call,
                allow_shell_tool=self._cfg.allow_shell_tool,
                tool_timeout_sec=eff_tool_timeout,
                secret_values=secret_values,
            )
            tw.write_event(
                "tool_result",
                turn=turn_idx,
                payload={"call_id": call.call_id, "name": call.name, "result": out},
            )
            tool_results.append((call, out))
        return tool_results, False

    def _invoke_model_interruptible(
        self,
        *,
        tw: TranscriptWriter,
        turn_idx: int,
        headers: dict[str, str],
        body: dict[str, Any],
        timeout_sec: float,
        in_model_call: threading.Event,
        sigterm_received: threading.Event,
    ) -> tuple[ModelTurnResponse | None, Literal["H1", "H2"] | None, bool]:
        in_model_call.set()
        try:
            return self._call_model_once(
                tw=tw,
                turn_idx=turn_idx,
                headers=headers,
                body=body,
                timeout_sec=timeout_sec,
            )
        except _SigtermInterrupt:
            sigterm_received.set()
            return None, None, True
        finally:
            in_model_call.clear()

    def _execute_turn_loop(
        self,
        *,
        tw: TranscriptWriter,
        system_prompt: str,
        history: list[dict[str, Any]],
        t0: float,
        sigterm_received: threading.Event,
        in_model_call: threading.Event,
        secret_values: tuple[str, ...],
    ) -> Literal["H1", "H2"] | None:
        outcome: Literal["H1", "H2"] | None = None
        while True:
            if sigterm_received.is_set():
                self._ledger.mark_signal_halt("sigterm_received")
                tw.write_event(
                    "budget_halt",
                    turn=self._ledger.snapshot().turns,
                    payload={"phase": "signal", "cap_exceeded": "timeout", "halt_reason": "sigterm_received"},
                )
                break

            headers, body = self._build_request(system_prompt=system_prompt, history=history)
            est_next_usd = self._estimate_next_call_cost_usd(body)
            pre_decision = self._ledger.check_before_call(
                estimated_next_cost_usd=est_next_usd,
                elapsed_sec=time.monotonic() - t0,
            )
            if not pre_decision.allowed:
                tw.write_event(
                    "budget_halt",
                    turn=self._ledger.snapshot().turns,
                    payload={
                        "phase": "pre_call",
                        "cap_exceeded": pre_decision.cap_exceeded,
                        "halt_reason": pre_decision.halt_reason,
                        "estimated_next_cost_usd": str(est_next_usd),
                        "remaining_usd": (
                            str(pre_decision.remaining_usd) if pre_decision.remaining_usd is not None else None
                        ),
                        "remaining_gbp": (
                            str(pre_decision.remaining_gbp) if pre_decision.remaining_gbp is not None else None
                        ),
                    },
                )
                break

            rem_sec = self._remaining_wall_sec(t0)
            req_timeout = (
                min(self._cfg.request_timeout_sec, rem_sec) if rem_sec is not None else self._cfg.request_timeout_sec
            )
            turn_idx = self._ledger.snapshot().turns + 1
            resp, call_err, maybe_billed = self._invoke_model_interruptible(
                tw=tw,
                turn_idx=turn_idx,
                headers=headers,
                body=body,
                timeout_sec=req_timeout,
                in_model_call=in_model_call,
                sigterm_received=sigterm_received,
            )

            if sigterm_received.is_set():
                if maybe_billed:
                    self._ledger.reconcile_cumulative_cost(delta_usd=est_next_usd, delta_gbp=None)
                self._ledger.mark_signal_halt("sigterm_received")
                tw.write_event(
                    "budget_halt",
                    turn=self._ledger.snapshot().turns,
                    payload={"phase": "signal", "cap_exceeded": "timeout", "halt_reason": "sigterm_received"},
                )
                break
            if call_err is not None or resp is None:
                rem_after = self._remaining_wall_sec(t0)
                if maybe_billed or (rem_after is not None and rem_after <= 0.05 and call_err == "H1"):
                    self._ledger.reconcile_cumulative_cost(delta_usd=est_next_usd, delta_gbp=None)
                if rem_after is not None and rem_after <= 0.05 and call_err == "H1":
                    self._ledger.mark_signal_halt("wall_clock_timeout_exceeded")
                    tw.write_event(
                        "budget_halt",
                        turn=self._ledger.snapshot().turns,
                        payload={
                            "phase": "wall_clock",
                            "cap_exceeded": "timeout",
                            "halt_reason": "wall_clock_timeout_exceeded",
                        },
                    )
                else:
                    outcome = call_err or "H2"
                break

            post_decision = self._ledger.record_turn(
                cost_usd=resp.cost_usd,
                cost_gbp=resp.cost_gbp,
                input_tokens=resp.input_tokens,
                cached_input_tokens=resp.cached_input_tokens,
                output_tokens=resp.output_tokens,
            )
            tw.write_event(
                "model_response",
                turn=turn_idx,
                payload={
                    "stop_reason": resp.stop_reason,
                    "text": resp.text[:4000],
                    "tool_call_count": len(resp.tool_calls),
                    "input_tokens": resp.input_tokens,
                    "cached_input_tokens": resp.cached_input_tokens,
                    "output_tokens": resp.output_tokens,
                    "cost_usd": str(resp.cost_usd),
                    "cost_gbp": str(resp.cost_gbp) if resp.cost_gbp is not None else None,
                },
            )
            if not post_decision.allowed:
                tw.write_event(
                    "budget_halt",
                    turn=turn_idx,
                    payload={
                        "phase": "post_call",
                        "cap_exceeded": post_decision.cap_exceeded,
                        "halt_reason": post_decision.halt_reason,
                    },
                )
                break
            if not resp.tool_calls:
                break

            tool_results, halted_in_tools = self._run_tool_batch(
                tw=tw,
                turn_idx=turn_idx,
                calls=resp.tool_calls,
                t0=t0,
                sigterm_received=sigterm_received,
                secret_values=secret_values,
            )
            if halted_in_tools:
                snap_now = self._ledger.snapshot()
                tw.write_event(
                    "budget_halt",
                    turn=snap_now.turns,
                    payload={
                        "phase": "wall_clock",
                        "cap_exceeded": snap_now.cap_exceeded,
                        "halt_reason": snap_now.halt_reason,
                    },
                )
                break
            self._append_turn_and_tool_results(history, resp, tool_results)
        return outcome

    def run(self) -> AdapterRunResult:
        """Execute the multi-turn tool loop with pre-call budget checks and full JSONL transcript logging."""
        t0 = time.monotonic()
        system_prompt, user_prompt = self._build_system_and_user_prompt()
        history = self._initial_history(user_prompt)
        infra_error: Literal["H1", "H2"] | None = None
        secret_values = _collect_secret_values((self._cfg.api_key,))
        sigterm_received = threading.Event()
        in_model_call = threading.Event()
        prev_sigterm = None
        install_sigterm = hasattr(signal, "SIGTERM") and threading.current_thread() is threading.main_thread()
        if install_sigterm:

            def _on_sigterm(_signum: int, _frame: FrameType | None) -> None:
                sigterm_received.set()
                if in_model_call.is_set():
                    raise _SigtermInterrupt

            prev_sigterm = signal.signal(signal.SIGTERM, _on_sigterm)

        try:
            with TranscriptWriter(self._cfg.transcript_path, secret_values=secret_values) as tw:
                tw.write_event(
                    "session_start",
                    turn=0,
                    payload={
                        "provider": self._cfg.provider,
                        "model": self._cfg.model,
                        "api_url": self._cfg.api_url,
                        "max_turns": self._cfg.budget.max_turns,
                        "max_output_tokens": self._cfg.max_output_tokens,
                        "max_cost_usd": str(self._cfg.budget.max_cost_usd),
                        "max_total_cost_usd": (
                            str(self._cfg.budget.max_total_cost_usd)
                            if self._cfg.budget.max_total_cost_usd is not None
                            else None
                        ),
                        "max_total_cost_gbp": (
                            str(self._cfg.budget.max_total_cost_gbp)
                            if self._cfg.budget.max_total_cost_gbp is not None
                            else None
                        ),
                    },
                )
                infra_error = self._execute_turn_loop(
                    tw=tw,
                    system_prompt=system_prompt,
                    history=history,
                    t0=t0,
                    sigterm_received=sigterm_received,
                    in_model_call=in_model_call,
                    secret_values=secret_values,
                )
                snap = self._ledger.snapshot()
                tw.write_event(
                    "session_end",
                    turn=snap.turns,
                    payload={
                        "turns": snap.turns,
                        "tool_calls": snap.tool_calls,
                        "cost_known": snap.cost_known,
                        "cost_usd": str(snap.cost_usd) if snap.cost_known else None,
                        "cost_gbp": str(snap.cost_gbp) if snap.cost_gbp is not None else None,
                        "cap_exceeded": snap.cap_exceeded,
                        "halt_reason": snap.halt_reason,
                        "infra_error": infra_error,
                    },
                )
                transcript_path, transcript_sha256 = tw.finalize()
        finally:
            if install_sigterm and prev_sigterm is not None:
                signal.signal(signal.SIGTERM, prev_sigterm)

        receipt_path = _write_usage_receipt(
            self._cfg.usage_path,
            snap=snap,
            transcript_path=transcript_path,
            transcript_sha256=transcript_sha256,
            infra_error=infra_error,
        )
        return AdapterRunResult(
            ok=infra_error is None and snap.cap_exceeded is None,
            turns=snap.turns,
            tool_calls=snap.tool_calls,
            input_tokens=snap.input_tokens,
            cached_input_tokens=snap.cached_input_tokens,
            output_tokens=snap.output_tokens,
            cost_usd=snap.cost_usd,
            cost_gbp=snap.cost_gbp,
            transcript_path=transcript_path,
            transcript_sha256=transcript_sha256,
            cap_exceeded=snap.cap_exceeded,
            halt_reason=snap.halt_reason,
            infra_error=infra_error,
            receipt_path=receipt_path,
        )


@dataclass(frozen=True, slots=True)
class StreamJsonAdapterConfig:
    """Configuration for `StreamJsonCliAdapter` wrapping external stream-json coding CLIs."""

    cli_argv: tuple[str, ...]
    workspace: Path
    transcript_path: Path
    budget: BudgetLimits
    pricing: ModelPricing | None = None
    usage_path: Path | None = None
    env: Mapping[str, str] | None = None


def _pgroup_alive(pgid: int) -> bool:
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _terminate_cli_group(proc: subprocess.Popen[bytes]) -> None:
    pgid = proc.pid
    with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
        os.killpg(pgid, signal.SIGTERM)
    deadline = time.monotonic() + 1.0
    while time.monotonic() < deadline and (proc.poll() is None or _pgroup_alive(pgid)):
        time.sleep(0.02)
    if proc.poll() is None or _pgroup_alive(pgid):
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(pgid, signal.SIGKILL)
        with contextlib.suppress(subprocess.TimeoutExpired, OSError):
            proc.wait(timeout=1.0)


def _extract_stream_turn_metrics(
    event: Mapping[str, Any],
    pricing: ModelPricing | None,
    *,
    is_anthropic_nested: bool = False,
) -> tuple[int, int, int, Decimal | None, Decimal | None, str | None]:
    raw_msg = event.get("message")
    msg_usage = raw_msg.get("usage") if isinstance(raw_msg, Mapping) else None
    raw_usage = event.get("usage")
    if isinstance(msg_usage, Mapping):
        usage: Mapping[str, Any] = msg_usage
        anthropic_shape = True
    elif isinstance(raw_usage, Mapping):
        usage = raw_usage
        anthropic_shape = is_anthropic_nested or (
            "cache_read_input_tokens" in usage or "cache_creation_input_tokens" in usage
        )
    else:
        usage = {}
        anthropic_shape = is_anthropic_nested

    in_raw = int(usage.get("input_tokens", usage.get("prompt_tokens", 0)) or 0)
    cached_tok = int(usage.get("cached_input_tokens", usage.get("cache_read_input_tokens", 0)) or 0)
    cache_write_tok = int(usage.get("cache_creation_input_tokens", 0) or 0)
    out_tok = int(usage.get("output_tokens", usage.get("completion_tokens", 0)) or 0)
    reported_in_tok = (in_raw + cached_tok + cache_write_tok) if anthropic_shape else in_raw

    raw_usd = event.get("cost_usd", usage.get("cost_usd"))
    cost_usd: Decimal | None
    cost_err: str | None = None
    if raw_usd is not None:
        cost_usd = _quantize_money(to_decimal(raw_usd, name="cost_usd"))
    elif not usage:
        cost_usd = None
        cost_err = "stream_turn_missing_usage_and_cost"
    elif pricing is not None:
        cost_usd = pricing.estimate_cost_usd(
            input_tokens=in_raw,
            cached_input_tokens=cached_tok,
            cache_write_input_tokens=cache_write_tok,
            output_tokens=out_tok,
            input_includes_cached=not anthropic_shape,
        )
    elif reported_in_tok == 0 and out_tok == 0:
        cost_usd = Decimal("0")
    else:
        cost_usd = None
        cost_err = "stream_turn_missing_pricing_for_tokens"

    raw_gbp = event.get("cost_gbp", usage.get("cost_gbp"))
    cost_gbp = _quantize_money(to_decimal(raw_gbp, name="cost_gbp")) if raw_gbp is not None else None
    return reported_in_tok, cached_tok, out_tok, cost_usd, cost_gbp, cost_err


def _count_embedded_tool_uses(event: Mapping[str, Any]) -> int:
    msg = event.get("message")
    content = msg.get("content") if isinstance(msg, Mapping) else None
    if not isinstance(content, list):
        return 0
    return sum(1 for block in content if isinstance(block, Mapping) and block.get("type") == "tool_use")


class StreamJsonCliAdapter:
    """Wrap an external stream-json coding CLI with external turn/wall-clock/USD/GBP cutoffs."""

    def __init__(self, config: StreamJsonAdapterConfig) -> None:
        if not config.cli_argv:
            raise ValueError("cli_argv must not be empty.")
        self._cfg = config
        self._ledger = BudgetLedger(config.budget)
        self._seen_messages: dict[str, tuple[int, int, int, Decimal, Decimal | None]] = {}

    def _record_repeated_message(
        self,
        *,
        etype: str,
        msg_id: str,
        in_tok: int,
        cached_tok: int,
        out_tok: int,
        cost_usd: Decimal,
        cost_gbp: Decimal | None,
        embedded_tools: int,
        tw: TranscriptWriter,
    ) -> tuple[bool, Literal["H1", "H2"] | None]:
        prev_in, prev_cached, prev_out, prev_usd, prev_gbp = self._seen_messages[msg_id]
        d_in = max(0, in_tok - prev_in)
        d_cached = max(0, cached_tok - prev_cached)
        d_out = max(0, out_tok - prev_out)
        d_usd = max(Decimal("0"), _quantize_money(cost_usd - prev_usd))
        d_gbp: Decimal | None = None
        if cost_gbp is not None:
            prior_gbp = prev_gbp if prev_gbp is not None else Decimal("0")
            d_gbp = max(Decimal("0"), _quantize_money(cost_gbp - prior_gbp))
        self._seen_messages[msg_id] = (
            max(prev_in, in_tok),
            max(prev_cached, cached_tok),
            max(prev_out, out_tok),
            max(prev_usd, cost_usd),
            cost_gbp if cost_gbp is not None and (prev_gbp is None or cost_gbp > prev_gbp) else prev_gbp,
        )
        if embedded_tools > 0:
            self._ledger.add_tool_calls(embedded_tools)
        self._ledger.reconcile_turn_delta(
            delta_input_tokens=d_in,
            delta_cached_input_tokens=d_cached,
            delta_output_tokens=d_out,
            delta_usd=d_usd,
            delta_gbp=d_gbp,
        )
        turn_now = self._ledger.snapshot().turns
        tw.write_event(
            "model_response",
            turn=turn_now,
            payload={
                "type": etype,
                "message_id": msg_id,
                "duplicate_message_update": True,
                "tool_call_count": embedded_tools,
                "delta_cost_usd": str(d_usd),
            },
        )
        post = self._ledger.check_currency_only()
        if not post.allowed:
            tw.write_event(
                "budget_halt",
                turn=turn_now,
                payload={"phase": "post_call", "cap_exceeded": post.cap_exceeded, "halt_reason": post.halt_reason},
            )
            return True, None
        return False, None

    def _record_stream_turn(
        self,
        etype: str,
        event: Mapping[str, Any],
        *,
        tw: TranscriptWriter,
        t0: float,
    ) -> tuple[bool, Literal["H1", "H2"] | None]:
        raw_msg = event.get("message")
        raw_msg_id = raw_msg.get("id") if isinstance(raw_msg, Mapping) else None
        msg_id = raw_msg_id.strip() if isinstance(raw_msg_id, str) and raw_msg_id.strip() else None

        if msg_id is None or msg_id not in self._seen_messages:
            pre = self._ledger.check_before_call(elapsed_sec=time.monotonic() - t0)
            if not pre.allowed:
                tw.write_event(
                    "budget_halt",
                    turn=self._ledger.snapshot().turns,
                    payload={"phase": "pre_call", "cap_exceeded": pre.cap_exceeded, "halt_reason": pre.halt_reason},
                )
                return True, None

        in_tok, cached_tok, out_tok, cost_usd, cost_gbp, cost_err = _extract_stream_turn_metrics(
            event,
            self._cfg.pricing,
            is_anthropic_nested=(etype == "assistant" and isinstance(raw_msg, Mapping)),
        )
        embedded_tools = _count_embedded_tool_uses(event)
        if cost_err is not None or cost_usd is None:
            self._ledger.mark_cost_unknown(cost_err or "stream_turn_cost_unknown")
            tw.write_event(
                "model_response",
                turn=self._ledger.snapshot().turns,
                payload={
                    "type": etype,
                    "input_tokens": in_tok,
                    "cached_input_tokens": cached_tok,
                    "output_tokens": out_tok,
                    "error": cost_err or "stream_turn_cost_unknown",
                },
            )
            return True, "H2"

        if msg_id is not None and msg_id in self._seen_messages:
            return self._record_repeated_message(
                etype=etype,
                msg_id=msg_id,
                in_tok=in_tok,
                cached_tok=cached_tok,
                out_tok=out_tok,
                cost_usd=cost_usd,
                cost_gbp=cost_gbp,
                embedded_tools=embedded_tools,
                tw=tw,
            )

        if msg_id is not None:
            self._seen_messages[msg_id] = (in_tok, cached_tok, out_tok, cost_usd, cost_gbp)
        post = self._ledger.record_turn(
            cost_usd=cost_usd,
            cost_gbp=cost_gbp,
            input_tokens=in_tok,
            cached_input_tokens=cached_tok,
            output_tokens=out_tok,
            tool_calls=embedded_tools,
        )
        turn_now = self._ledger.snapshot().turns
        tw.write_event(
            "model_response",
            turn=turn_now,
            payload={
                "type": etype,
                "message_id": msg_id,
                "input_tokens": in_tok,
                "cached_input_tokens": cached_tok,
                "output_tokens": out_tok,
                "tool_call_count": embedded_tools,
                "cost_usd": str(cost_usd),
                "cost_gbp": str(cost_gbp) if cost_gbp is not None else None,
            },
        )
        if not post.allowed:
            tw.write_event(
                "budget_halt",
                turn=turn_now,
                payload={"phase": "post_call", "cap_exceeded": post.cap_exceeded, "halt_reason": post.halt_reason},
            )
            return True, None
        return False, None

    def _reconcile_stream_result_cost(
        self,
        event: Mapping[str, Any],
        *,
        tw: TranscriptWriter,
    ) -> tuple[bool, Literal["H1", "H2"] | None]:
        raw_total = event.get("total_cost_usd", event.get("cost_usd"))
        raw_gbp = event.get("total_cost_gbp", event.get("cost_gbp"))
        if raw_total is None and raw_gbp is None:
            return False, None
        snap = self._ledger.snapshot()
        delta_usd = Decimal("0")
        if raw_total is not None:
            reported_usd = _quantize_money(to_decimal(raw_total, name="total_cost_usd"))
            delta_usd = max(Decimal("0"), _quantize_money(reported_usd - snap.cost_usd))
        delta_gbp: Decimal | None = None
        if raw_gbp is not None:
            reported_gbp = _quantize_money(to_decimal(raw_gbp, name="total_cost_gbp"))
            prior_gbp = snap.cost_gbp if snap.cost_gbp is not None else Decimal("0")
            delta_gbp = max(Decimal("0"), _quantize_money(reported_gbp - prior_gbp))
        if delta_usd > Decimal("0") or (delta_gbp is not None and delta_gbp > Decimal("0")):
            # Reconcile cumulative result cost without adding an extra turn.
            self._ledger.reconcile_cumulative_cost(delta_usd=delta_usd, delta_gbp=delta_gbp)
        tw.write_event(
            "model_response",
            turn=snap.turns,
            payload={
                "type": "result",
                "total_cost_usd": str(raw_total) if raw_total is not None else None,
                "total_cost_gbp": str(raw_gbp) if raw_gbp is not None else None,
                "reconciled_delta_usd": str(delta_usd),
            },
        )
        # Do not check max_turns here; finishing on the exact last allowed turn is valid.
        post = self._ledger.check_currency_only()
        if not post.allowed and post.cap_exceeded == "budget":
            tw.write_event(
                "budget_halt",
                turn=snap.turns,
                payload={
                    "phase": "result_reconcile",
                    "cap_exceeded": post.cap_exceeded,
                    "halt_reason": post.halt_reason,
                },
            )
            return True, None
        return False, None

    def _dispatch_stream_event(
        self,
        event: Mapping[str, Any],
        *,
        tw: TranscriptWriter,
        t0: float,
    ) -> tuple[bool, Literal["H1", "H2"] | None]:
        etype = str(event.get("type") or event.get("event") or "").lower()
        outcome: tuple[bool, Literal["H1", "H2"] | None] = (False, None)
        if etype in {"turn_start", "model_request"}:
            pre = self._ledger.check_before_call(elapsed_sec=time.monotonic() - t0)
            if not pre.allowed:
                tw.write_event(
                    "budget_halt",
                    turn=self._ledger.snapshot().turns,
                    payload={"phase": "pre_call", "cap_exceeded": pre.cap_exceeded, "halt_reason": pre.halt_reason},
                )
                outcome = (True, None)
            else:
                tw.write_event("model_request", turn=self._ledger.snapshot().turns + 1, payload=event)
        elif etype in {"assistant", "turn", "turn.completed", "model_response"}:
            outcome = self._record_stream_turn(etype, event, tw=tw, t0=t0)
        elif etype == "result":
            outcome = self._reconcile_stream_result_cost(event, tw=tw)
        elif etype in {"tool_call", "tool_use"}:
            self._ledger.add_tool_calls(1)
            tw.write_event("tool_call", turn=self._ledger.snapshot().turns, payload=event)
        elif etype in {"tool_result", "egress_blocked"}:
            ev_kind: TranscriptEventType = "tool_result" if etype == "tool_result" else "egress_blocked"
            tw.write_event(ev_kind, turn=self._ledger.snapshot().turns, payload=event)
        elif etype == "error":
            tw.write_event("model_response", turn=self._ledger.snapshot().turns, payload=event)
            outcome = (True, ("H1" if event.get("infra_error") == "H1" else "H2"))
        return outcome

    def _process_stream_line(
        self,
        raw_line: str,
        *,
        tw: TranscriptWriter,
        t0: float,
    ) -> tuple[bool, Literal["H1", "H2"] | None]:
        """Process one stdout line from the wrapped CLI; returns `(should_terminate, infra_error)`."""
        stripped = raw_line.strip()
        if not stripped:
            return False, None
        try:
            event = json.loads(stripped)
        except json.JSONDecodeError:
            tw.write_event("model_response", turn=self._ledger.snapshot().turns, payload={"raw_line": stripped[:1000]})
            return False, None
        if not isinstance(event, dict):
            return False, None
        return self._dispatch_stream_event(event, tw=tw, t0=t0)

    def _drain_ready_lines(
        self,
        partial_out: bytearray,
        *,
        tw: TranscriptWriter,
        t0: float,
    ) -> tuple[bool, Literal["H1", "H2"] | None]:
        infra_error: Literal["H1", "H2"] | None = None
        while b"\n" in partial_out:
            nl = partial_out.index(b"\n")
            line = bytes(partial_out[:nl]).decode("utf-8", errors="replace")
            del partial_out[: nl + 1]
            should_stop, line_err = self._process_stream_line(line, tw=tw, t0=t0)
            if line_err is not None:
                infra_error = line_err
            if should_stop:
                return True, infra_error
        return False, infra_error

    def _poll_selector_once(
        self,
        sel: selectors.BaseSelector,
        partial_out: bytearray,
        *,
        tw: TranscriptWriter,
        t0: float,
    ) -> tuple[bool, Literal["H1", "H2"] | None]:
        infra_error: Literal["H1", "H2"] | None = None
        for key, _ in sel.select(timeout=0.05):
            try:
                chunk = os.read(key.fd, 8192)
            except BlockingIOError:
                continue
            except OSError:
                sel.unregister(key.fd)
                continue
            if not chunk:
                sel.unregister(key.fd)
                continue
            if key.data != "stdout":
                continue
            partial_out.extend(chunk)
            should_stop, batch_err = self._drain_ready_lines(partial_out, tw=tw, t0=t0)
            if batch_err is not None:
                infra_error = batch_err
            if should_stop:
                return True, infra_error
        return False, infra_error

    def _check_stream_interrupt(
        self,
        *,
        tw: TranscriptWriter,
        t0: float,
        sigterm_received: threading.Event,
    ) -> bool:
        if sigterm_received.is_set():
            self._ledger.mark_signal_halt("sigterm_received")
            tw.write_event(
                "budget_halt",
                turn=self._ledger.snapshot().turns,
                payload={"phase": "signal", "cap_exceeded": "timeout", "halt_reason": "sigterm_received"},
            )
            return True
        timeout_lim = self._cfg.budget.wall_clock_timeout_sec
        elapsed = time.monotonic() - t0
        if timeout_lim is not None and elapsed >= timeout_lim:
            dec = self._ledger.check_before_call(elapsed_sec=elapsed)
            tw.write_event(
                "budget_halt",
                turn=self._ledger.snapshot().turns,
                payload={"phase": "wall_clock", "cap_exceeded": dec.cap_exceeded, "halt_reason": dec.halt_reason},
            )
            return True
        return False

    def _drain_after_leader_exit(
        self,
        sel: selectors.BaseSelector,
        partial_out: bytearray,
        *,
        tw: TranscriptWriter,
        t0: float,
    ) -> tuple[bool, Literal["H1", "H2"] | None]:
        terminated = False
        infra_error: Literal["H1", "H2"] | None = None
        drain_deadline = time.monotonic() + 0.2
        while sel.get_map() and time.monotonic() < drain_deadline:
            should_stop, step_err = self._poll_selector_once(sel, partial_out, tw=tw, t0=t0)
            if step_err is not None:
                infra_error = step_err
            if should_stop:
                terminated = True
                break
        return terminated, infra_error

    def _stream_subprocess(
        self,
        proc: subprocess.Popen[bytes],
        *,
        tw: TranscriptWriter,
        t0: float,
        sigterm_received: threading.Event,
    ) -> tuple[bool, Literal["H1", "H2"] | None]:
        assert proc.stdout is not None
        assert proc.stderr is not None
        sel = selectors.DefaultSelector()
        for stream, tag in ((proc.stdout, "stdout"), (proc.stderr, "stderr")):
            fd = stream.fileno()
            os.set_blocking(fd, False)
            sel.register(fd, selectors.EVENT_READ, tag)

        partial_out = bytearray()
        terminated_by_adapter = False
        infra_error: Literal["H1", "H2"] | None = None
        try:
            while True:
                if self._check_stream_interrupt(tw=tw, t0=t0, sigterm_received=sigterm_received):
                    terminated_by_adapter = True
                    _terminate_cli_group(proc)
                    break

                # Check leader exit on every pass so background children holding stdout open cannot hang into timeout.
                if proc.poll() is not None:
                    stop_now, drain_err = self._drain_after_leader_exit(sel, partial_out, tw=tw, t0=t0)
                    terminated_by_adapter = stop_now
                    infra_error = drain_err if drain_err is not None else infra_error
                    break

                if not sel.get_map():
                    time.sleep(0.02)
                    continue

                should_stop, step_err = self._poll_selector_once(sel, partial_out, tw=tw, t0=t0)
                if step_err is not None:
                    infra_error = step_err
                if should_stop:
                    terminated_by_adapter = True
                    _terminate_cli_group(proc)
                    break

            if partial_out and not terminated_by_adapter:
                line = bytes(partial_out).decode("utf-8", errors="replace")
                _stop, line_err = self._process_stream_line(line, tw=tw, t0=t0)
                if line_err is not None:
                    infra_error = line_err
        finally:
            _terminate_cli_group(proc)
            sel.close()
            with contextlib.suppress(OSError):
                proc.stdout.close()
            with contextlib.suppress(OSError):
                proc.stderr.close()

        return terminated_by_adapter, infra_error

    def run(self) -> AdapterRunResult:
        """Execute wrapped CLI, enforce turn/USD/GBP/timeout cutoffs, and write transcript + usage receipt."""
        t0 = time.monotonic()
        infra_error: Literal["H1", "H2"] | None = None
        child_env = dict(os.environ if self._cfg.env is None else self._cfg.env)
        sigterm_received = threading.Event()
        prev_sigterm = None
        install_sigterm = hasattr(signal, "SIGTERM") and threading.current_thread() is threading.main_thread()
        if install_sigterm:

            def _on_sigterm(_signum: int, _frame: FrameType | None) -> None:
                sigterm_received.set()

            prev_sigterm = signal.signal(signal.SIGTERM, _on_sigterm)

        try:
            with TranscriptWriter(self._cfg.transcript_path) as tw:
                tw.write_event(
                    "session_start",
                    turn=0,
                    payload={"adapter": "stream-json-cli", "cli_argv": list(self._cfg.cli_argv)},
                )
                pre = self._ledger.check_before_call(elapsed_sec=0.0)
                if not pre.allowed:
                    tw.write_event(
                        "budget_halt",
                        turn=0,
                        payload={
                            "phase": "pre_launch",
                            "cap_exceeded": pre.cap_exceeded,
                            "halt_reason": pre.halt_reason,
                        },
                    )
                else:
                    try:
                        proc = subprocess.Popen(
                            list(self._cfg.cli_argv),
                            cwd=self._cfg.workspace,
                            env=child_env,
                            stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE,
                            start_new_session=True,
                        )
                    except OSError as exc:
                        infra_error = "H2"
                        tw.write_event("model_response", turn=0, payload={"launch_error": str(exc)})
                    else:
                        terminated_by_adapter, stream_err = self._stream_subprocess(
                            proc,
                            tw=tw,
                            t0=t0,
                            sigterm_received=sigterm_received,
                        )
                        if stream_err is not None:
                            infra_error = stream_err
                        elif not terminated_by_adapter and proc.returncode not in (0, None):
                            infra_error = "H2"

                snap = self._ledger.snapshot()
                tw.write_event(
                    "session_end",
                    turn=snap.turns,
                    payload={
                        "turns": snap.turns,
                        "tool_calls": snap.tool_calls,
                        "cost_known": snap.cost_known,
                        "cost_usd": str(snap.cost_usd) if snap.cost_known else None,
                        "cost_gbp": str(snap.cost_gbp) if snap.cost_gbp is not None else None,
                        "cap_exceeded": snap.cap_exceeded,
                        "halt_reason": snap.halt_reason,
                        "infra_error": infra_error,
                    },
                )
                transcript_path, transcript_sha256 = tw.finalize()
        finally:
            if install_sigterm and prev_sigterm is not None:
                signal.signal(signal.SIGTERM, prev_sigterm)

        receipt_path = _write_usage_receipt(
            self._cfg.usage_path,
            snap=snap,
            transcript_path=transcript_path,
            transcript_sha256=transcript_sha256,
            infra_error=infra_error,
        )
        return AdapterRunResult(
            ok=infra_error is None and snap.cap_exceeded is None,
            turns=snap.turns,
            tool_calls=snap.tool_calls,
            input_tokens=snap.input_tokens,
            cached_input_tokens=snap.cached_input_tokens,
            output_tokens=snap.output_tokens,
            cost_usd=snap.cost_usd,
            cost_gbp=snap.cost_gbp,
            transcript_path=transcript_path,
            transcript_sha256=transcript_sha256,
            cap_exceeded=snap.cap_exceeded,
            halt_reason=snap.halt_reason,
            infra_error=infra_error,
            receipt_path=receipt_path,
        )


def _budget_from_env_and_args(args: argparse.Namespace) -> BudgetLimits:
    max_turns = args.max_turns if args.max_turns is not None else int(os.environ.get("PROOFRIG_MAX_TURNS", "60"))
    raw_run_usd = (
        args.max_cost_usd
        or os.environ.get("PROOFRIG_REMAINING_USD")
        or os.environ.get("PROOFRIG_MAX_COST_USD")
        or "2.50"
    )
    raw_tot_usd = args.max_total_cost_usd or os.environ.get("PROOFRIG_REMAINING_TOTAL_COST_USD")
    raw_tot_gbp = args.max_total_cost_gbp or os.environ.get("PROOFRIG_REMAINING_GBP")
    raw_fx = args.fx_usd_to_gbp or os.environ.get("PROOFRIG_FX_USD_TO_GBP")
    raw_timeout = (
        args.timeout_seconds if args.timeout_seconds is not None else os.environ.get("PROOFRIG_TIMEOUT_SECONDS")
    )
    return BudgetLimits(
        max_turns=int(max_turns),
        max_cost_usd=to_decimal(raw_run_usd, name="max_cost_usd"),
        max_total_cost_usd=to_decimal(raw_tot_usd, name="max_total_cost_usd") if raw_tot_usd else None,
        max_total_cost_gbp=to_decimal(raw_tot_gbp, name="max_total_cost_gbp") if raw_tot_gbp else None,
        fx_usd_to_gbp=to_decimal(raw_fx, name="fx_usd_to_gbp") if raw_fx else None,
        wall_clock_timeout_sec=float(raw_timeout) if raw_timeout else None,
    )


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python3 -m engine.agent_adapters")
    sub = parser.add_subparsers(dest="mode", required=True)

    for name in ("minimal", "stream-json"):
        p = sub.add_parser(name)
        p.add_argument("--workspace", type=Path, default=None)
        p.add_argument("--usage-file", type=Path, default=None)
        p.add_argument("--transcript-file", type=Path, default=None)
        p.add_argument("--max-turns", type=int, default=None)
        p.add_argument("--max-cost-usd", default=None)
        p.add_argument("--max-total-cost-usd", default=None)
        p.add_argument("--max-total-cost-gbp", default=None)
        p.add_argument("--fx-usd-to-gbp", default=None)
        p.add_argument("--timeout-seconds", type=float, default=None)
        p.add_argument("--input-price-usd", default="3.00")
        p.add_argument("--cached-input-price-usd", default="0.30")
        p.add_argument("--cache-write-input-price-usd", default=None)
        p.add_argument("--output-price-usd", default="15.00")
        if name == "minimal":
            p.add_argument("--provider", choices=("anthropic", "openai", "openai-responses", "gemini"), required=True)
            p.add_argument("--api-url", required=True)
            p.add_argument("--model", required=True)
            p.add_argument("--api-key-env", default=None)
            p.add_argument("--contract-file", type=Path, default=None)
            p.add_argument("--reasoning-effort", default=None)
            p.add_argument("--max-output-tokens", type=int, default=4096)
            p.add_argument("--disable-shell-tool", action="store_true")
        else:
            p.add_argument("cli_cmd", nargs=argparse.REMAINDER)
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for `python3 -m engine.agent_adapters`."""
    args = _build_cli_parser().parse_args(argv)
    workspace = args.workspace or Path(os.environ.get("PROOFRIG_WORKSPACE", ".")).resolve()
    usage_path = args.usage_file or (
        Path(os.environ["PROOFRIG_USAGE_FILE"]) if os.environ.get("PROOFRIG_USAGE_FILE") else None
    )
    transcript_path = args.transcript_file or (
        Path(os.environ["PROOFRIG_TRANSCRIPT_FILE"])
        if os.environ.get("PROOFRIG_TRANSCRIPT_FILE")
        else (usage_path.parent / "transcript.jsonl" if usage_path is not None else workspace / ".transcript.jsonl")
    )
    budget = _budget_from_env_and_args(args)
    pricing = ModelPricing(
        input_per_million_usd=to_decimal(args.input_price_usd, name="input_price_usd"),
        cached_input_per_million_usd=to_decimal(args.cached_input_price_usd, name="cached_input_price_usd"),
        cache_write_input_per_million_usd=(
            to_decimal(args.cache_write_input_price_usd, name="cache_write_input_price_usd")
            if args.cache_write_input_price_usd is not None
            else None
        ),
        output_per_million_usd=to_decimal(args.output_price_usd, name="output_price_usd"),
    )

    if args.mode == "minimal":
        api_key = os.environ.get(args.api_key_env, "") if args.api_key_env else ""
        contract_path = args.contract_file or (
            Path(os.environ["PROOFRIG_CONTRACT_FILE"]) if os.environ.get("PROOFRIG_CONTRACT_FILE") else None
        )
        cfg = MinimalAgentConfig(
            provider=cast(ProviderKind, args.provider),
            api_url=args.api_url,
            model=args.model,
            api_key=api_key,
            workspace=workspace,
            contract_path=contract_path,
            usage_path=usage_path,
            transcript_path=transcript_path,
            budget=budget,
            pricing=pricing,
            reasoning_effort=args.reasoning_effort,
            allow_shell_tool=not bool(args.disable_shell_tool),
            max_output_tokens=int(args.max_output_tokens),
        )
        res = MinimalCodingAgent(cfg).run()
        return 0 if res.infra_error is None else 1

    cli_cmd = list(args.cli_cmd)
    if cli_cmd and cli_cmd[0] == "--":
        cli_cmd = cli_cmd[1:]
    if not cli_cmd:
        sys.stderr.write("Error: stream-json mode requires a wrapped command after '--'.\n")
        return 2
    stream_cfg = StreamJsonAdapterConfig(
        cli_argv=tuple(cli_cmd),
        workspace=workspace,
        usage_path=usage_path,
        transcript_path=transcript_path,
        budget=budget,
        pricing=pricing,
    )
    res = StreamJsonCliAdapter(stream_cfg).run()
    return 0 if res.infra_error is None else 1


__all__ = [
    "TRANSCRIPT_EVENT_TYPES",
    "AdapterRunResult",
    "BudgetDecision",
    "BudgetLedger",
    "BudgetLimits",
    "BudgetSnapshot",
    "CapKind",
    "MinimalAgentConfig",
    "MinimalCodingAgent",
    "ModelPricing",
    "ModelTurnResponse",
    "ProviderKind",
    "StreamJsonAdapterConfig",
    "StreamJsonCliAdapter",
    "ToolCallSpec",
    "TranscriptEventType",
    "TranscriptWriter",
    "main",
    "to_decimal",
    "validate_transcript_jsonl",
]


if __name__ == "__main__":
    raise SystemExit(main())
