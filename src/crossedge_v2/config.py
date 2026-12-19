"""Validated recorder configuration.

No tunable is hardcoded in the recorder: endpoints, thresholds, paths, and
reconnect behavior come from ``config/v2/recorder.json`` and are validated
strictly. Missing holdout configuration is a startup error (fail closed).
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .holdout import HoldoutConfigError, HoldoutGuard


class ConfigError(ValueError):
    """Invalid, incomplete, or unsafe recorder configuration."""


@dataclass(frozen=True)
class ClockConfig:
    ntp_servers: tuple[str, ...]
    ntp_port: int
    timeout_seconds: float
    interval_seconds: float
    offset_warning_ms: float


@dataclass(frozen=True)
class FeedConfig:
    stall_seconds: float
    reconnect_base_seconds: float
    reconnect_max_seconds: float
    heartbeat_seconds: float
    discovery_interval_seconds: float
    coverage_interval_seconds: float


@dataclass(frozen=True)
class EndpointConfig:
    binance_ws: str
    coinbase_ws: str
    polymarket_clob_ws: str
    gamma_events_url: str
    chainlink_mode: str
    chainlink_live_enabled: bool


@dataclass(frozen=True)
class StoragePaths:
    data_root: Path
    raw: Path
    parquet: Path
    sqlite: Path
    reports: Path

    @property
    def archives(self) -> Path:
        return self.raw / "archives"


@dataclass(frozen=True)
class RecorderConfig:
    schema_version: int
    config_version: str
    data_root: Path
    holdout_path: Path
    parquet_flush_seconds: float
    parquet_batch_size: int
    clock: ClockConfig
    feed: FeedConfig
    endpoints: EndpointConfig
    holdout: HoldoutGuard


def storage_paths(data_root: str | Path) -> StoragePaths:
    root = Path(data_root).resolve()
    return StoragePaths(
        data_root=root,
        raw=root / "raw",
        parquet=root / "parquet",
        sqlite=root / "crossedge_v2.sqlite",
        reports=root / "reports",
    )


def _expect_object(value: Any, name: str, required: set[str],
                   optional: set[str] | None = None) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ConfigError(f"{name} must be a JSON object")
    keys = set(value)
    optional = optional or set()
    missing = required - keys
    extra = keys - (required | optional)
    if missing:
        raise ConfigError(f"{name} missing required field(s): "
                          f"{', '.join(sorted(missing))}")
    if extra:
        raise ConfigError(f"{name} has unknown field(s): "
                          f"{', '.join(sorted(extra))}")
    return value


def _positive_number(value: Any, name: str, *, allow_zero: bool = False) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"{name} must be a number")
    number = float(value)
    if not math.isfinite(number):
        raise ConfigError(f"{name} must be finite")
    if allow_zero:
        if number < 0:
            raise ConfigError(f"{name} must be >= 0")
    elif number <= 0:
        raise ConfigError(f"{name} must be > 0")
    return number


def _positive_int(value: Any, name: str, *, minimum: int = 1) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ConfigError(f"{name} must be an integer >= {minimum}")
    return value


def _nonempty_string(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{name} must be a non-empty string")
    return value.strip()


def _ws_url(value: Any, name: str) -> str:
    url = _nonempty_string(value, name)
    if not url.startswith(("ws://", "wss://")):
        raise ConfigError(f"{name} must be a public WebSocket URL (ws:// or wss://)")
    return url


def _http_url(value: Any, name: str) -> str:
    url = _nonempty_string(value, name)
    if not url.startswith(("https://", "http://")):
        raise ConfigError(f"{name} must be an HTTP(S) URL")
    return url


def load_config(path: str | Path, *, base_dir: str | Path | None = None) -> RecorderConfig:
    config_path = Path(path)
    if not config_path.exists():
        raise ConfigError(f"config file is missing: {config_path}")
    try:
        raw = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ConfigError(f"malformed config {config_path}: {exc}") from exc
    root = _expect_object(raw, "config", {
        "schema_version", "config_version", "holdout_path", "storage",
        "clock", "feed", "endpoints",
    })
    if isinstance(root["schema_version"], bool) or root["schema_version"] != 1:
        raise ConfigError("schema_version must be 1")
    config_version = _nonempty_string(root["config_version"], "config_version")
    base = Path(base_dir).resolve() if base_dir is not None else Path.cwd().resolve()

    def resolve_path(value: Any, name: str) -> Path:
        text = _nonempty_string(value, name)
        p = Path(text).expanduser()
        return (p if p.is_absolute() else base / p).resolve()

    holdout_path = resolve_path(root["holdout_path"], "holdout_path")

    storage = _expect_object(root["storage"], "storage", {
        "data_root", "parquet_flush_seconds", "parquet_batch_size",
    })
    data_root = resolve_path(storage["data_root"], "storage.data_root")
    parquet_flush_seconds = _positive_number(
        storage["parquet_flush_seconds"], "storage.parquet_flush_seconds")
    parquet_batch_size = _positive_int(
        storage["parquet_batch_size"], "storage.parquet_batch_size")

    clock = _expect_object(root["clock"], "clock", {
        "ntp_servers", "timeout_seconds", "interval_seconds",
        "offset_warning_ms",
    }, {"ntp_port"})
    servers_raw = clock["ntp_servers"]
    if not isinstance(servers_raw, list) or not servers_raw:
        raise ConfigError("clock.ntp_servers must be a non-empty list")
    servers = tuple(_nonempty_string(s, "clock.ntp_servers[]") for s in servers_raw)
    ntp_port = _positive_int(clock.get("ntp_port", 123), "clock.ntp_port")
    if ntp_port > 65535:
        raise ConfigError("clock.ntp_port must be <= 65535")
    clock_cfg = ClockConfig(
        ntp_servers=servers,
        ntp_port=ntp_port,
        timeout_seconds=_positive_number(clock["timeout_seconds"], "clock.timeout_seconds"),
        interval_seconds=_positive_number(clock["interval_seconds"], "clock.interval_seconds"),
        offset_warning_ms=_positive_number(
            clock["offset_warning_ms"], "clock.offset_warning_ms"),
    )

    feed = _expect_object(root["feed"], "feed", {
        "stall_seconds", "reconnect_base_seconds", "reconnect_max_seconds",
        "heartbeat_seconds", "discovery_interval_seconds",
    }, {"coverage_interval_seconds"})
    reconnect_base = _positive_number(
        feed["reconnect_base_seconds"], "feed.reconnect_base_seconds")
    reconnect_max = _positive_number(
        feed["reconnect_max_seconds"], "feed.reconnect_max_seconds")
    if reconnect_base > reconnect_max:
        raise ConfigError("feed.reconnect_base_seconds must be <= reconnect_max_seconds")
    feed_cfg = FeedConfig(
        stall_seconds=_positive_number(feed["stall_seconds"], "feed.stall_seconds"),
        reconnect_base_seconds=reconnect_base,
        reconnect_max_seconds=reconnect_max,
        heartbeat_seconds=_positive_number(feed["heartbeat_seconds"], "feed.heartbeat_seconds"),
        discovery_interval_seconds=_positive_number(
            feed["discovery_interval_seconds"], "feed.discovery_interval_seconds"),
        coverage_interval_seconds=_positive_number(
            feed.get("coverage_interval_seconds", 86400.0),
            "feed.coverage_interval_seconds"),
    )

    endpoints = _expect_object(root["endpoints"], "endpoints", {
        "binance_ws", "coinbase_ws", "polymarket_clob_ws", "gamma_events_url",
        "chainlink_mode", "chainlink_live_enabled",
    })
    chainlink_mode = _nonempty_string(endpoints["chainlink_mode"], "endpoints.chainlink_mode")
    if chainlink_mode != "historical_replay_only_live_unavailable":
        raise ConfigError(
            "endpoints.chainlink_mode must be "
            "'historical_replay_only_live_unavailable' under public-only rules")
    if endpoints["chainlink_live_enabled"] is not False:
        raise ConfigError(
            "endpoints.chainlink_live_enabled must be false: public-only live "
            "Chainlink streaming is unavailable and must not be substituted")
    endpoint_cfg = EndpointConfig(
        binance_ws=_ws_url(endpoints["binance_ws"], "endpoints.binance_ws"),
        coinbase_ws=_ws_url(endpoints["coinbase_ws"], "endpoints.coinbase_ws"),
        polymarket_clob_ws=_ws_url(
            endpoints["polymarket_clob_ws"], "endpoints.polymarket_clob_ws"),
        gamma_events_url=_http_url(endpoints["gamma_events_url"],
                                   "endpoints.gamma_events_url"),
        chainlink_mode=chainlink_mode,
        chainlink_live_enabled=False,
    )
    try:
        guard = HoldoutGuard.load(holdout_path)
    except HoldoutConfigError as exc:
        raise ConfigError(f"holdout configuration error: {exc}") from exc
    return RecorderConfig(
        schema_version=1,
        config_version=config_version,
        data_root=data_root,
        holdout_path=holdout_path,
        parquet_flush_seconds=parquet_flush_seconds,
        parquet_batch_size=parquet_batch_size,
        clock=clock_cfg,
        feed=feed_cfg,
        endpoints=endpoint_cfg,
        holdout=guard,
    )
