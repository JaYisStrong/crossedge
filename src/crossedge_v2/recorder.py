"""Continuous public-data recorder for CrossEdge v2.0 (Phase 1, paper-only).

Runs unauthenticated public Binance, Coinbase, and Polymarket CLOB WebSocket
subscriptions plus periodic Gamma discovery and public NTP clock checks. Every
delivery is archived raw-first by :class:`EventIngestor` before validation.
Validated events go to Parquet; metadata, gaps, rejections, clock offsets,
run records, and heartbeats go to SQLite. Daily coverage reports are written
under the configured data root.

Live Chainlink/TWAP streaming is explicitly unavailable under public-only
rules and is never substituted with another source. This module contains no
order placement, signing, wallet, or credential handling.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
import signal
import sys
import uuid
from datetime import timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import httpx

from . import __version__
from .clock import ClockMonitor, query_ntp
from .config import ConfigError, RecorderConfig, StoragePaths, load_config, storage_paths
from .coverage import write_daily_coverage_report
from .discovery import (
    MarketCandidate,
    discover_active_markets,
    market_record,
)
from .feeds import FeedClient
from .ingest import EventIngestor
from .storage import ParquetEventStore, RawArchive, SQLiteStore
from .timeutil import format_utc, now_utc, parse_utc

SOURCES = ("binance", "coinbase", "polymarket")
COINBASE_SUBSCRIBE = {
    "type": "subscribe",
    "product_ids": ["BTC-USD"],
    "channels": ["ticker"],
}


def default_discover(config: RecorderConfig, now: Any) -> list[MarketCandidate]:
    """Discover active BTC 5-minute markets from the public Gamma API."""
    with httpx.Client(timeout=10.0, follow_redirects=True) as client:
        return discover_active_markets(
            client, config.endpoints.gamma_events_url, now=now,
            lookback=1, lookahead=2)


def _default_feed_factory(**kwargs: Any) -> FeedClient:
    return FeedClient(**kwargs)


def _write_json_atomic(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.parent / f".{path.name}.{uuid.uuid4().hex}.tmp"
    text = json.dumps(payload, indent=2, sort_keys=True, allow_nan=False) + "\n"
    try:
        temp.write_text(text, encoding="utf-8")
        os.replace(temp, path)
    except Exception:
        try:
            temp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


class Recorder:
    """Async recorder orchestration with injectable clock/feeds/discovery."""

    def __init__(
        self,
        config: RecorderConfig,
        *,
        paths: StoragePaths | None = None,
        clock: Callable[[], Any] = now_utc,
        discover: Callable[[RecorderConfig, Any], list[MarketCandidate]] = default_discover,
        feed_factory: Callable[..., Any] = _default_feed_factory,
        ntp_query: Callable[..., tuple[float, float]] = query_ntp,
    ):
        if not isinstance(config, RecorderConfig):
            raise TypeError("config must be a RecorderConfig")
        if not callable(clock) or not callable(discover) or not callable(feed_factory) \
                or not callable(ntp_query):
            raise TypeError("clock, discover, feed_factory, and ntp_query must be callable")
        self.config = config
        self.paths = paths if paths is not None else storage_paths(config.data_root)
        self.clock = clock
        self.discover = discover
        self.feed_factory = feed_factory
        self.ntp_query = ntp_query
        self._stop_event: asyncio.Event | None = None
        self._raw: RawArchive | None = None
        self._parquet: ParquetEventStore | None = None
        self._sqlite: SQLiteStore | None = None
        self._ingestor: EventIngestor | None = None
        self._clock_monitor: ClockMonitor | None = None
        self._feed_tasks: dict[str, asyncio.Task[Any]] = {}
        self._feed_clients: dict[str, Any] = {}
        self._all_feed_clients: list[tuple[str, Any]] = []
        self._aux_tasks: list[asyncio.Task[Any]] = []
        self._polymarket_assets: set[str] = set()
        self._gaps_total = 0
        self._gaps_by_source: dict[str, int] = {}
        self._discovery_calls = 0
        self._run_id = ""
        self._started_at: Any = None

    # ------------------------------------------------------------------ setup
    def _open_resources(self) -> None:
        cfg = self.config
        self._raw = RawArchive(self.paths.raw, cfg.holdout)
        self._parquet = ParquetEventStore(
            self.paths.parquet, cfg.holdout, batch_size=cfg.parquet_batch_size)
        self._sqlite = SQLiteStore(self.paths.sqlite, cfg.holdout, initialize=True)
        self._ingestor = EventIngestor(
            self._raw, self._parquet, self._sqlite, clock=self.clock)
        self._clock_monitor = ClockMonitor(
            self._sqlite,
            cfg.clock.ntp_servers,
            port=cfg.clock.ntp_port,
            timeout_seconds=cfg.clock.timeout_seconds,
            threshold_ms=cfg.clock.offset_warning_ms,
            interval_seconds=cfg.clock.interval_seconds,
            query=self.ntp_query,
            clock=self.clock,
        )

    def _close_resources(self) -> None:
        if self._raw is not None:
            self._raw.close()
        if self._sqlite is not None:
            self._sqlite.close()

    # ---------------------------------------------------------------- helpers
    def _record_gap(self, source: str, kind: str, detail: str, received: Any) -> None:
        if self._sqlite is None:
            return
        timestamp = parse_utc(received, field="received_timestamp")
        self._sqlite.record_gap(source, kind, detail, timestamp)
        self._gaps_total += 1
        self._gaps_by_source[source] = self._gaps_by_source.get(source, 0) + 1

    async def _wait(self, seconds: float) -> bool:
        """Wait up to ``seconds`` or until stop; return True if stopping."""
        assert self._stop_event is not None
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)
            return True
        except asyncio.TimeoutError:
            return self._stop_event.is_set()

    def _make_message_handler(self, source: str) -> Callable[..., Any]:
        async def on_message(payload: Any, received: Any,
                             flags: tuple[str, ...]) -> None:
            assert self._ingestor is not None
            self._ingestor.ingest(
                source, payload, received, gap_flags=flags)

        return on_message

    def _make_gap_handler(self, source: str) -> Callable[..., Any]:
        async def on_gap(kind: str, detail: str, received: Any) -> None:
            try:
                self._record_gap(source, kind, detail, received)
            except Exception:
                # Gap logging must never crash the feed reconnect loop.
                return None

        return on_gap

    def _feed_url_and_subscribe(self, source: str) -> tuple[str, Any]:
        if source == "binance":
            return self.config.endpoints.binance_ws, None
        if source == "coinbase":
            return self.config.endpoints.coinbase_ws, [dict(COINBASE_SUBSCRIBE)]
        if source == "polymarket":
            assets = sorted(self._polymarket_assets)
            frame = {"assets_ids": assets, "type": "market"}
            return self.config.endpoints.polymarket_clob_ws, [frame]
        raise ValueError(f"unknown recorder feed source {source!r}")

    # ------------------------------------------------------------------ feeds
    def _start_named_feed(self, source: str) -> None:
        assert self._stop_event is not None
        url, subscribe = self._feed_url_and_subscribe(source)
        cfg = self.config.feed
        client = self.feed_factory(
            name=source,
            url=url,
            on_message=self._make_message_handler(source),
            on_gap=self._make_gap_handler(source),
            subscribe=subscribe,
            stall_seconds=cfg.stall_seconds,
            reconnect_base_seconds=cfg.reconnect_base_seconds,
            reconnect_max_seconds=cfg.reconnect_max_seconds,
            clock=self.clock,
        )
        task = asyncio.create_task(
            client.run(self._stop_event), name=f"feed-{source}")
        self._feed_clients[source] = client
        self._all_feed_clients.append((source, client))
        self._feed_tasks[source] = task
        task.add_done_callback(
            lambda finished, src=source: self._on_feed_done(src, finished))

    def _on_feed_done(self, source: str, task: asyncio.Task[Any]) -> None:
        if task.cancelled():
            return
        if self._stop_event is not None and self._stop_event.is_set():
            return
        try:
            exc = task.exception()
        except asyncio.CancelledError:
            return
        if exc is not None:
            try:
                self._record_gap(
                    source, "feed_task_error",
                    f"{type(exc).__name__}: {exc}", self.clock())
            except Exception:
                pass

    def _start_initial_feeds(self) -> None:
        self._start_named_feed("binance")
        self._start_named_feed("coinbase")
        if self._polymarket_assets:
            self._start_named_feed("polymarket")

    async def _restart_clob_feed(self) -> None:
        old_task = self._feed_tasks.pop("polymarket", None)
        self._feed_clients.pop("polymarket", None)
        if old_task is not None:
            old_task.cancel()
            try:
                await old_task
            except (asyncio.CancelledError, Exception):
                pass
        if self._polymarket_assets and self._stop_event is not None \
                and not self._stop_event.is_set():
            self._start_named_feed("polymarket")

    # -------------------------------------------------------------- discovery
    def _discover_sync(self) -> set[str] | None:
        assert self._raw is not None and self._sqlite is not None
        self._discovery_calls += 1
        now = parse_utc(self.clock(), field="now")
        try:
            candidates = self.discover(self.config, now)
        except PermissionError:
            raise
        except Exception as exc:
            try:
                self._record_gap(
                    "polymarket", "discovery_error",
                    f"{type(exc).__name__}: {exc}", parse_utc(self.clock()))
            except Exception:
                pass
            return None
        if not isinstance(candidates, (list, tuple)):
            self._record_gap(
                "polymarket", "discovery_error",
                f"discovery returned invalid type {type(candidates).__name__}",
                parse_utc(self.clock()))
            return None
        assets: set[str] = set()
        for candidate in candidates:
            if not isinstance(candidate, MarketCandidate):
                self._record_gap(
                    "polymarket", "discovery_candidate_invalid",
                    f"unexpected candidate type {type(candidate).__name__}",
                    parse_utc(self.clock()))
                continue
            received = parse_utc(self.clock(), field="received_timestamp")
            try:
                # Preserve the Gamma event payload before any SQLite metadata
                # transformation; raw-first applies to discovery too.
                self._raw.write(
                    "polymarket", "gamma_event", candidate.raw_event,
                    received, received)
                if candidate.condition_id:
                    self._sqlite.upsert_market(
                        market_record(candidate, received))
            except PermissionError:
                raise
            except Exception as exc:
                self._record_gap(
                    "polymarket", "discovery_record_error",
                    f"{type(exc).__name__}: {exc}", received)
                continue
            if candidate.is_subscribable(now) and candidate.up_token_id \
                    and candidate.down_token_id:
                assets.add(candidate.up_token_id)
                assets.add(candidate.down_token_id)
        return assets

    async def _refresh_discovery(self, *, initial: bool) -> None:
        try:
            assets = await asyncio.to_thread(self._discover_sync)
        except PermissionError:
            raise
        except Exception as exc:
            try:
                self._record_gap(
                    "polymarket", "discovery_error",
                    f"{type(exc).__name__}: {exc}", self.clock())
            except Exception:
                pass
            return
        if assets is None:
            return
        if initial:
            self._polymarket_assets = assets
            return
        if assets != self._polymarket_assets:
            self._polymarket_assets = assets
            await self._restart_clob_feed()

    # ------------------------------------------------------------ auxiliaries
    async def _heartbeat_loop(self) -> None:
        assert self._sqlite is not None
        while self._stop_event is not None and not self._stop_event.is_set():
            if await self._wait(self.config.feed.heartbeat_seconds):
                break
            self._sqlite.heartbeat(
                self._run_id, self.clock(), SOURCES, status="running")

    async def _flush_loop(self) -> None:
        assert self._parquet is not None
        while self._stop_event is not None and not self._stop_event.is_set():
            if await self._wait(self.config.parquet_flush_seconds):
                break
            # Parquet I/O runs off the event loop so feed deliveries and
            # heartbeats are not blocked by disk/compression latency.
            await asyncio.to_thread(self._parquet.flush)

    async def _discovery_loop(self) -> None:
        while self._stop_event is not None and not self._stop_event.is_set():
            if await self._wait(self.config.feed.discovery_interval_seconds):
                break
            await self._refresh_discovery(initial=False)

    async def _coverage_loop(self) -> None:
        assert self._sqlite is not None and self._parquet is not None
        while self._stop_event is not None and not self._stop_event.is_set():
            if await self._wait(self.config.feed.coverage_interval_seconds):
                break
            now = parse_utc(self.clock(), field="now")
            report_day = (now.date() - timedelta(days=1)).isoformat()
            if not self.config.holdout.allowed(report_day):
                continue
            try:
                await asyncio.to_thread(
                    write_daily_coverage_report,
                    self.paths, self.config.holdout, report_day,
                    sqlite_store=self._sqlite, parquet_store=self._parquet,
                    now=self.clock)
            except Exception as exc:
                try:
                    self._record_gap(
                        "system", "coverage_error",
                        f"{type(exc).__name__}: {exc}", self.clock())
                except Exception:
                    pass

    # --------------------------------------------------------------- summary
    def _frames_summary(self) -> dict[str, dict[str, int]]:
        frames: dict[str, dict[str, int]] = {source: {} for source in SOURCES}
        for source, client in self._all_feed_clients:
            stats = getattr(client, "stats", None)
            if stats is None:
                continue
            if isinstance(stats, dict):
                items = stats.items()
            else:
                try:
                    items = vars(stats).items()
                except TypeError:
                    continue
            bucket = frames.setdefault(source, {})
            for key, value in items:
                if isinstance(value, (int, float)) and not isinstance(value, bool):
                    bucket[key] = bucket.get(key, 0) + value
        return frames

    def _ingest_stats_summary(self) -> dict[str, int]:
        assert self._ingestor is not None
        stats = self._ingestor.stats
        return {
            "accepted_events": stats.accepted_events,
            "duplicates": stats.duplicates,
            "rejections": stats.rejections,
            "ignored": stats.ignored,
        }

    async def _generate_shutdown_coverage(self, stopped_at: Any) -> dict[str, Any]:
        results: dict[str, Any] = {"written": [], "skipped_sealed": []}
        days = {
            self._started_at.astimezone(timezone.utc).date().isoformat(),
            stopped_at.astimezone(timezone.utc).date().isoformat(),
        }
        for day in sorted(days):
            if not self.config.holdout.allowed(day):
                results["skipped_sealed"].append(day)
                continue
            report = await asyncio.to_thread(
                write_daily_coverage_report,
                self.paths, self.config.holdout, day,
                sqlite_store=self._sqlite, parquet_store=self._parquet,
                now=self.clock)
            results["written"].append({
                "date": day,
                "status": report["status"],
                "json": f"reports/coverage_{day}.json",
                "markdown": f"reports/coverage_{day}.md",
            })
        return results

    # --------------------------------------------------------------- lifecycle
    async def run_async(
        self,
        *,
        max_seconds: float | None = None,
        stop_event: asyncio.Event | None = None,
    ) -> dict[str, Any]:
        if max_seconds is not None:
            if isinstance(max_seconds, bool) or not isinstance(max_seconds, (int, float)) \
                    or not math.isfinite(float(max_seconds)) or max_seconds <= 0:
                raise ValueError("max_seconds must be a positive finite number")
        if stop_event is not None and not isinstance(stop_event, asyncio.Event):
            raise TypeError("stop_event must be an asyncio.Event")
        self._stop_event = stop_event or asyncio.Event()
        self._feed_tasks = {}
        self._feed_clients = {}
        self._all_feed_clients = []
        self._aux_tasks = []
        self._polymarket_assets = set()
        self._gaps_total = 0
        self._gaps_by_source = {}
        self._discovery_calls = 0

        loop = asyncio.get_running_loop()
        installed_signals: list[int] = []
        if max_seconds is None and stop_event is None:
            for sig in (signal.SIGINT, signal.SIGTERM):
                try:
                    loop.add_signal_handler(sig, self._stop_event.set)
                    installed_signals.append(sig)
                except (NotImplementedError, RuntimeError, ValueError):
                    pass

        error: BaseException | None = None
        self._open_resources()
        self._started_at = parse_utc(self.clock(), field="started_at")
        self._run_id = (
            f"run-{self._started_at.strftime('%Y%m%dT%H%M%S%fZ')}-"
            f"{uuid.uuid4().hex[:8]}")
        run_id = self._run_id
        try:
            assert self._sqlite is not None
            self._sqlite.start_run(
                run_id, self._started_at, self.config.config_version, SOURCES)
            self._sqlite.heartbeat(
                run_id, self._started_at, SOURCES, status="starting")
            await self._refresh_discovery(initial=True)
            self._start_initial_feeds()
            assert self._clock_monitor is not None
            self._aux_tasks = [
                asyncio.create_task(
                    self._clock_monitor.run(self._stop_event),
                    name="clock-monitor"),
                asyncio.create_task(self._heartbeat_loop(), name="heartbeat"),
                asyncio.create_task(self._flush_loop(), name="parquet-flush"),
                asyncio.create_task(self._discovery_loop(), name="discovery"),
                asyncio.create_task(self._coverage_loop(), name="coverage"),
            ]
            if max_seconds is None:
                await self._stop_event.wait()
            else:
                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(), timeout=float(max_seconds))
                except asyncio.TimeoutError:
                    self._stop_event.set()
        except BaseException as exc:
            error = exc
            self._stop_event.set()
        finally:
            self._stop_event.set()
            tasks = list(self._aux_tasks) + list(self._feed_tasks.values())
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            self._aux_tasks.clear()
            self._feed_tasks.clear()
            self._feed_clients.clear()
            for sig in installed_signals:
                try:
                    loop.remove_signal_handler(sig)
                except (NotImplementedError, RuntimeError, ValueError):
                    pass

        stopped_at = parse_utc(self.clock(), field="stopped_at")
        assert self._sqlite is not None and self._parquet is not None
        flush_error: BaseException | None = None
        try:
            await asyncio.to_thread(self._parquet.flush)
        except BaseException as exc:  # pragma: no cover - defensive path
            flush_error = exc
            if error is None:
                error = exc
        frames = self._frames_summary()
        ingest_stats = self._ingest_stats_summary()
        status = "stopped" if error is None else "error"
        self._sqlite.finish_run(
            run_id, stopped_at, status, frames, self._gaps_total,
            None if error is None else f"{type(error).__name__}: {error}")

        coverage: dict[str, Any] = {"written": [], "skipped_sealed": []}
        coverage_error: str | None = None
        if flush_error is None:
            try:
                coverage = await self._generate_shutdown_coverage(stopped_at)
            except Exception as exc:  # pragma: no cover - surfaces in summary
                coverage_error = f"{type(exc).__name__}: {exc}"

        summary_path = self.paths.reports / f"recorder_run_{run_id}.json"
        summary: dict[str, Any] = {
            "schema_version": 1,
            "run_id": run_id,
            "config_version": self.config.config_version,
            "software_version": __version__,
            "paper_only": True,
            "status": status,
            "started_at": format_utc(self._started_at),
            "stopped_at": format_utc(stopped_at),
            "sources": list(SOURCES),
            "chainlink": {
                "mode": self.config.endpoints.chainlink_mode,
                "live_enabled": self.config.endpoints.chainlink_live_enabled,
                "status": "live_unavailable_public_only",
                "settlement_data_note": (
                    "Live public Chainlink/TWAP is unavailable; no substitute "
                    "feed is used and no settlement data is emitted."
                ),
            },
            "frames": frames,
            "ingest_stats": ingest_stats,
            "gaps_total": self._gaps_total,
            "gaps_by_source": dict(sorted(self._gaps_by_source.items())),
            "discovery_calls": self._discovery_calls,
            "polymarket_assets": sorted(self._polymarket_assets),
            "coverage": coverage,
            "coverage_error": coverage_error,
            "summary_path": summary_path.relative_to(self.paths.data_root).as_posix(),
            "error": None if error is None else f"{type(error).__name__}: {error}",
        }
        try:
            _write_json_atomic(summary_path, summary)
        finally:
            self._close_resources()
        if error is not None:
            raise error
        return summary

    def run(self, *, max_seconds: float | None = None) -> dict[str, Any]:
        """Blocking entry point: run until stop signal/timeout and return summary."""
        return asyncio.run(self.run_async(max_seconds=max_seconds))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="CrossEdge v2.0 continuous public-data recorder "
                    "(paper-only; no orders or credentials).")
    parser.add_argument("--config", default="config/v2/recorder.json")
    parser.add_argument(
        "--seconds", type=float, default=0.0,
        help="Optional bounded run duration in seconds; 0 (default) runs "
             "continuously until SIGINT/SIGTERM.")
    args = parser.parse_args(argv)
    if not math.isfinite(args.seconds) or args.seconds < 0:
        parser.error("--seconds must be a finite number >= 0")
    try:
        config = load_config(args.config)
    except ConfigError as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2
    recorder = Recorder(config)
    try:
        summary = recorder.run(
            max_seconds=(args.seconds if args.seconds > 0 else None))
    except KeyboardInterrupt:  # pragma: no cover
        return 130
    except Exception as exc:  # pragma: no cover - defensive CLI boundary
        print(f"recorder error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


__all__ = [
    "COINBASE_SUBSCRIBE",
    "Recorder",
    "SOURCES",
    "default_discover",
    "main",
]

if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
