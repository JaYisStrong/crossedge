"""Section 15 pre-flight checks. Uses only public, unauthenticated endpoints.

No keys, credentials, or account identifiers are read, stored, or sent.
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

import httpx
import websockets

GEOBLOCK_URL = "https://polymarket.com/api/geoblock"
BINANCE_WS = "wss://data-stream.binance.com/stream?streams=btcusdt@bookTicker/btcusdt@trade"
CLOB_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
RTDS_WS = "wss://ws-live-data.polymarket.com"
POLYBOLT_WS = "wss://ws-live-v2.polymarket.com/ws"

BINANCE_AGGTRADES_URL = (
    "https://data.binance.vision/data/spot/daily/aggTrades/BTCUSDT/"
    "BTCUSDT-aggTrades-{date}.zip"
)


def interpret_geoblock(payload: dict[str, Any]) -> dict[str, Any]:
    """Interpret the public geoblock response without storing the caller IP."""
    return {
        "blocked": bool(payload.get("blocked")),
        "country": payload.get("country"),
        "ip_recorded": "ip" in payload,
    }


def check_geoblock(client: httpx.Client, url: str = GEOBLOCK_URL) -> dict[str, Any]:
    t0 = time.monotonic()
    try:
        response = client.get(url, timeout=10.0)
        result = interpret_geoblock(response.json())
        result.update(status="ok", http_status=response.status_code,
                      latency_ms=round((time.monotonic() - t0) * 1000))
        return result
    except Exception as exc:  # pragma: no cover - network failure path
        return {"status": "error", "error": f"{type(exc).__name__}: {exc}"}


async def check_ws(name: str, url: str, subscribe: Any = None,
                   connect_timeout: float = 8.0,
                   listen_seconds: float = 5.0) -> dict[str, Any]:
    """Connect, optionally subscribe, and report whether a data frame arrives."""
    t0 = time.monotonic()
    try:
        async with websockets.connect(url, open_timeout=connect_timeout,
                                      close_timeout=1.0) as ws:
            connected_ms = round((time.monotonic() - t0) * 1000)
            if subscribe is not None:
                frames = subscribe if isinstance(subscribe, list) else [subscribe]
                for frame in frames:
                    await ws.send(frame if isinstance(frame, str) else json.dumps(frame))
            deadline = time.monotonic() + listen_seconds
            first = None
            errors = []
            while time.monotonic() < deadline and (first is None or subscribe is not None):
                try:
                    msg = await asyncio.wait_for(
                        ws.recv(), timeout=max(0.05, deadline - time.monotonic()))
                except asyncio.TimeoutError:
                    break
                if not isinstance(msg, str):
                    continue
                try:
                    parsed = json.loads(msg)
                except json.JSONDecodeError:
                    continue  # heartbeats such as literal PING are not JSON
                if isinstance(parsed, dict) and "message" in parsed and "Invalid" in str(parsed["message"]):
                    errors.append(str(parsed["message"]))
                elif first is None:
                    first = str(parsed)[:240]
            return {
                "name": name, "status": "connected", "connect_ms": connected_ms,
                "first_frame": first, "errors": errors,
            }
    except Exception as exc:
        return {"name": name, "status": "error",
                "error": f"{type(exc).__name__}: {exc}",
                "elapsed_ms": round((time.monotonic() - t0) * 1000)}


async def run_preflight() -> dict[str, Any]:
    results: dict[str, Any] = {}
    with httpx.Client(follow_redirects=True) as client:
        results["geoblock"] = check_geoblock(client)
    results["binance_public_stream"] = await check_ws("binance", BINANCE_WS)
    results["polymarket_clob_market"] = await check_ws("clob", CLOB_WS)
    results["polymarket_rtds_legacy"] = await check_ws(
        "rtds", RTDS_WS,
        subscribe={"action": "subscribe", "subscriptions": [
            {"topic": "crypto_prices_chainlink", "type": "update",
             "filters": {"symbol": "btc/usd"}}]})
    results["polymarket_polybolt_v2"] = await check_ws("polybolt", POLYBOLT_WS)
    results["note"] = (
        "PolyBolt reference-price channels require CLOB API credentials and "
        "Chainlink/TWAP feeds require a Chainlink API key. This project uses "
        "public endpoints only, so no live Chainlink stream is subscribed."
    )
    return results


def print_preflight(results: dict[str, Any]) -> None:
    print("=== Section 15 pre-flight checks ===")
    for key, value in results.items():
        if key == "note":
            print(f"NOTE: {value}")
            continue
        print(f"{key}: {json.dumps(value, sort_keys=True)}")
    print("=== end pre-flight ===")


if __name__ == "__main__":  # pragma: no cover - manual entry point
    print_preflight(asyncio.run(run_preflight()))
