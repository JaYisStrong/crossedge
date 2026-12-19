"""Public dataset sources: polydata5 (gated, cached HF login) and Binance vision.

No credentials are written to the repository. Hugging Face authentication is
read only from the user's existing local login/session via huggingface_hub.
"""

from __future__ import annotations

import json
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

DATASET = "polydata5/polymarket-updown-5m-ws"
HF_API = f"https://huggingface.co/api/datasets/{DATASET}"
BINANCE_AGGTRADES = (
    "https://data.binance.vision/data/spot/daily/aggTrades/BTCUSDT/"
    "BTCUSDT-aggTrades-{date}.zip"
)

COINS = ("BTC_clob", "BTC_rtds")


@dataclass
class RemoteFile:
    name: str
    size: int
    destination: Path

    def already_complete(self) -> bool:
        return self.destination.exists() and self.destination.stat().st_size == self.size


def _require_hf_login() -> None:
    import huggingface_hub as hub

    if not hub.get_token():
        raise RuntimeError(
            "no Hugging Face login found; run `hf auth login` and accept the "
            "dataset conditions. No token will be stored in this repository.")


def cached_dataset_file(name: str) -> Path:
    import huggingface_hub as hub

    _require_hf_login()
    return Path(hub.hf_hub_download(DATASET, name, repo_type="dataset"))


def hf_manifest() -> dict[str, Any]:
    """Authoritative per-day paths, sizes, lines, and missing minutes."""
    return json.loads(cached_dataset_file("manifest.json").read_text(encoding="utf-8"))


def manifest_files(date: str, manifest: dict[str, Any]) -> dict[str, dict[str, Any]]:
    day = manifest["days"].get(date)
    if not day:
        raise KeyError(f"date not present in manifest: {date}")
    return {name: info for name, info in day["files"].items()
            if name in COINS}


def parse_coverage_table(readme: str) -> dict[str, str]:
    coverage: dict[str, str] = {}
    for line in readme.splitlines():
        if not line.lstrip().startswith("|"):
            continue
        parts = [p.strip() for p in line.strip().strip("|").split("|")]
        if not parts:
            continue
        match = re.search(r"\d{4}-\d{2}-\d{2}", parts[0])
        if match:
            coverage[match.group(0)] = " | ".join(parts[1:])
    return coverage


def hf_coverage(date: str) -> str:
    readme = cached_dataset_file("README.md").read_text(encoding="utf-8")
    return parse_coverage_table(readme).get(date, "coverage row not found in dataset card")


def download_hf_file(name: str, size: int, destination: Path) -> Path:
    """Download via the cached HF login and verify the exact byte size."""
    import huggingface_hub as hub

    _require_hf_login()
    destination.parent.mkdir(parents=True, exist_ok=True)
    tmp = hub.hf_hub_download(DATASET, name, repo_type="dataset")
    shutil.copyfile(tmp, destination)
    actual = destination.stat().st_size
    if actual != size:
        destination.unlink(missing_ok=True)
        raise IOError(f"size mismatch for {name}: expected {size}, got {actual}")
    return destination


def binance_size(date: str) -> int:
    response = httpx.head(BINANCE_AGGTRADES.format(date=date), timeout=20.0)
    response.raise_for_status()
    return int(response.headers["content-length"])


def download_binance_aggtrades(date: str, size: int, destination: Path) -> Path:
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.exists() and destination.stat().st_size == size:
        return destination
    with httpx.stream("GET", BINANCE_AGGTRADES.format(date=date), timeout=60.0) as response:
        response.raise_for_status()
        tmp = destination.with_suffix(destination.suffix + ".part")
        with tmp.open("wb") as f:
            for chunk in response.iter_bytes(1 << 20):
                f.write(chunk)
    if tmp.stat().st_size != size:
        tmp.unlink(missing_ok=True)
        raise IOError(f"size mismatch for Binance {date}: expected {size}, got {tmp.stat().st_size}")
    tmp.replace(destination)
    return destination


def plan_day(date: str, raw_root: Path) -> list[RemoteFile]:
    """Print sizes and coverage before any bytes are downloaded."""
    manifest = hf_manifest()
    files_by_coin = manifest_files(date, manifest)
    coverage = hf_coverage(date)
    print(f"[{date}] coverage: {coverage}")
    files: list[RemoteFile] = []
    for coin in COINS:
        info = files_by_coin[coin]
        name = info["path"]  # never construct a guessed path
        destination = raw_root / date / Path(name).name
        size = int(info["bytes"])
        missing = info.get("missing_minutes") or []
        files.append(RemoteFile(name, size, destination))
        print(f"[{date}] {name}: {size:,} bytes, {info.get('lines', 0):,} lines, "
              f"{len(missing)} missing-minute ranges -> {destination} "
              f"({'cached, verified' if files[-1].already_complete() else 'download'})")
    bin_size = binance_size(date)
    bin_dest = raw_root / date / f"BTCUSDT-aggTrades-{date}.zip"
    files.append(RemoteFile(f"binance/{date}", bin_size, bin_dest))
    print(f"[{date}] BTCUSDT-aggTrades-{date}.zip: {bin_size:,} bytes -> {bin_dest} "
          f"({'cached, verified' if RemoteFile('', bin_size, bin_dest).already_complete() else 'download'})")
    return files
