"""Verified acquisition of public raw Polymarket archives (polydata5 HF dataset).

Raw archives are copied byte-for-byte from the public Hugging Face cache into
new v2-only paths, then checksummed and decompressed to verify expected byte
and line counts against the dataset manifest. Existing destinations are never
overwritten; mismatches and corrupt files fail closed. Holdout dates are
refused before any directory or file is created.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import shutil
import uuid
import zlib
from dataclasses import dataclass
from datetime import date as date_cls, datetime
from pathlib import Path
from typing import Any, Callable

from .config import StoragePaths
from .holdout import HoldoutGuard
from .timeutil import format_utc, now_utc, parse_utc

DEFAULT_DATASET = "polydata5/polymarket-updown-5m-ws"
ARCHIVE_SCHEMA_VERSION = 1
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
COIN_RE = re.compile(r"^[A-Za-z0-9_]+$")


class ArchiveError(RuntimeError):
    """Raw archive acquisition, inspection, or manifest verification failed."""


@dataclass(frozen=True)
class GzipArchiveInfo:
    bytes: int
    lines: int
    sha256: str


class _HashingReader:
    def __init__(self, raw: Any, hasher: Any):
        self.raw = raw
        self.hasher = hasher

    def read(self, size: int = -1) -> bytes:
        data = self.raw.read(size)
        if data:
            self.hasher.update(data)
        return data


def _validate_date(value: Any) -> str:
    if not isinstance(value, str) or not DATE_RE.fullmatch(value):
        raise ArchiveError(f"invalid archive date (expected YYYY-MM-DD): {value!r}")
    try:
        parsed = date_cls.fromisoformat(value)
    except ValueError as exc:
        raise ArchiveError(f"invalid archive date {value!r}: {exc}") from exc
    if parsed.isoformat() != value:
        raise ArchiveError(f"invalid archive date {value!r}")
    return value


def _validate_coin(value: Any) -> str:
    if not isinstance(value, str) or not COIN_RE.fullmatch(value):
        raise ArchiveError(f"invalid archive coin/name: {value!r}")
    return value


def inspect_gzip_archive(path: str | Path) -> GzipArchiveInfo:
    """Return compressed byte size, decompressed newline-line count, and SHA-256."""
    archive_path = Path(path)
    try:
        size = archive_path.stat().st_size
    except OSError as exc:
        raise ArchiveError(f"cannot stat archive {archive_path}: {exc}") from exc
    if size <= 0:
        raise ArchiveError(f"archive is empty: {archive_path}")
    hasher = hashlib.sha256()
    lines = 0
    last_byte = b""
    try:
        with archive_path.open("rb") as raw:
            wrapper = _HashingReader(raw, hasher)
            with gzip.GzipFile(fileobj=wrapper, mode="rb") as gz:
                while True:
                    chunk = gz.read(1024 * 1024)
                    if not chunk:
                        break
                    lines += chunk.count(b"\n")
                    last_byte = chunk[-1:]
            # Drain any bytes not consumed by gzip's buffered reads so the
            # compressed-file SHA-256 covers the complete file.
            while True:
                remaining = raw.read(1024 * 1024)
                if not remaining:
                    break
                hasher.update(remaining)
    except (OSError, EOFError, gzip.BadGzipFile, zlib.error) as exc:
        raise ArchiveError(f"corrupt or unreadable gzip archive {archive_path}: {exc}") from exc
    if last_byte and last_byte != b"\n":
        lines += 1
    actual_size = archive_path.stat().st_size
    if actual_size != size:
        raise ArchiveError(f"archive changed while being inspected: {archive_path}")
    return GzipArchiveInfo(bytes=size, lines=lines, sha256=hasher.hexdigest())


def manifest_file_info(manifest: dict[str, Any], date: str,
                       coin: str) -> tuple[dict[str, Any], str]:
    """Extract polydata5 manifest file info and day fingerprint."""
    day_key = _validate_date(date)
    coin = _validate_coin(coin)
    if not isinstance(manifest, dict):
        raise ArchiveError("HF manifest must be a JSON object")
    days = manifest.get("days")
    if not isinstance(days, dict):
        raise ArchiveError("HF manifest is missing 'days' object")
    day_info = days.get(day_key)
    if not isinstance(day_info, dict):
        raise ArchiveError(f"HF manifest has no entry for date {day_key}")
    files = day_info.get("files")
    if not isinstance(files, dict):
        raise ArchiveError(f"HF manifest date {day_key} has no 'files' object")
    info = files.get(coin)
    if not isinstance(info, dict):
        raise ArchiveError(f"HF manifest has no file {coin!r} for date {day_key}")
    expected_bytes = info.get("bytes")
    expected_lines = info.get("lines")
    source_path = info.get("path")
    if isinstance(expected_bytes, bool) or not isinstance(expected_bytes, int) \
            or expected_bytes < 0:
        raise ArchiveError(f"HF manifest {day_key}/{coin} has invalid bytes")
    if isinstance(expected_lines, bool) or not isinstance(expected_lines, int) \
            or expected_lines < 0:
        raise ArchiveError(f"HF manifest {day_key}/{coin} has invalid lines")
    if not isinstance(source_path, str) or not source_path.strip():
        raise ArchiveError(f"HF manifest {day_key}/{coin} has invalid path")
    source_path = source_path.strip()
    path_parts = Path(source_path).parts
    if source_path.startswith("/") or ".." in path_parts:
        raise ArchiveError(f"HF manifest {day_key}/{coin} has unsafe path")
    fingerprint = day_info.get("fingerprint", "")
    if not isinstance(fingerprint, str):
        raise ArchiveError(f"HF manifest day {day_key} has invalid fingerprint")
    return dict(info), fingerprint


def _polydata_date_dir(paths: StoragePaths, date: str) -> Path:
    return paths.archives / "polydata5" / date


def _manifest_path(paths: StoragePaths, date: str) -> Path:
    return _polydata_date_dir(paths, date) / "archive_manifest.json"


def _read_manifest_file(path: Path) -> dict[str, Any]:
    try:
        raw = path.read_text(encoding="utf-8")
        obj = json.loads(raw)
    except (OSError, json.JSONDecodeError) as exc:
        raise ArchiveError(f"malformed archive manifest {path}: {exc}") from exc
    if not isinstance(obj, dict) or not isinstance(obj.get("files"), dict):
        raise ArchiveError(f"malformed archive manifest {path}: missing files object")
    return obj


def load_archive_manifest(paths: StoragePaths, date: str,
                          guard: HoldoutGuard) -> dict[str, Any] | None:
    day = _validate_date(date)
    guard.require_allowed(day)  # fail closed before touching paths
    path = _manifest_path(paths, day)
    if not path.exists():
        return None
    manifest = _read_manifest_file(path)
    if manifest.get("date") not in (None, day):
        raise ArchiveError(f"archive manifest date mismatch for {day}")
    return manifest


def _validate_record_matches(record: dict[str, Any], info: dict[str, Any],
                             *, actual_bytes: int | None = None,
                             actual_lines: int | None = None,
                             actual_sha: str | None = None) -> None:
    errors: list[str] = []
    if actual_bytes is not None and actual_bytes != info["bytes"]:
        errors.append(f"bytes {actual_bytes} != manifest {info['bytes']}")
    if actual_lines is not None and actual_lines != info["lines"]:
        errors.append(f"lines {actual_lines} != manifest {info['lines']}")
    if actual_sha is not None and actual_sha != record.get("sha256"):
        errors.append(f"sha256 {actual_sha} != recorded {record.get('sha256')}")
    if errors:
        raise ArchiveError("; ".join(errors))


def _compare_inspection(info: GzipArchiveInfo, file_info: dict[str, Any]) -> list[str]:
    errors: list[str] = []
    if info.bytes != file_info["bytes"]:
        errors.append(f"bytes {info.bytes} != expected {file_info['bytes']}")
    if info.lines != file_info["lines"]:
        errors.append(f"lines {info.lines} != expected {file_info['lines']}")
    return errors


def fetch_archive_entry(
    paths: StoragePaths,
    guard: HoldoutGuard,
    *,
    date: str,
    coin: str,
    file_info: dict[str, Any],
    day_fingerprint: str,
    resolver: Callable[[str], str | Path],
    dataset: str = DEFAULT_DATASET,
    clock: Callable[[], Any] = now_utc,
) -> dict[str, Any]:
    """Copy, verify, and manifest one raw polydata5 archive file.

    ``resolver`` maps the dataset-relative manifest path (for example
    ``data/2026-09-15/BTC_clob.jsonl.gz``) to a local cached source file.
    """
    day = _validate_date(date)
    coin = _validate_coin(coin)
    guard.require_allowed(day)  # fail closed before any path is touched
    if not callable(resolver):
        raise ArchiveError("resolver must be callable")
    if not isinstance(file_info, dict):
        raise ArchiveError("file_info must be an object")
    expected_bytes = file_info.get("bytes")
    expected_lines = file_info.get("lines")
    source_path = file_info.get("path")
    if isinstance(expected_bytes, bool) or not isinstance(expected_bytes, int) \
            or expected_bytes < 0:
        raise ArchiveError("file_info.bytes must be a non-negative integer")
    if isinstance(expected_lines, bool) or not isinstance(expected_lines, int) \
            or expected_lines < 0:
        raise ArchiveError("file_info.lines must be a non-negative integer")
    if not isinstance(source_path, str) or not source_path.strip():
        raise ArchiveError("file_info.path must be a non-empty string")
    source_path = source_path.strip()
    if Path(source_path).is_absolute() or ".." in Path(source_path).parts:
        raise ArchiveError("file_info.path must be dataset-relative and safe")
    if not isinstance(day_fingerprint, str):
        raise ArchiveError("day_fingerprint must be a string")
    expected = {"bytes": expected_bytes, "lines": expected_lines, "path": source_path}
    dest_dir = _polydata_date_dir(paths, day)
    dest = dest_dir / f"{coin}.jsonl.gz"
    manifest_path = _manifest_path(paths, day)
    source_url = (f"https://huggingface.co/datasets/{dataset}/blob/main/"
                  f"{source_path}")

    if dest.exists():
        actual = inspect_gzip_archive(dest)
        errors = _compare_inspection(actual, expected)
        if errors:
            raise ArchiveError(
                f"existing archive {dest} failed verification; refusing to "
                "overwrite raw data: " + "; ".join(errors))
        existing_manifest = load_archive_manifest(paths, day, guard)
        if existing_manifest is not None:
            existing = existing_manifest["files"].get(coin)
            if isinstance(existing, dict):
                _validate_record_matches(
                    existing, expected, actual_bytes=actual.bytes,
                    actual_lines=actual.lines, actual_sha=actual.sha256)
                return existing
        retrieved_at = format_utc(parse_utc(clock(), field="retrieved_at"))
        record = _build_record(
            day=day, coin=coin, expected=expected, source_url=source_url,
            dataset=dataset, day_fingerprint=day_fingerprint,
            destination=dest.relative_to(paths.data_root).as_posix(),
            actual=actual, retrieved_at=retrieved_at)
        _write_manifest(paths, guard, day, coin, record,
                        existing_manifest=existing_manifest)
        return record

    source_file = Path(resolver(source_path))
    if not source_file.is_file():
        raise ArchiveError(f"resolved source archive is missing: {source_file}")
    source_size = source_file.stat().st_size
    if source_size != expected_bytes:
        raise ArchiveError(
            f"source archive {source_file} bytes {source_size} != manifest "
            f"{expected_bytes}")
    dest_dir.mkdir(parents=True, exist_ok=True)
    temp_path = dest_dir / f".{coin}.{uuid.uuid4().hex}.jsonl.gz.part"
    try:
        shutil.copyfile(source_file, temp_path)
        try:
            actual = inspect_gzip_archive(temp_path)
        except ArchiveError:
            temp_path.unlink(missing_ok=True)
            raise
        errors = _compare_inspection(actual, expected)
        if errors:
            temp_path.unlink(missing_ok=True)
            raise ArchiveError(
                f"source archive {source_file} failed verification: "
                + "; ".join(errors))
        if temp_path.stat().st_size != source_size:
            temp_path.unlink(missing_ok=True)
            raise ArchiveError("copied archive byte size changed during copy")
        guard.require_allowed(day, parse_utc(clock(), field="retrieved_at"))
        os.replace(temp_path, dest)  # destination did not exist; never overwrite
    except Exception:
        try:
            temp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise

    retrieved_at = format_utc(parse_utc(clock(), field="retrieved_at"))
    record = _build_record(
        day=day, coin=coin, expected=expected, source_url=source_url,
        dataset=dataset, day_fingerprint=day_fingerprint,
        destination=dest.relative_to(paths.data_root).as_posix(),
        actual=actual, retrieved_at=retrieved_at)
    existing_manifest = load_archive_manifest(paths, day, guard)
    _write_manifest(paths, guard, day, coin, record,
                    existing_manifest=existing_manifest)
    return record


def _build_record(
    *,
    day: str,
    coin: str,
    expected: dict[str, Any],
    source_url: str,
    dataset: str,
    day_fingerprint: str,
    destination: str,
    actual: GzipArchiveInfo,
    retrieved_at: str,
) -> dict[str, Any]:
    return {
        "coin": coin,
        "source_dataset": dataset,
        "source_path": expected["path"],
        "source_url": source_url,
        "destination": destination,
        "bytes": actual.bytes,
        "lines": actual.lines,
        "sha256": actual.sha256,
        "hf_manifest_bytes": expected["bytes"],
        "hf_manifest_lines": expected["lines"],
        "hf_fingerprint": day_fingerprint,
        "retrieved_at": retrieved_at,
        "verified": True,
    }


def _write_manifest(paths: StoragePaths, guard: HoldoutGuard, day: str,
                    coin: str, record: dict[str, Any],
                    *, existing_manifest: dict[str, Any] | None) -> None:
    guard.require_allowed(day)
    dest_dir = _polydata_date_dir(paths, day)
    dest_dir.mkdir(parents=True, exist_ok=True)
    manifest = existing_manifest
    if manifest is None:
        manifest = {
            "schema_version": ARCHIVE_SCHEMA_VERSION,
            "archive": "polydata5",
            "dataset": record["source_dataset"],
            "date": day,
            "updated_at": record["retrieved_at"],
            "files": {},
        }
    files = manifest.get("files")
    if not isinstance(files, dict):
        raise ArchiveError("existing archive manifest has invalid files object")
    previous = files.get(coin)
    if previous is not None:
        if not isinstance(previous, dict):
            raise ArchiveError("existing archive manifest file entry is malformed")
        _validate_record_matches(previous, {
            "bytes": record["hf_manifest_bytes"],
            "lines": record["hf_manifest_lines"],
        })
    files[coin] = record
    manifest["updated_at"] = record["retrieved_at"]
    path = _manifest_path(paths, day)
    temp = dest_dir / f".archive_manifest.{uuid.uuid4().hex}.tmp"
    try:
        temp.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n",
                        encoding="utf-8")
        os.replace(temp, path)
    except Exception:
        try:
            temp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def _find_hf_cached_snapshot(dataset: str, relative_path: str) -> Path | None:
    """Locate an already-cached public snapshot file without network/auth."""
    if relative_path.startswith("/") or ".." in Path(relative_path).parts:
        return None
    try:
        from huggingface_hub.constants import HF_HUB_CACHE
    except Exception:
        return None
    repo_dir = Path(HF_HUB_CACHE) / f"datasets--{dataset.replace('/', '--')}"
    snapshots = repo_dir / "snapshots"
    if not snapshots.is_dir():
        return None
    for snapshot in sorted(snapshots.iterdir(), reverse=True):
        if not snapshot.is_dir():
            continue
        candidate = snapshot / relative_path
        if candidate.is_file():
            return candidate
    return None


def hf_resolver(dataset: str = DEFAULT_DATASET) -> Callable[[str], Path]:
    """Return a resolver using public, unauthenticated Hugging Face access.

    No token or credential is used. If the upstream dataset refuses
    unauthenticated access (for example a gated-repository response), fall
    back to an already-cached snapshot file verified to be in the local
    Hugging Face cache so a verified public copy can still be consumed
    without authentication.
    """
    def resolve(path: str) -> Path:
        from huggingface_hub import hf_hub_download

        # Explicitly disable token lookup: this is a public, paper-only dataset.
        try:
            local = hf_hub_download(
                repo_id=dataset, filename=path, repo_type="dataset", token=False)
            return Path(local)
        except Exception as first_error:
            try:
                local = hf_hub_download(
                    repo_id=dataset, filename=path, repo_type="dataset",
                    token=False, local_files_only=True)
                return Path(local)
            except Exception:
                cached = _find_hf_cached_snapshot(dataset, path)
                if cached is not None:
                    return cached
                raise first_error
    return resolve


def load_hf_manifest(dataset: str = DEFAULT_DATASET,
                     resolver: Callable[[str], Path] | None = None) -> dict[str, Any]:
    resolver = resolver or hf_resolver(dataset)
    local = Path(resolver("manifest.json"))
    try:
        manifest = json.loads(local.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ArchiveError(f"cannot read HF manifest {local}: {exc}") from exc
    if not isinstance(manifest, dict):
        raise ArchiveError("HF manifest must be a JSON object")
    return manifest


__all__ = [
    "ARCHIVE_SCHEMA_VERSION",
    "ArchiveError",
    "DEFAULT_DATASET",
    "GzipArchiveInfo",
    "fetch_archive_entry",
    "hf_resolver",
    "inspect_gzip_archive",
    "load_archive_manifest",
    "load_hf_manifest",
    "manifest_file_info",
]
