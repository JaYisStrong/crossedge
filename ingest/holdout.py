"""Holdout date enforcement. Fails closed if the config is missing or malformed."""

from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path


class Holdout:
    def __init__(self, start: str, end: str, dates: list[str]):
        self.start = date.fromisoformat(start)
        self.end = date.fromisoformat(end)
        self.dates = set(dates)
        expected = {(self.start + timedelta(days=i)).isoformat()
                    for i in range((self.end - self.start).days + 1)}
        if not expected <= self.dates:
            raise ValueError("holdout.json dates do not cover its declared range")

    def refuses(self, value: str) -> bool:
        d = date.fromisoformat(value)
        return value in self.dates or self.start <= d <= self.end

    def check(self, *values: str) -> None:
        refused = [v for v in values if self.refuses(v)]
        if refused:
            raise PermissionError(
                f"refusing sealed holdout date(s): {', '.join(refused)}. "
                "Do not open these data before Phase 3.")


def load_holdout(path: str | Path = "config/holdout.json") -> Holdout:
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"required holdout config missing: {path}")
    data = json.loads(path.read_text())
    return Holdout(data["holdout_start"], data["holdout_end"], data["dates"])
