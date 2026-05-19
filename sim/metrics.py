from __future__ import annotations

import time
from collections.abc import Iterator


class _Timer:
    def __init__(self) -> None:
        self.elapsed_ms: float = 0.0

    def __enter__(self) -> "_Timer":
        self._start = time.perf_counter()
        return self

    def __exit__(self, *_: object) -> None:
        self.elapsed_ms = (time.perf_counter() - self._start) * 1000


def timed() -> _Timer:
    return _Timer()


class MetricCollector:
    def __init__(self) -> None:
        self._entries: list[dict] = []

    def record(
        self,
        name: str,
        value: float,
        unit: str = "",
        tags: dict | None = None,
    ) -> None:
        self._entries.append(
            {
                "name": name,
                "value": value,
                "unit": unit,
                "tags": dict(tags) if tags else {},
                "timestamp": time.time(),
            }
        )

    def all(self) -> list[dict]:
        return list(self._entries)

    def filter(self, **tags: object) -> list[dict]:
        return [
            entry
            for entry in self._entries
            if all(entry["tags"].get(key) == value for key, value in tags.items())
        ]

