"""Live data — streaming data ingestion with windowing, aggregation, and backpressure."""
import time
from dataclasses import dataclass, field
from typing import Optional, Callable
from collections import defaultdict, deque
from enum import Enum

class DataFormat(Enum):
    JSON = "json"
    PLAIN = "plain"
    TILE_EVENT = "tile_event"

class AggregationType(Enum):
    SUM = "sum"
    AVG = "avg"
    MIN = "min"
    MAX = "max"
    COUNT = "count"
    LAST = "last"

@dataclass
class DataPoint:
    source: str
    value: float
    timestamp: float = field(default_factory=time.time)
    tags: dict = field(default_factory=dict)
    format: DataFormat = DataFormat.PLAIN

@dataclass
class Window:
    size: float  # seconds
    data: deque = field(default_factory=lambda: deque(maxlen=10000))
    created_at: float = field(default_factory=time.time)

@dataclass
class AggregatedWindow:
    start: float
    end: float
    count: int
    aggregations: dict[str, float]

class LiveDataStream:
    def __init__(self, buffer_size: int = 50000, window_size: float = 60.0):
        self._buffer: deque = deque(maxlen=buffer_size)
        self._window_size = window_size
        self._windows: dict[str, Window] = {}
        self._aggregations: dict[str, AggregationType] = {}
        self._handlers: list[Callable] = []
        self._filters: list[dict] = []
        self._stats = {"ingested": 0, "filtered": 0, "windows_created": 0,
                      "backpressure_events": 0}

    def ingest(self, source: str, value: float, tags: dict = None) -> DataPoint:
        dp = DataPoint(source=source, value=value, tags=tags or {})
        if self._matches_filters(dp):
            self._buffer.append(dp)
            self._stats["ingested"] += 1
            for window_name, window in self._windows.items():
                window.data.append(dp)
            for handler in self._handlers:
                try: handler(dp)
                except: pass
        else:
            self._stats["filtered"] += 1
        if len(self._buffer) >= self._buffer.maxlen * 0.9:
            self._stats["backpressure_events"] += 1
        return dp

    def ingest_batch(self, points: list[dict]) -> int:
        count = 0
        for p in points:
            self.ingest(p.get("source", ""), p.get("value", 0), p.get("tags"))
            count += 1
        return count

    def add_filter(self, source: str = "", tag_key: str = "", tag_value: str = "",
                   min_value: float = 0.0, max_value: float = 0.0):
        self._filters.append({"source": source, "tag_key": tag_key, "tag_value": tag_value,
                             "min_value": min_value, "max_value": max_value})

    def _matches_filters(self, dp: DataPoint) -> bool:
        for f in self._filters:
            if f["source"] and dp.source != f["source"]:
                return False
            if f["tag_key"] and dp.tags.get(f["tag_key"]) != f["tag_value"]:
                return False
            if f["min_value"] and dp.value < f["min_value"]:
                return False
            if f["max_value"] and dp.value > f["max_value"]:
                return False
        return True

    def create_window(self, name: str, size: float = 0.0) -> Window:
        size = size or self._window_size
        w = Window(size=size)
        w.data.extend(self._buffer)
        self._windows[name] = w
        self._stats["windows_created"] += 1
        return w

    def add_aggregation(self, name: str, agg_type: str, window_name: str = ""):
        self._aggregations[name] = AggregationType(agg_type)

    def aggregate(self, window_name: str, since: float = 0.0) -> AggregatedWindow:
        window = self._windows.get(window_name)
        if not window:
            return AggregatedWindow(start=0, end=0, count=0, aggregations={})
        now = time.time()
        data = [d for d in window.data if d.timestamp >= since]
        values = [d.value for d in data]
        if not values:
            return AggregatedWindow(start=since, end=now, count=0, aggregations={})
        result = {"count": len(values)}
        for agg_name, agg_type in self._aggregations.items():
            if agg_type == AggregationType.SUM:
                result[agg_name] = sum(values)
            elif agg_type == AggregationType.AVG:
                result[agg_name] = sum(values) / len(values)
            elif agg_type == AggregationType.MIN:
                result[agg_name] = min(values)
            elif agg_type == AggregationType.MAX:
                result[agg_name] = max(values)
            elif agg_type == AggregationType.COUNT:
                result[agg_name] = len(values)
            elif agg_type == AggregationType.LAST:
                result[agg_name] = values[-1]
        return AggregatedWindow(start=since, end=now, **result)

    def recent(self, n: int = 100, source: str = "") -> list[DataPoint]:
        data = list(self._buffer)
        if source:
            data = [d for d in data if d.source == source]
        return data[-n:]

    def on_data(self, handler: Callable):
        self._handlers.append(handler)

    def by_source(self) -> dict[str, int]:
        counts = {}
        for d in self._buffer:
            counts[d.source] = counts.get(d.source, 0) + 1
        return dict(sorted(counts.items(), key=lambda x: x[1], reverse=True))

    @property
    def stats(self) -> dict:
        return {**self._stats, "buffer_usage": len(self._buffer),
                "windows": len(self._windows), "filters": len(self._filters),
                "handlers": len(self._handlers), "sources": len(self.by_source())}
