from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Iterable, Mapping, Protocol

from .queue import DurableQueue


@dataclass(frozen=True)
class Reading:
    source: str
    tag: str
    value: object
    captured_at: str
    quality: str = "good"

    @classmethod
    def now(cls, source: str, tag: str, value: object, quality: str = "good") -> "Reading":
        return cls(source, tag, value, datetime.now(timezone.utc).isoformat(), quality)


@dataclass(frozen=True)
class MappingRule:
    source: str
    tag: str
    output: str
    scale: float = 1.0
    offset: float = 0.0
    enum: Mapping[str, object] | None = None

    def apply(self, reading: Reading) -> dict[str, object]:
        value = reading.value
        if self.enum is not None:
            value = self.enum.get(str(value), value)
        elif (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and (self.scale != 1.0 or self.offset != 0.0)
        ):
            value = value * self.scale + self.offset
        return {
            "name": self.output,
            "value": value,
            "captured_at": reading.captured_at,
            "quality": reading.quality,
            "source": reading.source,
            "source_tag": reading.tag,
        }


class Source(Protocol):
    def poll(self) -> Iterable[Reading]: ...


class Sink(Protocol):
    def publish(self, payload: Mapping[str, object]) -> None: ...


class Pipeline:
    def __init__(self, queue: DurableQueue, rules: Iterable[MappingRule]) -> None:
        self.queue = queue
        self.rules = {(rule.source, rule.tag): rule for rule in rules}
        self.unmapped = 0

    def ingest(self, readings: Iterable[Reading]) -> int:
        accepted = 0
        for reading in readings:
            rule = self.rules.get((reading.source, reading.tag))
            if rule is None:
                self.unmapped += 1
                continue
            self.queue.enqueue(rule.apply(reading))
            accepted += 1
        return accepted

    def flush(self, sink: Sink, *, limit: int = 100) -> dict[str, int]:
        delivered = 0
        failed = 0
        for item_id, payload in self.queue.pending(limit):
            try:
                sink.publish(payload)
            except Exception as error:  # sink errors must leave the record durable
                self.queue.fail(item_id, str(error))
                failed += 1
                break
            else:
                self.queue.acknowledge(item_id)
                delivered += 1
        return {"delivered": delivered, "failed": failed, "pending": self.queue.count()}
