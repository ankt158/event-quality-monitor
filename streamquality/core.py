"""Incremental, event-time tumbling-window telemetry quality monitoring."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import math
from typing import Any, Iterator


def parse_timestamp(value: Any) -> float:
    """Parse a timezone-aware ISO 8601 timestamp as Unix seconds."""
    if not isinstance(value, str):
        raise ValueError("timestamp must be an ISO 8601 string")
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            raise ValueError("timestamp must include a timezone")
        return dt.timestamp()
    except (ValueError, OverflowError, OSError) as exc:
        raise ValueError("invalid or timezone-naive timestamp") from exc


def iso(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, timezone.utc).isoformat().replace("+00:00", "Z")


def finite_number(value: Any) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:
        return False


@dataclass(frozen=True)
class Config:
    window_seconds: int = 60
    allowed_lateness_seconds: int = 15
    min_value: float = 0
    max_value: float = 100
    bad_value_rate_threshold: float = 0.2
    duplicate_rate_threshold: float = 0.1
    min_events_for_alert: int = 3
    max_forward_jump_seconds: int | None = None
    max_open_windows: int | None = None
    max_ids_per_window: int | None = None

    def __post_init__(self) -> None:
        for field_name, minimum in (("window_seconds", 1), ("allowed_lateness_seconds", 0), ("min_events_for_alert", 1)):
            value = getattr(self, field_name)
            if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
                raise ValueError(f"{field_name} must be an integer >= {minimum}")
        for field_name in ("max_forward_jump_seconds", "max_open_windows", "max_ids_per_window"):
            value = getattr(self, field_name)
            if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 1):
                raise ValueError(f"{field_name} must be a positive integer")
        if not (finite_number(self.min_value) and finite_number(self.max_value)) or self.min_value > self.max_value:
            raise ValueError("measurement bounds must be finite and ordered")
        for threshold in (self.bad_value_rate_threshold, self.duplicate_rate_threshold):
            if not finite_number(threshold) or not 0 <= threshold <= 1:
                raise ValueError("rate thresholds must be in [0, 1]")


@dataclass
class Window:
    source: str
    start: int
    end: int
    event_ids: set[str] = field(default_factory=set)
    duplicates: int = 0
    missing_values: int = 0
    invalid_values: int = 0
    out_of_range_values: int = 0
    valid_values: int = 0
    mean_value: float = 0.0
    min_value: float | None = None
    max_value: float | None = None

    def observe(self, event_id: str, value: Any, config: Config) -> None:
        if event_id in self.event_ids:
            self.duplicates += 1
            return
        self.event_ids.add(event_id)
        if value is None:
            self.missing_values += 1
        elif not finite_number(value):
            self.invalid_values += 1
        elif not config.min_value <= value <= config.max_value:
            self.out_of_range_values += 1
        else:
            self.valid_values += 1
            number = float(value)
            # Weighted form avoids overflow from adding same-sign large measurements.
            n = self.valid_values
            self.mean_value = self.mean_value * ((n - 1) / n) + number / n
            self.min_value = number if self.min_value is None else min(self.min_value, number)
            self.max_value = number if self.max_value is None else max(self.max_value, number)

    def report(self, config: Config, reason: str) -> dict[str, Any]:
        unique = len(self.event_ids)
        observed = unique + self.duplicates
        bad = self.missing_values + self.invalid_values + self.out_of_range_values
        bad_rate = bad / unique if unique else 0
        duplicate_rate = self.duplicates / observed if observed else 0
        alerts: list[str] = []
        if unique >= config.min_events_for_alert and bad_rate > config.bad_value_rate_threshold:
            alerts.append("bad_value_rate")
        if observed >= config.min_events_for_alert and duplicate_rate > config.duplicate_rate_threshold:
            alerts.append("duplicate_rate")
        return {
            "type": "window",
            "source": self.source,
            "window_start": iso(self.start),
            "window_end": iso(self.end),
            "close_reason": reason,
            "observed_events": observed,
            "unique_events": unique,
            "duplicate_events": self.duplicates,
            "missing_values": self.missing_values,
            "invalid_values": self.invalid_values,
            "out_of_range_values": self.out_of_range_values,
            "valid_values": self.valid_values,
            "bad_value_rate": round(bad_rate, 6),
            "duplicate_rate": round(duplicate_rate, 6),
            "mean_valid_value": round(self.mean_value, 6) if self.valid_values else None,
            "min_valid_value": self.min_value,
            "max_valid_value": self.max_value,
            "alerts": alerts,
        }


class Monitor:
    """Per-source windows, with a global monotonic event-time watermark.

    Closed windows cannot reopen. Rejecting unknown envelopes never advances
    event time. Only event IDs inside currently open windows are retained.
    """

    def __init__(self, config: Config | None = None) -> None:
        self.config = config or Config()
        self.max_timestamp: float | None = None
        self.windows: dict[tuple[str, int], Window] = {}
        self.input_records = 0
        self.accepted_records = 0
        self.late_records = 0
        self.invalid_records = 0
        self.closed_windows = 0
        self.alerted_windows = 0
        self.finished = False
        self.quality_totals = dict.fromkeys(
            ("observed_events", "unique_events", "duplicate_events", "missing_values",
             "invalid_values", "out_of_range_values", "valid_values"), 0
        )

    @property
    def watermark(self) -> float | None:
        return None if self.max_timestamp is None else self.max_timestamp - self.config.allowed_lateness_seconds

    def reject(self, reason: str, line: int | None = None) -> dict[str, Any]:
        self.invalid_records += 1
        return {"type": "rejected", "reason": reason, "line": line}

    def _close_ready(self, final: bool = False) -> Iterator[dict[str, Any]]:
        watermark = self.watermark
        ready = sorted(
            (key for key, window in self.windows.items() if final or (watermark is not None and window.end <= watermark)),
            key=lambda key: (key[1], key[0]),
        )
        for key in ready:
            record = self.windows.pop(key).report(self.config, "end_of_input" if final else "watermark")
            self.closed_windows += 1
            self.alerted_windows += bool(record["alerts"])
            for metric in self.quality_totals:
                self.quality_totals[metric] += record[metric]
            yield record

    def ingest(self, event: Any, line: int | None = None) -> list[dict[str, Any]]:
        if self.finished:
            raise RuntimeError("monitor already finalized")
        self.input_records += 1
        if not isinstance(event, dict):
            return [self.reject("event must be an object", line)]
        source, event_id = event.get("source"), event.get("event_id")
        if not isinstance(source, str) or not source.strip() or not isinstance(event_id, str) or not event_id.strip():
            return [self.reject("source and event_id must be nonblank strings", line)]
        try:
            timestamp = parse_timestamp(event.get("timestamp"))
            start = math.floor(timestamp / self.config.window_seconds) * self.config.window_seconds
            end = start + self.config.window_seconds
            # Ensure window boundaries and potential watermark can be represented.
            iso(start)
            iso(end)
            iso(timestamp - self.config.allowed_lateness_seconds)
        except (ValueError, OverflowError, OSError) as exc:
            return [self.reject(str(exc), line)]

        max_jump = self.config.max_forward_jump_seconds
        if self.max_timestamp is not None and max_jump is not None and timestamp - self.max_timestamp > max_jump:
            return [self.reject("event exceeds configured forward timestamp jump", line)]

        watermark = self.watermark
        if watermark is not None and end <= watermark:
            self.late_records += 1
            return [{
                "type": "late_event",
                "source": source,
                "event_id": event_id,
                "timestamp": iso(timestamp),
                "watermark": iso(watermark),
                "line": line,
            }]
        key = (source, start)
        max_ids = self.config.max_ids_per_window
        if key in self.windows and max_ids is not None:
            ids = self.windows[key].event_ids
            if event_id not in ids and len(ids) >= max_ids:
                return [self.reject("window unique event ID capacity exceeded", line)]

        proposed_max = timestamp if self.max_timestamp is None else max(self.max_timestamp, timestamp)
        # Evaluate capacity against the watermark the accepted event would establish;
        # completed windows release their capacity before opening a new one.
        if key not in self.windows and self.config.max_open_windows is not None:
            proposed_watermark = proposed_max - self.config.allowed_lateness_seconds
            retained = sum(w.end > proposed_watermark for w in self.windows.values())
            if retained >= self.config.max_open_windows:
                return [self.reject("open window capacity exceeded", line)]

        self.max_timestamp = proposed_max
        if key not in self.windows:
            self.windows[key] = Window(source, start, end)
        self.windows[key].observe(event_id, event.get("value"), self.config)
        self.accepted_records += 1
        return list(self._close_ready())

    def invalid_json(self, line: int | None = None) -> dict[str, Any]:
        if self.finished:
            raise RuntimeError("monitor already finalized")
        self.input_records += 1
        return self.reject("malformed JSON", line)

    def finalize(self) -> list[dict[str, Any]]:
        if self.finished:
            return []
        self.finished = True
        result = list(self._close_ready(final=True))
        totals = self.quality_totals
        bad = totals["missing_values"] + totals["invalid_values"] + totals["out_of_range_values"]
        quality = {
            **totals,
            "bad_value_rate": round(bad / totals["unique_events"], 6) if totals["unique_events"] else 0,
            "duplicate_rate": round(totals["duplicate_events"] / totals["observed_events"], 6) if totals["observed_events"] else 0,
        }
        result.append({
            "type": "summary",
            "quality_totals": quality,
            "input_records": self.input_records,
            "accepted_records": self.accepted_records,
            "late_records": self.late_records,
            "invalid_records": self.invalid_records,
            "windows_emitted": self.closed_windows,
            "alerted_windows": self.alerted_windows,
            "watermark": iso(self.watermark) if self.watermark is not None else None,
        })
        return result
