from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from streamquality.core import Config, Monitor, parse_timestamp
from streamquality.__main__ import run


def event(event_id: str, seconds: int, value=42, source="pump-a"):
    minute, sec = divmod(seconds, 60)
    return {
        "event_id": event_id,
        "source": source,
        "timestamp": f"2026-01-01T12:{minute:02d}:{sec:02d}Z",
        "value": value,
    }


class EventTimeTests(unittest.TestCase):
    def test_out_of_order_accepted_until_window_closes(self):
        monitor = Monitor(Config(allowed_lateness_seconds=15))
        self.assertEqual(monitor.ingest(event("a1", 20)), [])
        self.assertEqual(monitor.ingest(event("a2", 10)), [])
        self.assertEqual(monitor.ingest(event("a3", 70)), [])
        closed = monitor.ingest(event("a4", 75))
        self.assertEqual(len(closed), 1)
        self.assertEqual(closed[0]["unique_events"], 2)
        self.assertEqual(closed[0]["window_end"], "2026-01-01T12:01:00Z")
        self.assertEqual(closed[0]["close_reason"], "watermark")
        late = monitor.ingest(event("a5", 59))
        self.assertEqual(late[0]["type"], "late_event")
        # A window beginning exactly at the watermark is still open.
        self.assertEqual(monitor.ingest(event("a6", 60)), [])
        summary = monitor.finalize()[-1]
        self.assertEqual(summary["accepted_records"], 5)
        self.assertEqual(summary["late_records"], 1)

    def test_global_watermark_across_sources(self):
        monitor = Monitor(Config(allowed_lateness_seconds=0))
        monitor.ingest(event("a", 0, source="A"))
        monitor.ingest(event("b", 5, source="B"))
        records = monitor.ingest(event("x", 60, source="C"))
        self.assertEqual([r["source"] for r in records], ["A", "B"])
        self.assertEqual(monitor.ingest(event("c", 55, source="B"))[0]["type"], "late_event")

    def test_deduplication_is_per_source_per_window(self):
        monitor = Monitor()
        monitor.ingest(event("id", 6, 42, "A"))
        monitor.ingest(event("id", 8, 999, "A"))   # Duplicate should not affect value quality.
        monitor.ingest(event("id", 8, 5, "B"))
        monitor.ingest(event("id", 68, 10, "A"))
        rows = monitor.finalize()
        observed = [(r["source"], r["unique_events"], r["duplicate_events"]) for r in rows[:-1]]
        self.assertEqual(observed, [("A", 1, 1), ("B", 1, 0), ("A", 1, 0)])
        self.assertEqual(rows[0]["out_of_range_values"], 0)

    def test_invalid_envelope_does_not_move_watermark(self):
        monitor = Monitor()
        monitor.ingest(event("a", 20))
        original = monitor.watermark
        rows = monitor.ingest({"timestamp": "2099-12-31T00:00:00Z", "source": "", "event_id": "bad"})
        self.assertEqual(rows[0]["type"], "rejected")
        self.assertEqual(monitor.watermark, original)
        self.assertEqual(monitor.ingest(event("b", 17)), [])

    def test_forward_jump_guard_leaves_watermark_and_windows_intact(self):
        monitor = Monitor(Config(max_forward_jump_seconds=30))
        monitor.ingest(event("a", 20))
        original = monitor.watermark
        self.assertEqual(monitor.ingest(event("skewed", 59))[0]["type"], "rejected")
        self.assertEqual(monitor.watermark, original)
        self.assertEqual(monitor.ingest(event("b", 50)), [])
        self.assertEqual(monitor.ingest(event("c", 17)), [])
        window, summary = monitor.finalize()
        self.assertEqual(window["unique_events"], 3)
        self.assertEqual(summary["invalid_records"], 1)
        with self.assertRaises(ValueError):
            Config(max_forward_jump_seconds=0)

    def test_capacity_guard_rejects_new_state_but_allows_duplicate_and_releases_capacity(self):
        monitor = Monitor(Config(allowed_lateness_seconds=0, max_open_windows=1, max_ids_per_window=1))
        monitor.ingest(event("a", 10))
        self.assertEqual(monitor.ingest(event("b", 20))[0]["reason"], "window unique event ID capacity exceeded")
        self.assertEqual(monitor.ingest(event("c", 30, source="B"))[0]["reason"], "open window capacity exceeded")
        self.assertEqual(monitor.max_timestamp, parse_timestamp(event("a", 10)["timestamp"]))
        self.assertEqual(monitor.ingest(event("a", 11)), [])
        closed = monitor.ingest(event("d", 60, source="B"))
        self.assertEqual(closed[0]["duplicate_events"], 1)
        self.assertEqual(len(monitor.windows), 1)
        final, summary = monitor.finalize()
        self.assertEqual(final["source"], "B")
        self.assertEqual(summary["invalid_records"], 2)
        self.assertEqual(summary["accepted_records"], 3)

    def test_capacity_config_requires_positive_integer(self):
        for kwargs in ({"max_open_windows": 0}, {"max_ids_per_window": True}, {"max_ids_per_window": 1.5}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                Config(**kwargs)

    def test_timezone_equivalence_and_naive_rejection(self):
        self.assertEqual(parse_timestamp("2026-01-01T12:00:00Z"), parse_timestamp("2026-01-01T17:30:00+05:30"))
        with self.assertRaises(ValueError):
            parse_timestamp("2026-01-01T12:00:00")

    def test_finalize_is_idempotent_and_cannot_ingest_after_finish(self):
        monitor = Monitor()
        monitor.ingest(event("a", 1))
        self.assertEqual(len(monitor.finalize()), 2)
        self.assertEqual(monitor.finalize(), [])
        with self.assertRaises(RuntimeError):
            monitor.ingest(event("b", 2))

    def test_empty_stream_summary(self):
        summary, = Monitor().finalize()
        self.assertEqual(summary["windows_emitted"], 0)
        self.assertIsNone(summary["watermark"])


class QualityTests(unittest.TestCase):
    def test_quality_metrics_and_alerts(self):
        monitor = Monitor(Config(bad_value_rate_threshold=0.3, duplicate_rate_threshold=0.1))
        for i, value in enumerate([20, 40, None, "bad", True, 120, float("inf"), float("nan")]):
            monitor.ingest(event(f"id{i}", i, value))
        monitor.ingest(event("id1", 20, 100))
        window, summary = monitor.finalize()
        self.assertEqual(window["valid_values"], 2)
        self.assertEqual(window["mean_valid_value"], 30)
        self.assertEqual(window["min_valid_value"], 20)
        self.assertEqual(window["max_valid_value"], 40)
        self.assertEqual(window["missing_values"], 1)
        self.assertEqual(window["invalid_values"], 4)
        self.assertEqual(window["out_of_range_values"], 1)
        self.assertEqual(window["observed_events"], 9)
        self.assertEqual(window["bad_value_rate"], 0.75)
        self.assertEqual(window["duplicate_rate"], 0.111111)
        self.assertEqual(window["alerts"], ["bad_value_rate", "duplicate_rate"])
        self.assertEqual(summary["alerted_windows"], 1)

    def test_summary_uses_weighted_totals_across_watermark_and_final_flush(self):
        monitor = Monitor(Config(allowed_lateness_seconds=0))
        monitor.ingest(event("a", 1, None))
        monitor.ingest(event("a", 2, None))
        monitor.ingest(event("b", 60, 50))
        monitor.ingest(event("c", 61, 40))
        monitor.ingest(event("d", 62, 30))
        monitor.ingest(event("late", 5))
        monitor.ingest([])
        _, summary = monitor.finalize()
        self.assertEqual(summary["accepted_records"], 5)
        self.assertEqual(summary["late_records"], 1)
        self.assertEqual(summary["invalid_records"], 1)
        totals = summary["quality_totals"]
        self.assertEqual(totals["observed_events"], 5)
        self.assertEqual(totals["unique_events"], 4)
        self.assertEqual(totals["duplicate_events"], 1)
        self.assertEqual(totals["missing_values"], 1)
        self.assertEqual(totals["valid_values"], 3)
        self.assertEqual(totals["bad_value_rate"], 0.25)
        self.assertEqual(totals["duplicate_rate"], 0.2)
        self.assertEqual(Monitor().finalize()[0]["quality_totals"]["bad_value_rate"], 0)

    def test_minimum_sample_and_strict_threshold(self):
        monitor = Monitor(Config(min_events_for_alert=2, bad_value_rate_threshold=0.5))
        monitor.ingest(event("one", 0, None))
        monitor.ingest(event("two", 1, 1))
        result = monitor.finalize()[0]
        self.assertEqual(result["alerts"], [])
        monitor = Monitor(Config(min_events_for_alert=2))
        monitor.ingest(event("one", 0, None))
        self.assertEqual(monitor.finalize()[0]["alerts"], [])

    def test_config_validation(self):
        for params in (
            {"window_seconds": 0}, {"allowed_lateness_seconds": -1},
            {"min_value": 100, "max_value": 0}, {"bad_value_rate_threshold": 1.1},
            {"min_events_for_alert": 1.5}, {"min_value": float("inf")},
        ):
            with self.subTest(params=params), self.assertRaises(ValueError):
                Config(**params)

    def test_unparseable_json_counted_no_watermark_advance(self):
        source = io.StringIO("not-json\n" + json.dumps(event("x", 1, 5)) + "\n")
        output = io.StringIO()
        self.assertTrue(run(source, output, Config()))
        rows = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual(rows[0]["type"], "rejected")
        self.assertEqual(rows[0]["line"], 1)
        self.assertEqual(rows[-1]["input_records"], 2)
        self.assertEqual(rows[-1]["invalid_records"], 1)
        self.assertEqual(rows[-1]["accepted_records"], 1)

    def test_duplicate_json_keys_are_rejected_at_any_depth(self):
        valid = json.dumps(event("x", 1, 5))
        ambiguous = [
            '{"event_id":"one","event_id":"two","source":"A","timestamp":"2099-12-31T23:00:00Z"}',
            '{"event_id":"one","source":"A","timestamp":"2099-12-31T23:00:00Z","value":{"a":1,"a":2}}',
        ]
        output = io.StringIO()
        self.assertTrue(run(io.StringIO("\n".join([*ambiguous, valid])), output, Config()))
        rows = [json.loads(line) for line in output.getvalue().splitlines()]
        self.assertEqual([r["type"] for r in rows], ["rejected", "rejected", "window", "summary"])
        self.assertEqual(rows[-1]["accepted_records"], 1)

    def test_cli_gates_and_prevents_input_overwrite(self):
        valid = json.dumps(event("x", 1, 5)) + "\n"
        cmd = [sys.executable, "-m", "streamquality", "-", "--fail-on-issues"]
        clean = subprocess.run(cmd, input=valid, text=True, capture_output=True)
        self.assertEqual(clean.returncode, 0, clean.stderr)
        bad = subprocess.run(cmd, input="garbage\n", text=True, capture_output=True)
        self.assertEqual(bad.returncode, 2)
        self.assertEqual(json.loads(bad.stdout.splitlines()[-1])["invalid_records"], 1)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "input.jsonl"
            path.write_text(valid)
            proc = subprocess.run(
                [sys.executable, "-m", "streamquality", str(path), "-o", str(path)],
                text=True, capture_output=True,
            )
            self.assertEqual(proc.returncode, 2)
            self.assertEqual(path.read_text(), valid)


class SafeOutputTests(unittest.TestCase):
    def test_hardlinked_output_cannot_alias_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "input.jsonl"
            dst = Path(tmp) / "alias.jsonl"
            valid = json.dumps(event("x", 1))
            src.write_text(valid, encoding="utf-8")
            os.link(src, dst)
            proc = subprocess.run([sys.executable, "-m", "streamquality", str(src), "-o", str(dst)],
                                  capture_output=True)
            self.assertEqual(proc.returncode, 2)
            self.assertEqual(src.read_text(), valid)

    def test_atomic_report_preserves_existing_output_on_decode_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = Path(tmp) / "input.jsonl"
            dst = Path(tmp) / "output.jsonl"
            src.write_bytes((json.dumps(event("x", 1)) + "\n").encode() * 1000 + b"\xff")
            dst.write_text("previous report")
            args = [sys.executable, "-m", "streamquality", str(src), "-o", str(dst)]
            self.assertEqual(subprocess.run(args, capture_output=True).returncode, 2)
            self.assertEqual(dst.read_text(), "previous report")
            self.assertEqual(list(Path(tmp).glob(".streamquality-*")), [])
            src.write_text("malformed\n")
            proc = subprocess.run([*args, "--fail-on-issues"], capture_output=True)
            self.assertEqual(proc.returncode, 2)
            rows = list(map(json.loads, dst.read_text().splitlines()))
            self.assertEqual(rows[-1]["type"], "summary")
            self.assertEqual(rows[-1]["invalid_records"], 1)


if __name__ == "__main__":
    unittest.main()
