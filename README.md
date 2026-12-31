# Event Quality Monitor

A compact, dependency-free Python tool for checking telemetry quality as JSON Lines events arrive, including late and out-of-order data. Use it to replay a data feed, detect window-level value and duplicate anomalies, and produce machine-readable quality reports before loading data into a warehouse.

**Portfolio prototype** · Python 3.10+ · no cloud account or API key required

## What it does

- Groups measurements by source and fixed-size **event-time tumbling windows**.
- Uses a **monotonic watermark** to finalize old windows while tolerating out-of-order input.
- Counts null/missing, malformed and out-of-range measurements; deduplicates within one source/window.
- Computes valid-value mean, min and max, plus quality rates and threshold alerts.
- Emits window reports, late-event notices, rejected envelopes, and an overall audit summary as JSONL.
- Reads a file or stdin, writes stdout or an output file, and optionally exits nonzero if quality issues occur.

## Quick start

Clone this repository, then run the synthetic demo from its root:

```sh
python -m streamquality data/demo.jsonl
```

No dependency installation is needed. Optional local package installation:

```sh
python -m pip install .
streamquality data/demo.jsonl
```

Stream from another process or use the monitor as a data-quality gate:

```sh
cat data/demo.jsonl | python -m streamquality - --window-seconds 60 \
  --lateness-seconds 15 --min-value 0 --max-value 100 \
  --bad-value-threshold 0.2 --duplicate-threshold 0.1 \
  --min-events 3 --fail-on-issues
```

The demo intentionally contains quality issues, so this last command exits with status 2. By default the command reports issues but returns status 0 on a successful run. Use `--output path.jsonl` to atomically replace a regular-file report once processing completes (including a completed run with quality-gate exit 2). Failed input/output processing leaves any previous report intact. Input aliases, output symlinks and special files are rejected. Use stdout for incremental streaming; file output is published only at end-of-input.

## Input contract

One JSON object per line:

```json
{"event_id":"reading-001","source":"pump-a","timestamp":"2026-01-01T12:00:05Z","value":42}
```

| Field | Required | Meaning |
|---|---|---|
| `event_id` | Yes | Nonblank event identifier |
| `source` | Yes | Nonblank producer or sensor identifier |
| `timestamp` | Yes | ISO 8601 with explicit timezone, normalized to UTC |
| `value` | No | Numeric measurement; omitted or JSON null is missing |

Duplicate JSON object keys (including nested objects) are rejected to avoid ambiguous envelopes. An invalid envelope or malformed JSON produces a rejection record and is not allowed to advance event time. A valid envelope with an invalid measurement is counted in its window, so bad measurements remain visible. Boolean values are not treated as measurements.

## Architecture

```text
JSONL file / stdin
        |
   parse & validate envelope ───────────► rejected event
        |
   global monotonic watermark ─────────► late event
        |
   source + event-time tumbling window
        |
   first-seen ID / measurement checks
        |
   final report + anomaly thresholds
        |
   JSONL sink + audit summary
```

The global watermark is the maximum timestamp of all accepted envelopes minus allowed lateness, measured in seconds. For a window `[start, end)`, the monitor closes and removes it when `end <= watermark`. Incoming records targeting such windows are dropped, independently of whether that particular source has been seen.

An out-of-order record is accepted if its window remains open, even when its timestamp alone is below the watermark. Records whose windows have ended are never re-added. End-of-input flushes any remaining nonempty windows, marked `end_of_input` rather than `watermark`. For a continuously open input pipe, the monitor waits for subsequent valid events to advance the watermark.

The default window is 60 seconds and lateness allowance is 15 seconds. First-seen deduplication scope is `source + window + event_id`. A duplicate adds to the observed count but doesn't affect the unique measurement data. If an ID is reused in another window, it is a separate observation.

**Quality formulas:**

- Bad-value rate = (missing + invalid + out-of-range) / unique events.
- Duplicate rate = duplicate records / observed records.
- Alerts use strict greater-than threshold; the minimum sample size applies to the corresponding denominator.
- Mean/min/max are calculated only over valid, in-range numeric measurements.
- The final summary includes `quality_totals` across all emitted windows (including earlier watermark closures), with rates calculated from globally summed numerators and denominators, not an average of per-window rates. Rejected and late records stay in separate summary counters.

## Demo output and interpretation

The synthetic feed uses two fictitious pumps. It includes a null, an out-of-range value, a duplicate ID, an out-of-order reading, a late reading, a malformed envelope, and malformed JSON. The first pump window is reported as unhealthy:

```json
{
  "source": "pump-a",
  "window_start": "2026-01-01T12:00:00Z",
  "window_end": "2026-01-01T12:01:00Z",
  "observed_events": 4,
  "unique_events": 3,
  "bad_value_rate": 0.666667,
  "duplicate_rate": 0.25,
  "alerts": ["bad_value_rate", "duplicate_rate"]
}
```

The actual output contains additional fields, separate report lines for other windows and a summary. In particular, the earlier out-of-order reading is included before the watermark advances. The late reading is reported but does not change finalized statistics.

## Tests

```sh
python -m unittest discover -s tests -v
```

Tests cover watermark boundaries, cross-source behavior, deduplication scope, malformed records, threshold semantics, numerical metrics, UTC normalization, finalization, CLI gating and output-path protection. GitHub Actions configuration is included for Python 3.10 and 3.12; actual CI job status depends on the repository settings.

## Files

```text
streamquality/core.py       quality engine and event-time state
streamquality/__main__.py   command-line streaming pipeline
data/demo.jsonl             deliberately imperfect synthetic fixture
tests/test_monitor.py       unit and CLI integration checks
.github/workflows/ci.yml    automated test configuration
pyproject.toml              optional package metadata
```

## Limitations and next steps

- Single Python process, in-memory state; no broker, checkpoint/recovery, partitioning, exactly-once transport or persistent dead-letter queue.
- The watermark is shared across sources; a fast source can close a slow source's windows. A future version could use partition watermarks with idle-source detection.
- Exact deduplication state grows with unique IDs and active source/window groups. Optional `--max-open-windows N` and `--max-ids-per-window N` limit those counts; new state exceeding them is rejected (without advancing the watermark), while duplicates already retained remain observable. Naturally closing windows release capacity. These bounded counts do not limit string sizes or memory bytes, and rejected data cannot be replayed automatically.
- Optional `--max-forward-jump-seconds N` rejects event timestamps more than N seconds ahead of the latest accepted event, without shifting the watermark. It is disabled by default and does not validate the first timestamp or wall-clock skew; it can reject legitimate gaps, so choose N based on the feed cadence.
- Threshold alerts are deterministic rules, not learned anomaly detection. Measurements are synthetic, and there are no production-scale performance claims.
- Blank lines are ignored. Payloads are expected to be reasonably sized and untrusted producers are not authenticated in this demo.

## Development note

This repository is an AI-assisted portfolio prototype, built with OpenAI coding assistance. The demo events are fabricated solely to illustrate monitor behavior and do not represent real customers or production telemetry.
