"""Run a JSONL telemetry stream through the quality monitor."""
from __future__ import annotations

import argparse
from contextlib import contextmanager, nullcontext
import json
import os
from pathlib import Path
import sys
import tempfile
from typing import TextIO

from .core import Config, Monitor


def reject_json_constant(value: str) -> None:
    raise ValueError(f"invalid JSON constant: {value}")


def unique_object(pairs: list[tuple[str, object]]) -> dict:
    """Reject ambiguous objects rather than silently trusting the last value."""
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON object key")
        result[key] = value
    return result


def run(source: TextIO, output: TextIO, config: Config) -> bool:
    monitor = Monitor(config)

    def emit(record: dict) -> None:
        print(json.dumps(record, ensure_ascii=False, allow_nan=False), file=output, flush=True)

    for line_number, line in enumerate(source, start=1):
        if not line.strip():
            continue
        try:
            event = json.loads(line, parse_constant=reject_json_constant, object_pairs_hook=unique_object)
        except (ValueError, RecursionError):
            emit(monitor.invalid_json(line_number))
            continue
        for record in monitor.ingest(event, line_number):
            emit(record)
    for record in monitor.finalize():
        emit(record)
    return bool(monitor.alerted_windows or monitor.invalid_records or monitor.late_records)


@contextmanager
def atomic_output(path: Path):
    """Publish complete file reports only; leave existing output intact on error."""
    if path.is_symlink() or (path.exists() and not path.is_file()):
        raise ValueError("output path must be a regular file, not a symlink or special file")
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                         prefix=".streamquality-", delete=False) as output:
            temporary = Path(output.name)
            yield output
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", help="JSONL path, or '-' for stdin")
    parser.add_argument("--output", "-o", default="-", help="JSONL output path (default: stdout)")
    parser.add_argument("--window-seconds", type=int, default=60)
    parser.add_argument("--lateness-seconds", type=int, default=15)
    parser.add_argument("--min-value", type=float, default=0)
    parser.add_argument("--max-value", type=float, default=100)
    parser.add_argument("--bad-value-threshold", type=float, default=0.2)
    parser.add_argument("--duplicate-threshold", type=float, default=0.1)
    parser.add_argument("--min-events", type=int, default=3)
    parser.add_argument("--max-forward-jump-seconds", type=int, help="reject excessive forward event-time jumps after first event")
    parser.add_argument("--max-open-windows", type=int, help="cap active source/window groups")
    parser.add_argument("--max-ids-per-window", type=int, help="cap distinct IDs per active window")
    parser.add_argument("--fail-on-issues", action="store_true", help="exit 2 if alerts or rejected/late records occurred")
    args = parser.parse_args(argv)
    try:
        config = Config(
            args.window_seconds, args.lateness_seconds, args.min_value, args.max_value,
            args.bad_value_threshold, args.duplicate_threshold, args.min_events, args.max_forward_jump_seconds, args.max_open_windows, args.max_ids_per_window,
        )
        if args.input != "-" and args.output != "-":
            input_path, output_path = Path(args.input), Path(args.output)
            if input_path.resolve() == output_path.resolve() or (
                output_path.exists() and input_path.exists() and input_path.samefile(output_path)
            ):
                raise ValueError("input and output paths must differ")
        with (
            nullcontext(sys.stdin) if args.input == "-" else open(args.input, encoding="utf-8")
        ) as source, (
            nullcontext(sys.stdout) if args.output == "-" else atomic_output(Path(args.output))
        ) as output:
            issues = run(source, output, config)
        return 2 if args.fail_on_issues and issues else 0
    except (ValueError, OSError, UnicodeError) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
