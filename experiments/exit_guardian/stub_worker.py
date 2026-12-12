#!/usr/bin/env python3
"""Harmless local stub worker for exit-evidence experiments.

It never calls a model, a network service or an AI CLI.  It writes lines, can
make its output lifecycle deliberately misleading (close stdout/stderr, then
keep running), can die by signal, and records the pids that prove a job was
launched exactly once.
"""
from __future__ import annotations

import argparse
import os
from pathlib import Path
import sys
import time


def _append(path: Path | None, line: str) -> None:
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as stream:
        stream.write(line + "\n")
        stream.flush()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lines", type=int, default=2)
    parser.add_argument("--interval", type=float, default=0.05)
    parser.add_argument("--hold", type=float, default=0.0,
                        help="keep running after the lines (seconds)")
    parser.add_argument("--exit-code", type=int, default=0)
    parser.add_argument("--signal", type=int, default=None,
                        help="kill this process with this signal instead of exiting")
    parser.add_argument("--marker", type=Path, default=None,
                        help="append one line per launch: pid, pgid, timestamp")
    parser.add_argument("--progress", type=Path, default=None,
                        help="append one line per output iteration")
    parser.add_argument("--close-early", action="store_true",
                        help="close stdout and stderr before the hold")
    parser.add_argument("--ready", type=Path, default=None,
                        help="written after output is closed (proves closure)")
    args = parser.parse_args()

    _append(args.marker, f"{os.getpid()} {os.getpgrp()} {time.time():.3f}")
    print(f"stub started pid={os.getpid()} pgid={os.getpgrp()}", flush=True)
    for index in range(args.lines):
        print(f"line-{index}", flush=True)
        _append(args.progress, f"tick {index} {time.time():.3f}")
        time.sleep(args.interval)

    if args.close_early:
        # Mimic a worker (or an output layer) that closes its streams long
        # before the process is done: a collector sees EOF here, but nothing
        # about the worker's outcome has been decided.
        sys.stdout.flush()
        sys.stderr.flush()
        os.close(1)
        os.close(2)
        if args.ready is not None:
            args.ready.write_text(f"{os.getpid()} closed\n")
    if args.hold:
        time.sleep(args.hold)
    if not args.close_early:
        print("stub finished", flush=True)
    if args.signal is not None:
        os.kill(os.getpid(), args.signal)
        time.sleep(5)  # unreachable unless the signal is handled
    return args.exit_code


if __name__ == "__main__":
    raise SystemExit(main())
