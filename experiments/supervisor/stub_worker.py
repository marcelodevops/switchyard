#!/usr/bin/env python3
"""Harmless local stub worker for supervisor experiments.

It never calls a model, a network service or an AI CLI.  It only prints lines,
optionally spawns one descendant in its own process group, and optionally
records its launch in a marker file so tests can prove "no replay happened".
"""
from __future__ import annotations

import os
import sys

# Avoid shadowing Python stdlib modules (e.g. operator.py in this directory)
# when stub_worker.py is executed directly as a script.
_HERE = os.path.dirname(os.path.abspath(__file__))
if sys.path and os.path.abspath(sys.path[0]) == _HERE:
    sys.path.pop(0)

import argparse
from pathlib import Path
import signal
import subprocess
import time


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prompt", default="")
    parser.add_argument("--lines", type=int, default=3)
    parser.add_argument("--interval", type=float, default=0.05)
    parser.add_argument("--hold", type=float, default=0.0,
                        help="keep running after the last line (seconds)")
    parser.add_argument("--exit-code", type=int, default=0)
    parser.add_argument("--marker", type=Path, default=None,
                        help="append one line per launch: pid, pgid, timestamp")
    parser.add_argument("--descendant-file", type=Path, default=None,
                        help="record the pid of a spawned descendant")
    parser.add_argument("--ignore-sigterm", action="store_true")
    parser.add_argument("--ignore-sigterm-descendant", action="store_true")
    args = parser.parse_args()

    if args.ignore_sigterm:
        signal.signal(signal.SIGTERM, lambda *_: None)

    if args.marker is not None:
        args.marker.parent.mkdir(parents=True, exist_ok=True)
        with args.marker.open("a") as stream:
            stream.write(f"{os.getpid()} {os.getpgrp()} {time.time():.3f}\n")
            stream.flush()

    if args.descendant_file is not None:
        code = (
            "import os,signal,time\n"
            "if %r:\n"
            "    signal.signal(signal.SIGTERM, lambda *_: None)\n"
            "time.sleep(60)\n"
        ) % bool(args.ignore_sigterm_descendant)
        child = subprocess.Popen([sys.executable, "-c", code])
        args.descendant_file.write_text(str(child.pid))

    print(f"stub started pid={os.getpid()} pgid={os.getpgrp()}", flush=True)
    for index in range(args.lines):
        print(f"line-{index} prompt={args.prompt}", flush=True)
        time.sleep(args.interval)
    if args.hold:
        time.sleep(args.hold)
    print("stub finished", flush=True)
    return args.exit_code


if __name__ == "__main__":
    raise SystemExit(main())
