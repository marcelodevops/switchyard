"""Real-process acceptance tests for crash-independent output capture."""
from __future__ import annotations

import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

import pytest

from experiments.crash_independent_output import runtime
from experiments.crash_independent_output.spool import BoundedSpool

ROOT = Path(__file__).resolve().parents[3]
CLI = "experiments.crash_independent_output"


def _env() -> dict[str, str]:
    return {**os.environ, "PYTHONPATH": str(ROOT)}


def _write_worker(path: Path, body: str) -> Path:
    path.write_text(
        "import pathlib, sys, time\n"
        "ctl = pathlib.Path(sys.argv[1])\n"
        "def wait(name):\n"
        "    target = ctl / name\n"
        "    while not target.exists():\n"
        "        time.sleep(0.005)\n"
        + body,
        encoding="utf-8",
    )
    return path


def _wait_for(predicate, timeout: float = 20.0, message: str = "condition"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(0.02)
    raise AssertionError(f"timed out waiting for {message} (last={last!r})")


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _kill(pid: int) -> None:
    try:
        os.killpg(pid, signal.SIGKILL)
    except OSError:
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass


def _start_supervisor(
    spool: Path, job_id: str, max_bytes: int, worker: Path, ctl: Path
) -> subprocess.Popen:
    proc = subprocess.Popen(
        [
            sys.executable,
            "-P",
            "-m",
            CLI,
            "--spool-dir",
            str(spool),
            "run",
            "--job-id",
            job_id,
            "--max-bytes",
            str(max_bytes),
            "--",
            sys.executable,
            "-P",
            str(worker),
            str(ctl),
        ],
        cwd=str(ROOT),
        env=_env(),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    try:
        # The record is visible as `launching` before the PIDs are written, so
        # wait for the `launched` transition rather than just for the file.
        def _launched() -> dict | None:
            try:
                record = runtime.status(job_id, spool_dir=spool)
            except runtime.LaunchError:
                return None
            return record if record.get("state") == "launched" else None

        _wait_for(_launched, timeout=15, message="launched job record")
    except Exception:
        proc.kill()
        proc.wait(timeout=5)
        raise
    return proc


def _cli_read(spool: Path, job_id: str) -> dict:
    out = subprocess.check_output(
        [
            sys.executable,
            "-P",
            "-m",
            CLI,
            "--spool-dir",
            str(spool),
            "read",
            "--job-id",
            job_id,
        ],
        cwd=str(ROOT),
        env=_env(),
        text=True,
        timeout=30,
    )
    return json.loads(out)


def test_output_before_during_and_after_supervisor_sigkill(tmp_path: Path) -> None:
    """The worker survives SIGKILL, keeps writing, and output is readable on restart."""
    spool = tmp_path / "spool"
    ctl = tmp_path / "ctl"
    ctl.mkdir()
    worker = _write_worker(
        tmp_path / "worker.py",
        "print('PHASE:before', flush=True)\n"
        "(ctl / 'before.done').write_text('1')\n"
        "wait('go-during')\n"
        "(ctl / 'during.start').write_text('1')\n"
        "block = 'D' * 16384\n"
        "for _ in range(20):\n"
        "    sys.stdout.write(block)\n"
        "sys.stdout.flush()\n"
        "(ctl / 'during.done').write_text('1')\n"
        "wait('go-after')\n"
        "print('PHASE:after', flush=True)\n",
    )

    job_id = "crash-job"
    sup = _start_supervisor(spool, job_id, 1024 * 1024, worker, ctl)
    record = runtime.status(job_id, spool_dir=spool)
    worker_pid = int(record["worker_pid"])
    collector_pid = int(record["collector_pid"])
    try:
        _wait_for(
            lambda: "PHASE:before" in runtime.read_all(job_id, spool_dir=spool)[0],
            message="pre-crash output",
        )
        assert runtime.metadata(job_id, spool_dir=spool)["finalized"] is False

        sup.kill()
        sup.wait(timeout=5)
        assert sup.poll() is not None
        assert _alive(worker_pid), "worker must survive supervisor SIGKILL"

        (ctl / "go-during").write_text("1")
        _wait_for(
            lambda: (ctl / "during.done").exists(),
            message="worker to finish writing 320 KiB while supervisor is dead",
        )

        # Capture continued with no supervisor alive, well past the ~64 KiB pipe
        # buffer. Without an independent reader this write would block and the
        # marker above would never appear. The marker is written by the worker,
        # so wait for the collector to finish storing those bytes before reading
        # (the worker can outrun the collector by a pipe buffer or two).
        expected_during = len(b"PHASE:before\n") + 20 * 16384
        _wait_for(
            lambda: runtime.metadata(job_id, spool_dir=spool)["total_bytes"]
            == expected_during,
            message="collector to store all output written while the supervisor was dead",
        )
        assert sup.poll() is not None
        text, meta = runtime.read_all(job_id, spool_dir=spool)
        assert text.count("D") == 20 * 16384
        assert meta["finalized"] is False, "supervisor death must not finalize output"
        assert meta["truncated"] is False
        assert meta["dropped_bytes"] == 0

        # A fresh process reads the same state: this is the restart path.
        restarted = _cli_read(spool, job_id)
        assert "PHASE:before" in restarted["text"]
        assert restarted["total_bytes"] == meta["total_bytes"]
        assert restarted["finalized"] is False

        (ctl / "go-after").write_text("1")
        _wait_for(
            lambda: runtime.metadata(job_id, spool_dir=spool)["finalized"],
            message="collector to finalize on worker EOF",
        )

        text, meta = runtime.read_all(job_id, spool_dir=spool)
        assert meta["finalized"] is True
        assert text.count("PHASE:before") == 1
        assert text.count("PHASE:after") == 1
        assert text.index("PHASE:before") < text.index("D" * 64) < text.index("PHASE:after")
        assert text.count("D") == 20 * 16384
        assert meta["total_bytes"] == len(text.encode("utf-8"))
        assert _wait_for(lambda: not _alive(worker_pid), message="worker exit")

        final = _cli_read(spool, job_id)
        assert final["finalized"] is True
        assert final["total_bytes"] == meta["total_bytes"]
    finally:
        if sup.poll() is None:
            sup.kill()
            sup.wait(timeout=5)
        _kill(worker_pid)
        _kill(collector_pid)


def test_output_exceeding_cap_is_bounded_truncated_and_utf8_safe(tmp_path: Path) -> None:
    spool = tmp_path / "spool"
    ctl = tmp_path / "ctl"
    ctl.mkdir()
    payload_expr = "b'A' * 998 + '\\U0001F680'.encode('utf-8') + b'B' * 200_000"
    worker = _write_worker(
        tmp_path / "worker_cap.py",
        f"sys.stdout.buffer.write({payload_expr})\n"
        "sys.stdout.buffer.flush()\n"
        "(ctl / 'done').write_text('1')\n",
    )
    job_id = "cap-job"
    launch = runtime.launch(
        job_id,
        [sys.executable, "-P", str(worker), str(ctl)],
        spool_dir=spool,
        max_bytes=1000,
    )
    try:
        _wait_for(
            lambda: runtime.metadata(job_id, spool_dir=spool)["finalized"],
            message="finalization after oversized worker output",
        )
        assert (ctl / "done").exists(), "collector must keep draining past the cap"
        meta = runtime.metadata(job_id, spool_dir=spool)
        total_written = 998 + 4 + 200_000
        assert meta["truncated"] is True
        assert meta["total_bytes"] == 998, "cap must trim to a UTF-8 boundary"
        assert meta["dropped_bytes"] == total_written - 998
        assert meta["invalid_utf8_bytes"] == 0
        assert (spool / f"{job_id}.log").stat().st_size == 998

        spool_obj = BoundedSpool(spool, job_id, max_bytes=1000)
        pieces = []
        offset = 0
        while True:
            chunk = spool_obj.read(offset=offset, limit=7)
            assert "\ufffd" not in chunk.text
            pieces.append(chunk.text)
            offset = chunk.next_offset
            if not chunk.has_more:
                break
        text = "".join(pieces)
        assert text == "A" * 998
        assert offset == 998
    finally:
        _kill(launch.worker_pid)
        _kill(launch.collector_pid)


def test_same_job_id_cannot_execute_or_emit_output_twice(tmp_path: Path) -> None:
    spool = tmp_path / "spool"
    ctl = tmp_path / "ctl"
    ctl.mkdir()
    worker = _write_worker(
        tmp_path / "worker_once.py",
        "print('ONCE', flush=True)\n"
        "time.sleep(0.2)\n",
    )
    job_id = "once-job"
    launch = runtime.launch(
        job_id,
        [sys.executable, "-P", str(worker), str(ctl)],
        spool_dir=spool,
        max_bytes=4096,
    )
    try:
        with pytest.raises(runtime.LaunchError):
            runtime.launch(
                job_id,
                [sys.executable, "-P", str(worker), str(ctl)],
                spool_dir=spool,
                max_bytes=4096,
            )

        # A restarted supervisor attempting to relaunch the same id is refused
        # by the CLI as well.
        again = subprocess.run(
            [
                sys.executable,
                "-P",
                "-m",
                CLI,
                "--spool-dir",
                str(spool),
                "run",
                "--job-id",
                job_id,
                "--max-bytes",
                "4096",
                "--",
                sys.executable,
                "-P",
                str(worker),
                str(ctl),
            ],
            cwd=str(ROOT),
            env=_env(),
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert again.returncode == 2, again.stderr
        assert "refusing duplicate execution" in again.stdout

        _wait_for(
            lambda: runtime.metadata(job_id, spool_dir=spool)["finalized"],
            message="finalization",
        )
        text, meta = runtime.read_all(job_id, spool_dir=spool)
        assert text.count("ONCE") == 1
        assert meta["total_bytes"] == len("ONCE\n")
        assert len(list((spool / "jobs").glob("*.json"))) == 1
    finally:
        _kill(launch.worker_pid)
        _kill(launch.collector_pid)


def test_only_one_collector_can_write_a_job_spool(tmp_path: Path) -> None:
    spool = tmp_path / "spool"
    spool_obj = BoundedSpool(spool, "locked-job", max_bytes=4096)
    fd = os.open(spool_obj.lock_path(), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        proc = subprocess.run(
            [
                sys.executable,
                "-P",
                "-m",
                f"{CLI}.collector",
                "--spool-dir",
                str(spool),
                "--job-id",
                "locked-job",
                "--max-bytes",
                "4096",
            ],
            cwd=str(ROOT),
            env=_env(),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert proc.returncode == 4, proc.stderr
        assert "already owns job" in proc.stderr
        assert not (spool / "locked-job.meta.json").exists()
    finally:
        os.close(fd)


def test_spool_carries_a_split_utf8_character_across_appends(tmp_path: Path) -> None:
    spool = BoundedSpool(tmp_path / "spool", "utf8-job", max_bytes=4096)
    emoji = "\U0001F680".encode("utf-8")
    spool.append(b"hello " + emoji[:2])
    spool.append(emoji[2:] + b" world")
    spool.finalize()
    text, meta = spool.read(offset=0), spool.metadata()
    assert text.text == "hello \U0001F680 world"
    assert "\ufffd" not in text.text
    assert meta["finalized"] is True
    assert meta["invalid_utf8_bytes"] == 0


def _assert_carry_bounded(spool: BoundedSpool) -> None:
    # An incomplete UTF-8 sequence is at most 3 bytes long.
    assert len(spool._carry) <= 3, len(spool._carry)


# --- malformed UTF-8 regression coverage ---------------------------------


def test_malformed_continuation_chunks_do_not_grow_the_carry(tmp_path: Path) -> None:
    """Defect reproduction: 4 MiB of continuation bytes used to stay in _carry."""
    spool = BoundedSpool(tmp_path / "spool", "malformed-job", max_bytes=1000)
    chunk = b"\x80" * 65_536
    received = 0
    for _ in range(64):  # 4 MiB of invalid continuation bytes
        spool.append(chunk)
        received += len(chunk)
        _assert_carry_bounded(spool)

    meta = spool.metadata()
    assert meta["total_bytes"] == 0
    assert not spool.log_path().exists(), "invalid bytes must never be stored"
    assert meta["invalid_utf8_bytes"] == received == 4 * 1024 * 1024
    assert meta["dropped_bytes"] == 0
    assert meta["truncated"] is False
    assert meta["finalized"] is False


def test_repeated_malformed_chunks_keep_cap_and_accounting(tmp_path: Path) -> None:
    """Interleaved invalid bytes must not consume the cap or skew dropped bytes."""
    spool = BoundedSpool(tmp_path / "spool", "mixed-job", max_bytes=1000)
    received = 0
    for _ in range(32):
        spool.append(b"\x80" * 4096)
        received += 4096
        assert spool.metadata()["total_bytes"] == 0
        _assert_carry_bounded(spool)

    spool.append(b"A" * 900)
    received += 900
    spool.append(b"B" * 200 + b"\xff" * 8)
    received += 208
    _assert_carry_bounded(spool)

    meta = spool.metadata()
    assert meta["total_bytes"] == 1000
    assert meta["truncated"] is True
    # 4 MiB + 8 rejected bytes are invalid, never dropped-by-cap.
    assert meta["invalid_utf8_bytes"] == 32 * 4096 + 8
    assert meta["dropped_bytes"] == 100  # 200 B's minus the 100 bytes over cap
    assert received == (
        meta["total_bytes"] + meta["dropped_bytes"] + meta["invalid_utf8_bytes"]
    )

    spool.finalize()
    chunk = spool.read(offset=0, limit=4096)
    assert chunk.text == "A" * 900 + "B" * 100
    assert chunk.finalized is True


def test_invalid_leading_and_continuation_bytes_are_classified(tmp_path: Path) -> None:
    spool = BoundedSpool(tmp_path / "spool", "invalid-job", max_bytes=64)

    # Orphan continuation byte before ASCII.
    spool.append(b"\x80leading")
    assert spool.metadata()["invalid_utf8_bytes"] == 1

    # Overlong leads and an out-of-range lead are each one invalid byte.
    spool.append(b"\xc0\xc1\xfe")
    assert spool.metadata()["invalid_utf8_bytes"] == 4

    # Valid lead + one valid continuation, then a bad one: maximal subpart only.
    spool.append(b"\xe2\x82A")
    assert spool.metadata()["invalid_utf8_bytes"] == 6

    # Surrogate half: lead rejected as a subpart, continuations as orphans.
    spool.append(b"\xed\xa0\x80")
    assert spool.metadata()["invalid_utf8_bytes"] == 9
    _assert_carry_bounded(spool)

    spool.finalize()
    chunk = spool.read(offset=0)
    assert chunk.text == "leadingA"
    meta = spool.metadata()
    assert meta["invalid_utf8_bytes"] == 9
    assert meta["total_bytes"] == len(b"leadingA")
    assert meta["dropped_bytes"] == 0


def test_split_character_survives_invalid_neighbours(tmp_path: Path) -> None:
    spool = BoundedSpool(tmp_path / "spool", "carry-job", max_bytes=4096)
    emoji = "\U0001F680".encode("utf-8")

    spool.append(b"\x80\x80" + emoji[:2])
    _assert_carry_bounded(spool)
    assert spool.metadata()["total_bytes"] == 0

    spool.append(emoji[2:] + b"\xffok")
    _assert_carry_bounded(spool)
    spool.finalize()

    chunk = spool.read(offset=0)
    assert chunk.text == "\U0001F680ok"
    assert "\ufffd" not in chunk.text
    meta = spool.metadata()
    assert meta["invalid_utf8_bytes"] == 3  # two orphan continuations + 0xFF
    assert meta["total_bytes"] == len(emoji) + len(b"ok")
    assert meta["truncated"] is False


def test_truncated_carry_is_counted_as_invalid_at_finalize(tmp_path: Path) -> None:
    spool = BoundedSpool(tmp_path / "spool", "dangling-job", max_bytes=64)
    spool.append(b"ok\xf0\x9f")
    _assert_carry_bounded(spool)
    spool.finalize()
    meta = spool.metadata()
    assert meta["total_bytes"] == 2
    assert meta["invalid_utf8_bytes"] == 2
    assert meta["dropped_bytes"] == 0
    assert spool.read(offset=0).text == "ok"


def test_collector_drains_malformed_output_past_the_cap(tmp_path: Path) -> None:
    """A real worker writing 4 MiB of invalid bytes must still be drained."""
    spool = tmp_path / "spool"
    ctl = tmp_path / "ctl"
    ctl.mkdir()
    worker = _write_worker(
        tmp_path / "worker_malformed.py",
        "sys.stdout.buffer.write(b'\\x80' * (8192 * 512))\n"
        "sys.stdout.buffer.write(b'A' * 2000)\n"
        "sys.stdout.buffer.flush()\n"
        "(ctl / 'done').write_text('1')\n",
    )
    job_id = "malformed-run"
    launch = runtime.launch(
        job_id,
        [sys.executable, "-P", str(worker), str(ctl)],
        spool_dir=spool,
        max_bytes=1000,
    )
    try:
        _wait_for(
            lambda: runtime.metadata(job_id, spool_dir=spool)["finalized"],
            message="finalization after malformed worker output",
        )
        # The marker only appears if the worker finished 4 MiB of writes: the
        # collector never stops draining because the bytes are malformed.
        assert (ctl / "done").exists(), "collector must keep draining malformed bytes"
        meta = runtime.metadata(job_id, spool_dir=spool)
        assert meta["total_bytes"] == 1000
        assert meta["truncated"] is True
        assert meta["invalid_utf8_bytes"] == 8192 * 512
        assert meta["dropped_bytes"] == 1000
        assert (spool / f"{job_id}.log").stat().st_size == 1000
        assert runtime.read_all(job_id, spool_dir=spool)[0] == "A" * 1000
    finally:
        _kill(launch.worker_pid)
        _kill(launch.collector_pid)
