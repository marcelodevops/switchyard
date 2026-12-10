"""Acceptance tests for P1.5a durable worker output storage."""
from concurrent.futures import ThreadPoolExecutor
import errno
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

import pytest

from switchyard.job_store import JobStore
from switchyard.supervisor import (
    OutputStorageError, OutputStore, OutputValidationError, ProtocolError,
    Supervisor, SupervisorClient, SupervisorConfig, SupervisorUnavailable,
)


def _make_state_dir() -> Path:
    return Path(tempfile.mkdtemp(prefix="sy-out-", dir="/tmp")).resolve()


def _write_config(
    state_dir: Path,
    workspace: Path,
    *,
    max_output_bytes: int = 1024,
    default_read_bytes: int = 64,
    max_read_bytes: int = 256,
) -> Path:
    cfg = state_dir / "supervisor.toml"
    cfg.write_text(
        "\n".join([
            "[supervisor]",
            f"state_dir = {json.dumps(str(state_dir))}",
            "heartbeat_interval = 0.05",
            f"max_output_bytes = {max_output_bytes}",
            f"default_read_bytes = {default_read_bytes}",
            f"max_read_bytes = {max_read_bytes}",
            "[workspaces]",
            f"w1 = {json.dumps(str(workspace))}",
        ]) + "\n",
        encoding="utf-8",
    )
    return cfg


def _start_supervisor_proc(cfg_path: Path, state_dir: Path) -> tuple[subprocess.Popen, SupervisorClient]:
    repo_src = str(Path(__file__).resolve().parents[1] / "src")
    env = {**os.environ, "PYTHONPATH": repo_src}
    log_path = state_dir / "supervisor-test.log"
    log_file = log_path.open("ab")
    proc = subprocess.Popen(
        [sys.executable, "-m", "switchyard.supervisor.server", "run", "--config", str(cfg_path)],
        stdout=log_file,
        stderr=log_file,
        stdin=subprocess.DEVNULL,
        start_new_session=True,
        env=env,
    )
    log_file.close()
    client = SupervisorClient(state_dir / "supervisor.sock", state_dir)
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise AssertionError(
                f"supervisor exited with {proc.returncode}:\n{log_path.read_text(errors='replace')}"
            )
        try:
            client.ping(timeout=0.5)
            return proc, client
        except SupervisorUnavailable:
            time.sleep(0.02)
    proc.kill()
    proc.wait(timeout=5)
    raise AssertionError("supervisor did not become ready")


def _stop_proc(proc: subprocess.Popen, client: SupervisorClient) -> None:
    if proc.poll() is None:
        try:
            client.stop(timeout=2.0)
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
            proc.wait(timeout=5)


def test_incremental_output_retrieval_and_utf8_chunk_boundaries(tmp_path):
    store = OutputStore(tmp_path / "logs", max_job_bytes=4096, default_read_bytes=7, max_read_bytes=64)
    # 4-byte emoji 🚀 and 3-byte € positioned across 7-byte and 1-byte boundaries
    text = "stdout: 🚀 mid € end\nstderr: ok\n"
    res = store.append("job-utf8", text)
    assert res.written_bytes == len(text.encode("utf-8"))
    assert res.truncated is False
    assert (store.log_path("job-utf8").stat().st_mode & 0o077) == 0

    for limit in (7, 4):
        offset = 0
        pieces: list[str] = []
        while True:
            chunk = store.read("job-utf8", offset=offset, limit=limit)
            pieces.append(chunk.text)
            assert "\ufffd" not in chunk.text
            offset = chunk.next_offset
            if not chunk.has_more:
                break
        assert "".join(pieces) == text
        assert offset == len(text.encode("utf-8"))


def test_output_recovery_across_supervisor_restart(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    (root / ".git").mkdir()
    state_dir = _make_state_dir()
    db_path = state_dir / "dispatch.sqlite3"
    try:
        cfg = _write_config(state_dir, root, max_output_bytes=4096, default_read_bytes=16, max_read_bytes=128)
        store = JobStore(db_path)
        try:
            store.create("job-persist", "agy", "w1", root, "run")
            store.transition("job-persist", "succeeded", "", False, "done")
        finally:
            store.close()

        out = OutputStore(state_dir / "logs", max_job_bytes=4096)
        out.append("job-persist", "line1-stdout\n")
        out.append("job-persist", "line2-stderr 🚀\n")

        proc, client = _start_supervisor_proc(cfg, state_dir)
        try:
            first = client.result("job-persist", offset=0, limit=16)
            assert first["has_more"] is True
            second = client.result("job-persist", offset=first["next_offset"], limit=64)
            assert second["has_more"] is False
            assert first["output_chunk"] + second["output_chunk"] == "line1-stdout\nline2-stderr 🚀\n"
            assert second["output_healthy"] is True
        finally:
            _stop_proc(proc, client)

        # Restart supervisor and verify output and offsets survive identically.
        proc2, client2 = _start_supervisor_proc(cfg, state_dir)
        try:
            full = client2.result("job-persist", offset=0, limit=128)
            assert full["output"] == "line1-stdout\nline2-stderr 🚀\n"
            assert full["total_bytes"] == len("line1-stdout\nline2-stderr 🚀\n".encode("utf-8"))
            assert full["truncated"] is False
        finally:
            _stop_proc(proc2, client2)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_storage_limit_enforcement_preserves_diagnostic_evidence(tmp_path):
    logs = tmp_path / "logs"
    store = OutputStore(logs, max_job_bytes=32, default_read_bytes=16, max_read_bytes=64)

    diag = "DIAG: startup ok\n"
    r1 = store.append("job-cap", diag)
    assert r1.truncated is False

    overflow = "x" * 100
    r2 = store.append("job-cap", overflow)
    assert r2.total_bytes == 32
    assert r2.truncated is True
    assert r2.dropped_bytes == (len(diag) + len(overflow)) - 32

    # Subsequent writes are dropped without losing initial diagnostic evidence.
    r3 = store.append("job-cap", "more")
    assert r3.written_bytes == 0
    assert r3.truncated is True
    assert r3.dropped_bytes == (len(diag) + len(overflow) + 4) - 32

    # Reopen store (simulating restart) and read in bounded chunks.
    reopened = OutputStore(logs, max_job_bytes=32, default_read_bytes=16, max_read_bytes=64)
    c1 = reopened.read("job-cap", offset=0, limit=16)
    c2 = reopened.read("job-cap", offset=c1.next_offset, limit=16)
    assert c1.text + c2.text == diag + ("x" * (32 - len(diag)))
    assert c2.truncated is True
    assert c2.dropped_bytes == r3.dropped_bytes


def test_concurrent_readers_and_writers(tmp_path):
    store = OutputStore(tmp_path / "logs", max_job_bytes=1024 * 1024, default_read_bytes=128, max_read_bytes=4096)
    job_id = "job-concurrent"
    errors: list[Exception] = []

    def writer(worker_idx: int) -> None:
        try:
            for i in range(25):
                store.append(job_id, f"w{worker_idx}-line-{i}-🚀\n")
        except Exception as exc:
            errors.append(exc)

    def reader() -> None:
        try:
            for _ in range(40):
                chunk = store.read(job_id, offset=0, limit=256)
                assert "\ufffd" not in chunk.text
                time.sleep(0.001)
        except Exception as exc:
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = [pool.submit(writer, i) for i in range(3)] + [pool.submit(reader) for _ in range(3)]
        for fut in futures:
            fut.result()

    assert errors == []
    # Read back everything sequentially and verify all 75 lines landed intact.
    offset = 0
    collected: list[str] = []
    while True:
        chunk = store.read(job_id, offset=offset, limit=512)
        collected.append(chunk.text)
        offset = chunk.next_offset
        if not chunk.has_more:
            break
    lines = "".join(collected).splitlines()
    assert len(lines) == 75


def test_invalid_offsets_and_job_identifiers(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    (root / ".git").mkdir()
    store = OutputStore(tmp_path / "logs", max_job_bytes=1024, default_read_bytes=32, max_read_bytes=64)
    store.append("valid-job", "hello")

    for bad_id in ("", ".", "..", "../escape", "a/b", "a\\b", ".hidden", "has space", "x" * 129):
        with pytest.raises(OutputValidationError):
            store.append(bad_id, "x")
        with pytest.raises(OutputValidationError):
            store.read(bad_id, offset=0)

    for bad_offset in (-1, 6, 100, "0", True):
        with pytest.raises(OutputValidationError):
            store.read("valid-job", offset=bad_offset)  # type: ignore[arg-type]

    for bad_limit in (0, -5, 65, "10", False):
        with pytest.raises(OutputValidationError):
            store.read("valid-job", offset=0, limit=bad_limit)  # type: ignore[arg-type]

    # Also verify protocol rejection via SupervisorClient.
    state_dir = _make_state_dir()
    try:
        cfg = _write_config(state_dir, root, max_output_bytes=1024, default_read_bytes=32, max_read_bytes=64)
        s = JobStore(state_dir / "dispatch.sqlite3")
        try:
            s.create("j1", "agy", "w1", root, "p")
            s.transition("j1", "succeeded", "", False, "done")
        finally:
            s.close()
        proc, client = _start_supervisor_proc(cfg, state_dir)
        try:
            for args in (
                {"job_id": "j1", "offset": -1},
                {"job_id": "j1", "offset": 99},
                {"job_id": "j1", "offset": 0, "limit": 999},
                {"job_id": "../escape", "offset": 0},
            ):
                with pytest.raises(ProtocolError) as excinfo:
                    client.request("result", args)
                assert excinfo.value.code in ("bad_request", "unknown_job")
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_path_traversal_and_symlink_rejection(tmp_path):
    outside = tmp_path / "outside.txt"
    outside.write_text("secret")

    symlink_dir = tmp_path / "sym-logs"
    real_dir = tmp_path / "real-logs"
    real_dir.mkdir(mode=0o700)
    symlink_dir.symlink_to(real_dir)
    with pytest.raises(OutputValidationError, match="symlink"):
        OutputStore(symlink_dir)

    logs = tmp_path / "logs"
    store = OutputStore(logs)
    (logs / "sym-job.log").symlink_to(outside)
    with pytest.raises(OutputValidationError, match="symlink"):
        store.read("sym-job")
    with pytest.raises(OutputValidationError, match="symlink"):
        store.append("sym-job", "x")
    assert outside.read_text() == "secret"

    # Non-regular file or loose permissions must also be rejected.
    (logs / "dir-job.log").mkdir()
    with pytest.raises(OutputValidationError, match="regular file"):
        store.read("dir-job")

    loose = logs / "loose-job.log"
    loose.write_text("hi")
    os.chmod(loose, 0o644)
    with pytest.raises(OutputValidationError, match="chmod 600"):
        store.read("loose-job")


def test_simulated_disk_failure_degrades_conservatively(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    (root / ".git").mkdir()
    state_dir = _make_state_dir()
    try:
        cfg = SupervisorConfig(
            state_dir=state_dir,
            state_db=state_dir / "dispatch.sqlite3",
            socket_path=state_dir / "supervisor.sock",
            workspaces={"w1": root.resolve()},
        )
        sup = Supervisor(cfg)
        try:
            sup.store.create("job-disk", "agy", "w1", root, "run")
            sup.store.transition("job-disk", "running", "", False, "started")
            sup._reserve(root.resolve(), "job-disk")

            with patch("os.write", side_effect=OSError(errno.ENOSPC, "No space left on device")):
                with pytest.raises(OutputStorageError):
                    sup.record_output("job-disk", "important output")

            assert sup.output_healthy is False
            assert sup._ping()["output_healthy"] is False
            assert "job-disk" in sup._holders(root.resolve())
            row = sup.store.db.execute("SELECT state FROM jobs WHERE job_id=?", ("job-disk",)).fetchone()
            assert row["state"] == "unknown"

            # Read-side disk failure must not report false worker success either.
            with patch.object(sup.output_store, "read", side_effect=OutputStorageError("I/O error")):
                with pytest.raises(ProtocolError) as excinfo:
                    sup._result({"job_id": "job-disk", "offset": 0, "limit": 16, "forget": False})
                assert excinfo.value.code == "storage_unavailable"
        finally:
            sup.close()
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_live_utf8_split_across_incremental_appends_and_finalized_eof(tmp_path):
    store = OutputStore(tmp_path / "logs", max_job_bytes=4096, default_read_bytes=64, max_read_bytes=256)
    emoji = "🚀".encode("utf-8")  # 4 bytes: \xf0\x9f\x9a\x80

    # Append prefix + first byte of 🚀 while job is still live.
    store.append("job-live", b"ok " + emoji[:1])
    c1 = store.read("job-live", offset=0, limit=64)
    assert c1.text == "ok "
    assert c1.next_offset == 3
    assert c1.has_more is True
    assert c1.finalized is False

    # Reading at the held-back offset while still live returns empty without corrupting.
    c_wait = store.read("job-live", offset=3, limit=64)
    assert c_wait.text == ""
    assert c_wait.next_offset == 3
    assert c_wait.has_more is True

    # Append remaining 3 bytes of 🚀 + suffix; next read decodes cleanly.
    store.append("job-live", emoji[1:] + b" done")
    c2 = store.read("job-live", offset=3, limit=64)
    assert c2.text == "🚀 done"
    assert c2.next_offset == 12
    assert c2.has_more is False
    assert "\ufffd" not in c2.text

    # Finalized output at true EOF flushes genuinely incomplete trailing bytes.
    store.append("job-broken", b"end:" + emoji[:2])
    live_end = store.read("job-broken", offset=0, limit=64)
    assert live_end.text == "end:"
    assert live_end.next_offset == 4
    assert live_end.finalized is False

    store.finalize("job-broken")
    final_end = store.read("job-broken", offset=4, limit=64)
    assert final_end.text == "\ufffd"
    assert final_end.next_offset == 6
    assert final_end.has_more is False
    assert final_end.finalized is True


def test_exact_max_job_bytes_is_not_truncated_until_data_discarded(tmp_path):
    store = OutputStore(tmp_path / "logs", max_job_bytes=32, default_read_bytes=64, max_read_bytes=128)
    exact = "a" * 32
    r1 = store.append("job-exact", exact)
    assert r1.written_bytes == 32
    assert r1.total_bytes == 32
    assert r1.truncated is False
    assert r1.dropped_bytes == 0

    c1 = store.read("job-exact", offset=0, limit=64)
    assert c1.text == exact
    assert c1.truncated is False
    assert c1.dropped_bytes == 0

    # Discarding even 1 byte marks truncation explicitly.
    r2 = store.append("job-exact", "!")
    assert r2.written_bytes == 0
    assert r2.truncated is True
    assert r2.dropped_bytes == 1
    c2 = store.read("job-exact", offset=0, limit=64)
    assert c2.truncated is True
    assert c2.dropped_bytes == 1


def test_read_limit_is_strictly_enforced_for_small_limits(tmp_path):
    store = OutputStore(tmp_path / "logs", max_job_bytes=1024, default_read_bytes=32, max_read_bytes=64)
    store.append("job-ascii", "abc")
    assert store.read("job-ascii", offset=0, limit=1).text == "a"
    assert store.read("job-ascii", offset=1, limit=1).text == "b"
    assert store.read("job-ascii", offset=2, limit=1).text == "c"

    store.append("job-emoji", "🚀")
    for small_limit in (1, 2, 3):
        with pytest.raises(OutputValidationError, match="smaller than the next UTF-8 character"):
            store.read("job-emoji", offset=0, limit=small_limit)
    chunk = store.read("job-emoji", offset=0, limit=4)
    assert chunk.text == "🚀"
    assert chunk.next_offset == 4


def test_crash_between_truncation_meta_and_log_write_preserves_truncation(tmp_path):
    logs = tmp_path / "logs"
    store = OutputStore(logs, max_job_bytes=16, default_read_bytes=64, max_read_bytes=128)
    store.append("job-crash", "head:")

    with patch("os.write", side_effect=OSError(errno.EIO, "simulated crash after meta")):
        with pytest.raises(OutputStorageError):
            store.append("job-crash", "0123456789abcdef-overflow")

    # Even though log write crashed, truncation metadata was committed first.
    reopened = OutputStore(logs, max_job_bytes=16, default_read_bytes=64, max_read_bytes=128)
    chunk = reopened.read("job-crash", offset=0, limit=64)
    assert chunk.text == "head:"
    assert chunk.truncated is True
    assert chunk.dropped_bytes > 0


def test_append_rejected_after_explicit_finalization(tmp_path):
    logs = tmp_path / "logs"
    store = OutputStore(logs, max_job_bytes=4096)
    store.append("job-fin", "initial\n")
    store.finalize("job-fin")

    with pytest.raises(OutputValidationError, match="finalized"):
        store.append("job-fin", "late write\n")

    reopened = OutputStore(logs, max_job_bytes=4096)
    with pytest.raises(OutputValidationError, match="finalized"):
        reopened.append("job-fin", "late after restart\n")
    chunk = reopened.read("job-fin")
    assert chunk.text == "initial\n"
    assert chunk.finalized is True


@pytest.mark.parametrize("state", ["unknown", "interrupted", "orphaned"])
def test_unresolved_job_states_do_not_infer_finalized_output(tmp_path, state):
    root = tmp_path / "repo"
    root.mkdir()
    (root / ".git").mkdir()
    state_dir = _make_state_dir()
    emoji = "🚀".encode("utf-8")
    try:
        cfg = _write_config(state_dir, root, max_output_bytes=4096, default_read_bytes=64, max_read_bytes=256)
        job_id = f"job-{state}"
        store = JobStore(state_dir / "dispatch.sqlite3")
        try:
            store.create(job_id, "agy", "w1", root, "prompt")
            store.transition(job_id, state, "", False, f"became {state}")
        finally:
            store.close()

        out = OutputStore(state_dir / "logs", max_job_bytes=4096)
        out.append(job_id, b"ok " + emoji[:1])

        proc, client = _start_supervisor_proc(cfg, state_dir)
        try:
            res1 = client.result(job_id, offset=0, limit=64)
            assert res1["state"] == state
            assert res1["finalized"] is False
            assert res1["output"] == "ok "
            assert res1["next_offset"] == 3

            # Descendant/worker finishes writing the UTF-8 character.
            out.append(job_id, emoji[1:])
            res2 = client.result(job_id, offset=3, limit=64)
            assert res2["output"] == "🚀"
            assert res2["next_offset"] == 7
            assert res2["finalized"] is False
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)


def test_failed_output_retrieval_does_not_forget_job(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    (root / ".git").mkdir()
    state_dir = _make_state_dir()
    try:
        cfg = _write_config(state_dir, root, max_output_bytes=4096, default_read_bytes=64, max_read_bytes=256)
        store = JobStore(state_dir / "dispatch.sqlite3")
        try:
            store.create("job-keep", "agy", "w1", root, "prompt")
            store.transition("job-keep", "succeeded", "", False, "done")
        finally:
            store.close()

        OutputStore(state_dir / "logs", max_job_bytes=4096).append("job-keep", "🚀")

        proc, client = _start_supervisor_proc(cfg, state_dir)
        try:
            with pytest.raises(ProtocolError) as exc_bad_offset:
                client.result("job-keep", offset=999, forget=True)
            assert exc_bad_offset.value.code == "bad_request"

            with pytest.raises(ProtocolError) as exc_small_limit:
                client.result("job-keep", offset=0, limit=1, forget=True)
            assert exc_small_limit.value.code == "bad_request"

            # Job must NOT have been forgotten by failed reads.
            assert [j["job_id"] for j in client.list()["jobs"]] == ["job-keep"]

            # Valid retrieval with forget=True succeeds and forgets the job.
            ok = client.result("job-keep", offset=0, limit=64, forget=True)
            assert ok["output"] == "🚀"
            assert client.list()["jobs"] == []
        finally:
            _stop_proc(proc, client)
    finally:
        shutil.rmtree(state_dir, ignore_errors=True)
