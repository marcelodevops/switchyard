"""Bounded, durable, UTF-8-aligned per-job output spool.

This is the storage half of the P1.6c.1 prototype. It is written for a
*single writer process* (the per-job collector) and any number of readers
(supervisor restarts, clients). It deliberately has no in-memory coupling to
the process that launches the worker: every byte and every piece of metadata
lives in files that survive a supervisor SIGKILL.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import stat
import threading

DEFAULT_MAX_JOB_BYTES = 10 * 1024 * 1024
DEFAULT_READ_BYTES = 65_536
DEFAULT_MAX_READ_BYTES = 262_144
_JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)


class SpoolError(RuntimeError):
    """Raised when the spool cannot be read or written safely."""


class SpoolValidationError(ValueError):
    """Raised for invalid job ids, offsets, limits or unsafe paths."""


@dataclass(frozen=True)
class AppendResult:
    written_bytes: int
    total_bytes: int
    truncated: bool
    dropped_bytes: int


@dataclass(frozen=True)
class OutputChunk:
    text: str
    offset: int
    next_offset: int
    total_bytes: int
    has_more: bool
    truncated: bool
    dropped_bytes: int
    finalized: bool


def validate_job_id(job_id: str) -> str:
    if not isinstance(job_id, str) or not _JOB_ID_RE.match(job_id) or ".." in job_id:
        raise SpoolValidationError("invalid job_id for output storage")
    return job_id


def _scan_utf8(data: bytes) -> tuple[bytes, int, bytes]:
    """Split ``data`` into storable bytes, invalid bytes and an incomplete tail.

    Returns ``(valid, invalid_count, carry)`` where:

    * ``valid`` is the concatenation of every well-formed UTF-8 sequence,
    * ``invalid_count`` is the number of bytes rejected by validation, and
    * ``carry`` is a prefix of an incomplete but so-far-valid sequence, at most
      3 bytes (a UTF-8 sequence is at most 4 bytes, so a shorter tail is
      necessarily incomplete).

    Validation is strict and incremental: overlong forms, surrogates, values
    above U+10FFFF and orphan continuation bytes are rejected. A rejected
    sequence only consumes its *maximal subpart* (the lead byte plus any valid
    continuations already accepted), so a malformed stream cannot be used to
    grow the carry buffer: the tail returned here is always a bounded partial
    character, never arbitrary rejected bytes.
    """
    if not data:
        return b"", 0, b""
    try:
        data.decode("utf-8")
    except UnicodeDecodeError:
        pass
    else:
        # Fast path: the C codec already proved every byte is storable, which is
        # the normal case for worker output and avoids a per-byte Python loop.
        return data, 0, b""

    out = bytearray()
    invalid = 0
    i = 0
    n = len(data)
    while i < n:
        lead = data[i]
        if lead < 0x80:
            out.append(lead)
            i += 1
            continue
        if lead < 0xC2 or lead > 0xF4:
            # 0x80-0xBF orphan continuation, 0xC0/0xC1 overlong lead,
            # 0xF5-0xFF out of range.
            invalid += 1
            i += 1
            continue
        if lead < 0xE0:
            need, lo, hi = 1, 0x80, 0xBF
        elif lead < 0xF0:
            need = 2
            if lead == 0xE0:
                lo, hi = 0xA0, 0xBF  # rejects overlong 3-byte forms
            elif lead == 0xED:
                lo, hi = 0x80, 0x9F  # rejects UTF-16 surrogates
            else:
                lo, hi = 0x80, 0xBF
        else:
            need = 3
            if lead == 0xF0:
                lo, hi = 0x90, 0xBF  # rejects overlong 4-byte forms
            elif lead == 0xF4:
                lo, hi = 0x80, 0x8F  # rejects values above U+10FFFF
            else:
                lo, hi = 0x80, 0xBF
        j = i + 1
        rejected = False
        for k in range(need):
            if j >= n:
                # Incomplete, but every byte seen so far is valid: carry it.
                return bytes(out), invalid, data[i:]
            byte = data[j]
            low, high = (lo, hi) if k == 0 else (0x80, 0xBF)
            if not low <= byte <= high:
                invalid += j - i
                rejected = True
                break
            j += 1
        if rejected:
            i = j
            continue
        out += data[i:j]
        i = j
    return bytes(out), invalid, b""


def _complete_prefix_len(data: bytes) -> int:
    """Length of the longest prefix that ends on a complete UTF-8 boundary.

    A trailing partial character is excluded so the spool never stores bytes
    that its own reader would have to repair or that a later append cannot
    continue. Leading orphan continuation bytes are excluded too (they are
    invalid input, not a split character, because split characters are carried
    explicitly by :class:`BoundedSpool`).
    """
    n = len(data)
    if n == 0 or data[-1] < 0x80:
        return n
    j = n
    while j > 0 and (data[j - 1] & 0xC0) == 0x80:
        j -= 1
    if j == 0:
        return 0
    lead = data[j - 1]
    if lead < 0x80:
        return n
    expected = 2 if lead < 0xE0 else (3 if lead < 0xF0 else 4)
    if n - (j - 1) < expected:
        return j - 1
    return n


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_all(fd: int, data: bytes) -> int:
    written = 0
    while written < len(data):
        n = os.write(fd, data[written:])
        if n <= 0:
            raise SpoolError("short write to output spool")
        written += n
    return written


class BoundedSpool:
    """A per-job log plus durable metadata, capped at ``max_bytes``."""

    def __init__(
        self,
        spool_dir: Path,
        job_id: str,
        *,
        max_bytes: int = DEFAULT_MAX_JOB_BYTES,
        default_read_bytes: int = DEFAULT_READ_BYTES,
        max_read_bytes: int = DEFAULT_MAX_READ_BYTES,
    ):
        validate_job_id(job_id)
        if type(max_bytes) is not int or max_bytes <= 0:
            raise SpoolValidationError("max_bytes must be a positive integer")
        if type(default_read_bytes) is not int or default_read_bytes <= 0:
            raise SpoolValidationError("default_read_bytes must be a positive integer")
        if type(max_read_bytes) is not int or max_read_bytes < default_read_bytes:
            raise SpoolValidationError("max_read_bytes must be >= default_read_bytes")
        raw_dir = Path(spool_dir).expanduser()
        if os.path.islink(raw_dir):
            raise SpoolValidationError("spool directory must not be a symlink")
        try:
            raw_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
            st = os.lstat(raw_dir)
        except OSError as exc:
            raise SpoolError(f"cannot initialize spool directory: {exc}") from exc
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            raise SpoolValidationError("spool directory must be a real directory")
        if st.st_mode & 0o077:
            raise SpoolValidationError("spool directory must be private (chmod 700)")
        self.spool_dir = raw_dir.resolve(strict=True)
        self.job_id = job_id
        self.max_bytes = max_bytes
        self.default_read_bytes = default_read_bytes
        self.max_read_bytes = max_read_bytes
        self._carry = b""
        self._lock = threading.Lock()

    # -- paths -------------------------------------------------------------
    def log_path(self) -> Path:
        return self.spool_dir / f"{self.job_id}.log"

    def meta_path(self) -> Path:
        return self.spool_dir / f"{self.job_id}.meta.json"

    def lock_path(self) -> Path:
        return self.spool_dir / f"{self.job_id}.collector.lock"

    # -- metadata ----------------------------------------------------------
    def _read_meta(self) -> dict:
        path = self.meta_path()
        try:
            fd = os.open(path, os.O_RDONLY | _O_NOFOLLOW)
        except FileNotFoundError:
            return {
                "truncated": False,
                "dropped_bytes": 0,
                "invalid_utf8_bytes": 0,
                "finalized": False,
            }
        except OSError as exc:
            raise SpoolError(f"cannot read output metadata: {exc}") from exc
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode) or (st.st_mode & 0o077):
                raise SpoolValidationError("output metadata file is unsafe")
            with os.fdopen(fd, "r", encoding="utf-8") as stream:
                data = json.load(stream)
            if not isinstance(data, dict):
                raise SpoolError("corrupt output metadata")
            return {
                "truncated": bool(data.get("truncated", False)),
                "dropped_bytes": int(data.get("dropped_bytes", 0)),
                "invalid_utf8_bytes": int(data.get("invalid_utf8_bytes", 0)),
                "finalized": bool(data.get("finalized", False)),
            }
        except (OSError, json.JSONDecodeError, ValueError) as exc:
            raise SpoolError(f"corrupt output metadata: {exc}") from exc

    def _write_meta(
        self,
        *,
        truncated: bool,
        dropped_bytes: int,
        invalid_utf8_bytes: int,
        finalized: bool,
    ) -> None:
        path = self.meta_path()
        tmp = self.spool_dir / f".{self.job_id}.meta.{os.getpid()}.tmp"
        payload = json.dumps({
            "truncated": truncated,
            "dropped_bytes": dropped_bytes,
            "invalid_utf8_bytes": invalid_utf8_bytes,
            "finalized": finalized,
            "max_bytes": self.max_bytes,
        }).encode("utf-8")
        try:
            fd = os.open(
                tmp,
                os.O_CREAT | os.O_WRONLY | os.O_TRUNC | _O_NOFOLLOW,
                0o600,
            )
            try:
                _write_all(fd, payload)
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp, path)
            _fsync_dir(self.spool_dir)
        except OSError as exc:
            raise SpoolError(f"cannot persist output metadata: {exc}") from exc

    # -- writes (collector process only) -----------------------------------
    def _size(self) -> int:
        try:
            return self.log_path().stat().st_size
        except FileNotFoundError:
            return 0
        except OSError as exc:
            raise SpoolError(f"cannot stat output spool: {exc}") from exc

    def _append_bytes(self, data: bytes) -> int:
        if not data:
            return 0
        path = self.log_path()
        try:
            fd = os.open(
                path,
                os.O_CREAT | os.O_WRONLY | os.O_APPEND | _O_NOFOLLOW,
                0o600,
            )
            try:
                st = os.fstat(fd)
                if not stat.S_ISREG(st.st_mode) or (st.st_mode & 0o077):
                    raise SpoolValidationError("output spool permissions or type invalid")
                written = _write_all(fd, data)
                os.fsync(fd)
            finally:
                os.close(fd)
        except SpoolError:
            raise
        except OSError as exc:
            raise SpoolError(f"failed writing worker output: {exc}") from exc
        return written

    def append(self, data: bytes | str) -> AppendResult:
        """Append bytes, staying under the cap and on UTF-8 boundaries.

        Malformed input is validated incrementally and never buffered: rejected
        bytes are counted in ``invalid_utf8_bytes`` and dropped from the stored
        stream, and the carry buffer only ever holds an incomplete character
        (at most 3 bytes), so a stream of continuation bytes cannot grow memory.

        Once the cap is reached the collector keeps *reading and discarding*
        rather than closing the pipe: the worker must never see EPIPE because
        of storage policy, and must never block on a full pipe.

        Byte accounting is ``received = stored + dropped_bytes +
        invalid_utf8_bytes + len(carry)``; ``finalize`` moves the remaining
        carry into ``invalid_utf8_bytes`` so every received byte ends up in
        exactly one bucket.
        """
        raw = data.encode("utf-8") if isinstance(data, str) else data
        if not isinstance(raw, (bytes, bytearray)):
            raise SpoolValidationError("output data must be bytes or str")
        raw = bytes(raw)
        with self._lock:
            meta = self._read_meta()
            if meta["finalized"]:
                raise SpoolValidationError("cannot append to finalized output stream")
            current = self._size()

            valid, invalid, carry = _scan_utf8(self._carry + raw)
            self._carry = carry
            invalid_total = meta["invalid_utf8_bytes"] + invalid
            dropped_total = meta["dropped_bytes"]
            truncated = meta["truncated"]

            if truncated:
                # Keep draining and classifying, but store nothing.
                dropped_total += len(valid)
                if invalid or dropped_total != meta["dropped_bytes"]:
                    self._write_meta(
                        truncated=True,
                        dropped_bytes=dropped_total,
                        invalid_utf8_bytes=invalid_total,
                        finalized=False,
                    )
                return AppendResult(0, current, True, dropped_total)

            remaining = self.max_bytes - current
            if len(valid) > remaining:
                take = _complete_prefix_len(valid[:max(0, remaining)])
                dropped_total += len(valid) - take
                truncated = True
            else:
                take = len(valid)

            if truncated or invalid:
                # Persist the accounting *before* the capped chunk, so a crash
                # between the two writes cannot leave a full-looking log that
                # claims to be complete.
                self._write_meta(
                    truncated=truncated,
                    dropped_bytes=dropped_total,
                    invalid_utf8_bytes=invalid_total,
                    finalized=False,
                )

            written = self._append_bytes(valid[:take])
            return AppendResult(written, current + written, truncated, dropped_total)

    def finalize(self) -> None:
        """Mark the stream complete. Caller does this only on worker-pipe EOF."""
        with self._lock:
            meta = self._read_meta()
            if meta["finalized"]:
                return
            invalid = meta["invalid_utf8_bytes"]
            if self._carry:
                invalid += len(self._carry)
                self._carry = b""
            self._write_meta(
                truncated=meta["truncated"],
                dropped_bytes=meta["dropped_bytes"],
                invalid_utf8_bytes=invalid,
                finalized=True,
            )

    # -- reads -------------------------------------------------------------
    def metadata(self) -> dict:
        with self._lock:
            meta = self._read_meta()
            total = self._size()
            return {
                "truncated": meta["truncated"] or total > self.max_bytes,
                "dropped_bytes": meta["dropped_bytes"],
                "invalid_utf8_bytes": meta["invalid_utf8_bytes"],
                "finalized": meta["finalized"],
                "total_bytes": total,
                "max_bytes": self.max_bytes,
            }

    def read(
        self,
        *,
        offset: int = 0,
        limit: int | None = None,
    ) -> OutputChunk:
        """Read a bounded chunk. ``next_offset`` never splits a character."""
        if type(offset) is not int or offset < 0:
            raise SpoolValidationError("offset must be a non-negative integer")
        if limit is None:
            limit = self.default_read_bytes
        if type(limit) is not int or limit <= 0 or limit > self.max_read_bytes:
            raise SpoolValidationError(
                f"limit must be between 1 and {self.max_read_bytes} bytes"
            )
        with self._lock:
            meta = self._read_meta()
            path = self.log_path()
            try:
                fd = os.open(path, os.O_RDONLY | _O_NOFOLLOW)
            except FileNotFoundError:
                if offset > 0:
                    raise SpoolValidationError("offset exceeds output size")
                return OutputChunk(
                    text="",
                    offset=0,
                    next_offset=0,
                    total_bytes=0,
                    has_more=False,
                    truncated=meta["truncated"],
                    dropped_bytes=meta["dropped_bytes"],
                    finalized=meta["finalized"],
                )
            except OSError as exc:
                raise SpoolError(f"cannot open output spool for read: {exc}") from exc
            try:
                st = os.fstat(fd)
                if not stat.S_ISREG(st.st_mode) or (st.st_mode & 0o077):
                    raise SpoolValidationError("output spool permissions or type invalid")
                total = st.st_size
                if offset > total:
                    raise SpoolValidationError("offset exceeds output size")
                raw = os.pread(fd, limit, offset)
            except SpoolValidationError:
                raise
            except OSError as exc:
                raise SpoolError(f"failed reading worker output: {exc}") from exc
            finally:
                os.close(fd)

        at_eof = offset + len(raw) >= total
        if not (at_eof and meta["finalized"]):
            raw = raw[:_complete_prefix_len(raw)]
        if not raw and offset < total:
            raise SpoolValidationError(
                f"read limit ({limit} bytes) is smaller than the next UTF-8 "
                f"character at offset {offset}"
            )
        next_offset = offset + len(raw)
        return OutputChunk(
            text=raw.decode("utf-8", errors="replace"),
            offset=offset,
            next_offset=next_offset,
            total_bytes=total,
            has_more=next_offset < total,
            truncated=meta["truncated"] or total > self.max_bytes,
            dropped_bytes=meta["dropped_bytes"],
            finalized=meta["finalized"],
        )
