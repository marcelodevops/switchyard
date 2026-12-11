"""Durable, bounded, UTF-8-safe per-job worker output storage (P1.5a)."""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import stat
import threading

DEFAULT_MAX_JOB_BYTES = 10 * 1024 * 1024  # 10 MiB
DEFAULT_READ_BYTES = 65_536
DEFAULT_MAX_READ_BYTES = 262_144
_JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)


class OutputStorageError(RuntimeError):
    """Raised when durable output storage fails or cannot be trusted."""


class OutputValidationError(ValueError):
    """Raised for invalid job identifiers, offsets, read limits, or unsafe paths."""


@dataclass(frozen=True)
class AppendResult:
    written_bytes: int
    total_bytes: int
    truncated: bool
    dropped_bytes: int
    invalid_utf8_bytes: int = 0


@dataclass(frozen=True)
class OutputChunk:
    text: str
    offset: int
    next_offset: int
    total_bytes: int
    has_more: bool
    truncated: bool
    dropped_bytes: int
    finalized: bool = False
    invalid_utf8_bytes: int = 0


def validate_job_id(job_id: str) -> str:
    """Reject empty, traversal, or non-identifier job IDs."""
    if not isinstance(job_id, str) or not _JOB_ID_RE.match(job_id) or ".." in job_id:
        raise OutputValidationError("invalid job_id for output storage")
    return job_id


def _scan_utf8(data: bytes) -> tuple[bytes, int, bytes]:
    """Split ``data`` into storable UTF-8 bytes, invalid byte count, and a bounded carry.

    Carry holds at most 3 bytes of a valid incomplete trailing UTF-8 sequence.
    Overlong forms, surrogates, values above U+10FFFF, and orphan continuation
    bytes are rejected immediately (maximal subpart) and counted as invalid.
    """
    if not data:
        return b"", 0, b""
    try:
        data.decode("utf-8")
    except UnicodeDecodeError:
        pass
    else:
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
            invalid += 1
            i += 1
            continue
        if lead < 0xE0:
            need, lo, hi = 1, 0x80, 0xBF
        elif lead < 0xF0:
            need = 2
            if lead == 0xE0:
                lo, hi = 0xA0, 0xBF
            elif lead == 0xED:
                lo, hi = 0x80, 0x9F
            else:
                lo, hi = 0x80, 0xBF
        else:
            need = 3
            if lead == 0xF0:
                lo, hi = 0x90, 0xBF
            elif lead == 0xF4:
                lo, hi = 0x80, 0x8F
            else:
                lo, hi = 0x80, 0xBF
        j = i + 1
        rejected = False
        for k in range(need):
            if j >= n:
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
    """Length of the longest prefix ending on a complete UTF-8 character boundary."""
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


def _trim_incomplete_utf8(chunk: bytes, *, flush_incomplete: bool) -> bytes:
    """Trim a trailing incomplete UTF-8 sequence unless finalized at EOF."""
    if flush_incomplete or not chunk:
        return chunk
    if chunk[-1] < 0x80:
        return chunk
    limit = min(3, len(chunk))
    for back in range(1, limit + 1):
        byte = chunk[-back]
        if byte >= 0xC0:
            expected = 2 if byte < 0xE0 else (3 if byte < 0xF0 else 4)
            if back < expected:
                return chunk[:-back]
            return chunk
        if byte < 0x80:
            return chunk
    return chunk


class OutputStore:
    """Private per-job stdout/stderr storage with byte-offset reads and caps."""

    def __init__(
        self,
        output_dir: Path,
        *,
        max_job_bytes: int = DEFAULT_MAX_JOB_BYTES,
        default_read_bytes: int = DEFAULT_READ_BYTES,
        max_read_bytes: int = DEFAULT_MAX_READ_BYTES,
        strict_utf8: bool = False,
    ):
        if type(max_job_bytes) is not int or max_job_bytes <= 0:
            raise OutputValidationError("max_job_bytes must be a positive integer")
        if type(default_read_bytes) is not int or default_read_bytes <= 0:
            raise OutputValidationError("default_read_bytes must be a positive integer")
        if type(max_read_bytes) is not int or max_read_bytes < default_read_bytes:
            raise OutputValidationError("max_read_bytes must be >= default_read_bytes")
        raw_dir = Path(output_dir).expanduser()
        if os.path.islink(raw_dir):
            raise OutputValidationError("output directory must not be a symlink")
        try:
            raw_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
            st = os.lstat(raw_dir)
        except OSError as exc:
            raise OutputStorageError(f"cannot initialize output directory: {exc}") from exc
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            raise OutputValidationError("output directory must be a real directory")
        if st.st_mode & 0o077:
            raise OutputValidationError("output directory must be private (chmod 700)")
        self.output_dir = raw_dir.resolve(strict=True)
        self.max_job_bytes = max_job_bytes
        self.default_read_bytes = default_read_bytes
        self.max_read_bytes = max_read_bytes
        self.strict_utf8 = strict_utf8
        self._locks_guard = threading.Lock()
        self._locks: dict[str, threading.RLock] = {}
        self._carries: dict[str, bytes] = {}

    def _job_lock(self, job_id: str) -> threading.RLock:
        with self._locks_guard:
            lock = self._locks.get(job_id)
            if lock is None:
                lock = threading.RLock()
                self._locks[job_id] = lock
            return lock

    def _safe_path(self, job_id: str, suffix: str) -> Path:
        validate_job_id(job_id)
        if os.path.islink(self.output_dir):
            raise OutputValidationError("output directory must not be a symlink")
        candidate = self.output_dir / f"{job_id}{suffix}"
        if candidate.parent != self.output_dir:
            raise OutputValidationError("path escapes managed output directory")
        try:
            st = os.lstat(candidate)
        except FileNotFoundError:
            return candidate
        except OSError as exc:
            raise OutputStorageError(f"cannot stat output path: {exc}") from exc
        if stat.S_ISLNK(st.st_mode):
            raise OutputValidationError("output path must not be a symlink")
        if not stat.S_ISREG(st.st_mode):
            raise OutputValidationError("output path must be a regular file")
        if st.st_mode & 0o077:
            raise OutputValidationError("output file must be private (chmod 600)")
        return candidate

    def log_path(self, job_id: str) -> Path:
        return self._safe_path(job_id, ".log")

    def _meta_path(self, job_id: str) -> Path:
        return self._safe_path(job_id, ".meta.json")

    def exists(self, job_id: str) -> bool:
        path = self.log_path(job_id)
        return path.exists()

    def _read_meta(self, job_id: str) -> dict:
        meta_path = self._meta_path(job_id)
        try:
            fd = os.open(meta_path, os.O_RDONLY | _O_NOFOLLOW)
        except FileNotFoundError:
            return {
                "truncated": False,
                "dropped_bytes": 0,
                "invalid_utf8_bytes": 0,
                "finalized": False,
            }
        except OSError as exc:
            raise OutputStorageError(f"cannot read output metadata: {exc}") from exc
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode) or (st.st_mode & 0o077):
                raise OutputValidationError("output metadata file is unsafe")
            with os.fdopen(fd, "r", encoding="utf-8") as stream:
                data = json.load(stream)
            if not isinstance(data, dict):
                return {
                    "truncated": False,
                    "dropped_bytes": 0,
                    "invalid_utf8_bytes": 0,
                    "finalized": False,
                }
            return {
                "truncated": bool(data.get("truncated", False)),
                "dropped_bytes": int(data.get("dropped_bytes", 0)),
                "invalid_utf8_bytes": int(data.get("invalid_utf8_bytes", 0)),
                "finalized": bool(data.get("finalized", False)),
            }
        except (OSError, json.JSONDecodeError, ValueError) as exc:
            raise OutputStorageError(f"corrupt output metadata: {exc}") from exc

    def _write_meta(
        self,
        job_id: str,
        *,
        truncated: bool,
        dropped_bytes: int,
        invalid_utf8_bytes: int = 0,
        finalized: bool = False,
    ) -> None:
        meta_path = self._meta_path(job_id)
        tmp_path = self._safe_path(job_id, ".meta.tmp")
        payload = json.dumps({
            "truncated": truncated,
            "dropped_bytes": dropped_bytes,
            "invalid_utf8_bytes": invalid_utf8_bytes,
            "finalized": finalized,
            "max_job_bytes": self.max_job_bytes,
        })
        try:
            fd = os.open(
                tmp_path,
                os.O_CREAT | os.O_WRONLY | os.O_TRUNC | _O_NOFOLLOW,
                0o600,
            )
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(tmp_path, meta_path)
            _fsync_dir(self.output_dir)
        except OSError as exc:
            raise OutputStorageError(f"cannot persist output metadata: {exc}") from exc

    def append(self, job_id: str, data: bytes | str) -> AppendResult:
        """Append stdout/stderr bytes up to ``max_job_bytes``, recording truncation."""
        raw = data.encode("utf-8") if isinstance(data, str) else data
        if not isinstance(raw, (bytes, bytearray)):
            raise OutputValidationError("output data must be bytes or str")
        raw = bytes(raw)
        with self._job_lock(validate_job_id(job_id)):
            log_path = self.log_path(job_id)
            meta = self._read_meta(job_id)
            if meta["finalized"]:
                raise OutputValidationError("cannot append to finalized output stream")
            try:
                fd = os.open(
                    log_path,
                    os.O_CREAT | os.O_WRONLY | os.O_APPEND | _O_NOFOLLOW,
                    0o600,
                )
            except OSError as exc:
                raise OutputStorageError(f"cannot open output file for append: {exc}") from exc
            try:
                st = os.fstat(fd)
                if not stat.S_ISREG(st.st_mode) or (st.st_mode & 0o077):
                    raise OutputValidationError("output file permissions or type invalid")
                current_size = st.st_size
                remaining = max(0, self.max_job_bytes - current_size)
                if self.strict_utf8:
                    carry = self._carries.get(job_id, b"")
                    valid, invalid, new_carry = _scan_utf8(carry + raw)
                    self._carries[job_id] = new_carry
                    invalid_total = meta["invalid_utf8_bytes"] + invalid
                    total_dropped = meta["dropped_bytes"]
                    truncated = meta["truncated"]
                    if truncated:
                        total_dropped += len(valid)
                        to_write = b""
                        if invalid or total_dropped != meta["dropped_bytes"]:
                            self._write_meta(
                                job_id,
                                truncated=True,
                                dropped_bytes=total_dropped,
                                invalid_utf8_bytes=invalid_total,
                                finalized=meta["finalized"],
                            )
                    else:
                        if len(valid) > remaining:
                            take = _complete_prefix_len(valid[:remaining])
                            total_dropped += len(valid) - take
                            truncated = True
                        else:
                            take = len(valid)
                        to_write = valid[:take]
                        if truncated or invalid:
                            self._write_meta(
                                job_id,
                                truncated=truncated,
                                dropped_bytes=total_dropped,
                                invalid_utf8_bytes=invalid_total,
                                finalized=meta["finalized"],
                            )
                else:
                    invalid_total = meta["invalid_utf8_bytes"]
                    to_write = raw[:remaining]
                    dropped = len(raw) - len(to_write)
                    truncated = meta["truncated"] or dropped > 0
                    total_dropped = meta["dropped_bytes"] + dropped
                    if dropped > 0:
                        # Persist truncation metadata BEFORE writing the capped chunk so a
                        # crash between log write and metadata write cannot claim completeness.
                        self._write_meta(
                            job_id,
                            truncated=True,
                            dropped_bytes=total_dropped,
                            invalid_utf8_bytes=invalid_total,
                            finalized=meta["finalized"],
                        )
                written = 0
                while written < len(to_write):
                    n = os.write(fd, to_write[written:])
                    if n <= 0:
                        raise OutputStorageError("short write to output file")
                    written += n
                if written > 0:
                    os.fsync(fd)
                total_bytes = current_size + written
            except OutputValidationError:
                raise
            except OutputStorageError:
                raise
            except OSError as exc:
                raise OutputStorageError(f"failed writing worker output: {exc}") from exc
            finally:
                os.close(fd)

            return AppendResult(
                written_bytes=written,
                total_bytes=total_bytes,
                truncated=truncated,
                dropped_bytes=total_dropped,
                invalid_utf8_bytes=invalid_total,
            )

    def finalize(self, job_id: str) -> None:
        """Mark a job's output stream as finalized (no further bytes will arrive)."""
        with self._job_lock(validate_job_id(job_id)):
            meta = self._read_meta(job_id)
            if not meta["finalized"]:
                invalid = meta["invalid_utf8_bytes"]
                if self.strict_utf8:
                    carry = self._carries.pop(job_id, b"")
                    invalid += len(carry)
                self._write_meta(
                    job_id,
                    truncated=meta["truncated"],
                    dropped_bytes=meta["dropped_bytes"],
                    invalid_utf8_bytes=invalid,
                    finalized=True,
                )

    def metadata(self, job_id: str) -> dict:
        """Return durable output metadata without reading or decoding output bytes."""
        validate_job_id(job_id)
        with self._job_lock(job_id):
            meta = self._read_meta(job_id)
            log_path = self.log_path(job_id)
            try:
                total_bytes = log_path.stat().st_size
            except FileNotFoundError:
                total_bytes = 0
            except OSError as exc:
                raise OutputStorageError(f"cannot stat output file: {exc}") from exc
            return {
                "truncated": meta["truncated"] or total_bytes > self.max_job_bytes,
                "dropped_bytes": meta["dropped_bytes"],
                "invalid_utf8_bytes": meta["invalid_utf8_bytes"],
                "finalized": meta["finalized"],
                "total_bytes": total_bytes,
                "max_job_bytes": self.max_job_bytes,
            }

    def read(
        self,
        job_id: str,
        *,
        offset: int = 0,
        limit: int | None = None,
    ) -> OutputChunk:
        """Read a bounded, UTF-8-aligned chunk from ``offset``."""
        validate_job_id(job_id)
        if type(offset) is not int or offset < 0:
            raise OutputValidationError("offset must be a non-negative integer")
        if limit is None:
            limit = self.default_read_bytes
        if type(limit) is not int or limit <= 0 or limit > self.max_read_bytes:
            raise OutputValidationError(
                f"limit must be between 1 and {self.max_read_bytes} bytes"
            )
        with self._job_lock(job_id):
            log_path = self.log_path(job_id)
            meta = self._read_meta(job_id)
            is_finalized = meta["finalized"]
            try:
                fd = os.open(log_path, os.O_RDONLY | _O_NOFOLLOW)
            except FileNotFoundError:
                if offset > 0:
                    raise OutputValidationError("offset exceeds output size")
                return OutputChunk(
                    text="",
                    offset=0,
                    next_offset=0,
                    total_bytes=0,
                    has_more=False,
                    truncated=meta["truncated"],
                    dropped_bytes=meta["dropped_bytes"],
                    finalized=is_finalized,
                    invalid_utf8_bytes=meta["invalid_utf8_bytes"],
                )
            except OSError as exc:
                raise OutputStorageError(f"cannot open output file for read: {exc}") from exc
            try:
                st = os.fstat(fd)
                if not stat.S_ISREG(st.st_mode) or (st.st_mode & 0o077):
                    raise OutputValidationError("output file permissions or type invalid")
                total_bytes = st.st_size
                if offset > total_bytes:
                    raise OutputValidationError("offset exceeds output size")
                raw = os.pread(fd, limit, offset)
                at_eof = (offset + len(raw)) >= total_bytes
                trimmed = _trim_incomplete_utf8(
                    raw, flush_incomplete=(is_finalized and at_eof)
                )
                if not trimmed and raw and (not at_eof or len(raw) == limit):
                    raise OutputValidationError(
                        f"read limit ({limit} bytes) is smaller than the next UTF-8 character at offset {offset}"
                    )
            except OutputValidationError:
                raise
            except OSError as exc:
                raise OutputStorageError(f"failed reading worker output: {exc}") from exc
            finally:
                os.close(fd)

        next_offset = offset + len(trimmed)
        return OutputChunk(
            text=trimmed.decode("utf-8", errors="replace"),
            offset=offset,
            next_offset=next_offset,
            total_bytes=total_bytes,
            has_more=next_offset < total_bytes,
            truncated=meta["truncated"] or total_bytes > self.max_job_bytes,
            dropped_bytes=meta["dropped_bytes"],
            finalized=is_finalized,
            invalid_utf8_bytes=meta["invalid_utf8_bytes"],
        )
