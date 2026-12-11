"""Durable cross-supervisor workspace ownership and exclusion (P2.2a).

Prevents independent supervisors (with separate state directories, journals,
and environment variables) from dispatching conflicting work into the same
canonical Git checkout or worktree.

Authoritative locking domain:
Each Git checkout or worktree has a unique, environment-independent locking
domain under its resolved Git metadata directory (``<git_dir>/switchyard``).
Standard checkouts use ``<root>/.git/switchyard``; ``git worktree`` checkouts
resolve their ``gitdir:`` target so independent worktrees lock independently
and execute concurrently, while aliases, symlinks, and case-insensitive path
variants resolve to the exact same ``(st_dev, st_ino)`` and locking domain.

Two-layer design:
1. A short-lived ``fcntl.flock`` mutex (``<workspace_id>.lock``) serializes
   acquire/inspect/release operations across processes.
2. A durable ownership record (``<workspace_id>.owner.json``) persisted via
   fsync + atomic replace + directory fsync represents workspace quarantine.

An expired process lock (e.g. after supervisor SIGKILL) never clears the
durable ownership record; ownership is released only after verified worker
termination and durable completion, or explicit operator reconciliation.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import stat
import time

_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
_LOCK_TIMEOUT = 2.0
_LOCK_POLL = 0.005


class WorkspaceLockError(RuntimeError):
    """Raised when workspace lock storage fails or cannot be trusted (fail closed)."""


class WorkspaceBusyError(RuntimeError):
    """Raised when a canonical workspace is already owned or quarantined."""

    def __init__(self, message: str, owner: dict | None = None):
        super().__init__(message)
        self.owner = owner


@dataclass(frozen=True)
class WorkspaceOwner:
    workspace_id: str
    workspace_root: str
    device: int
    inode: int
    lock_domain: str
    job_id: str
    state_dir: str
    state_db: str
    supervisor_generation: str
    supervisor_pid: int
    acquired_at: float

    def to_dict(self) -> dict:
        return {
            "version": 2,
            "workspace_id": self.workspace_id,
            "workspace_root": self.workspace_root,
            "device": self.device,
            "inode": self.inode,
            "lock_domain": self.lock_domain,
            "job_id": self.job_id,
            "state_dir": self.state_dir,
            "state_db": self.state_db,
            "supervisor_generation": self.supervisor_generation,
            "supervisor_pid": self.supervisor_pid,
            "acquired_at": self.acquired_at,
        }


def canonical_workspace_root(path: Path) -> Path:
    """Resolve symlinks and aliases to a canonical Git checkout or worktree root."""
    try:
        resolved = Path(path).expanduser().resolve(strict=True)
    except OSError as exc:
        raise WorkspaceLockError(f"workspace path cannot be resolved: {exc}") from exc
    if not resolved.is_dir() or not (resolved / ".git").exists():
        raise WorkspaceLockError(
            f"workspace {resolved} is not an existing Git checkout or worktree"
        )
    return resolved


def resolve_git_dir(canonical_root: Path) -> Path:
    """Resolve the authoritative Git metadata directory for a checkout or worktree."""
    dot_git = canonical_root / ".git"
    try:
        resolved_dot_git = dot_git.resolve(strict=True)
    except OSError as exc:
        raise WorkspaceLockError(f"cannot resolve .git for {canonical_root}: {exc}") from exc
    if resolved_dot_git.is_dir():
        return resolved_dot_git
    if resolved_dot_git.is_file():
        try:
            first_line = resolved_dot_git.read_text(encoding="utf-8").splitlines()[0].strip()
        except (OSError, UnicodeDecodeError, IndexError) as exc:
            raise WorkspaceLockError(f"cannot read gitdir file {resolved_dot_git}: {exc}") from exc
        if not first_line.startswith("gitdir:"):
            raise WorkspaceLockError(f"invalid .git file format in {canonical_root}")
        raw_target = first_line[len("gitdir:"):].strip()
        if not raw_target:
            raise WorkspaceLockError(f"empty gitdir target in {canonical_root}")
        target = Path(raw_target)
        if not target.is_absolute():
            target = canonical_root / target
        try:
            resolved_target = target.resolve(strict=True)
        except OSError as exc:
            raise WorkspaceLockError(f"cannot resolve gitdir target {target}: {exc}") from exc
        if not resolved_target.is_dir():
            raise WorkspaceLockError(f"gitdir target {resolved_target} is not a directory")
        return resolved_target
    raise WorkspaceLockError(f".git in {canonical_root} is neither a directory nor a gitdir file")


def lock_domain_for(canonical_root: Path) -> Path:
    """Return and validate the authoritative per-workspace lock directory."""
    git_dir = resolve_git_dir(canonical_root)
    raw = git_dir / "switchyard"
    if os.path.islink(raw):
        raise WorkspaceLockError("workspace lock directory must not be a symlink")
    try:
        raw.mkdir(mode=0o700, exist_ok=True)
        st = os.lstat(raw)
    except OSError as exc:
        raise WorkspaceLockError(f"cannot initialize workspace lock directory: {exc}") from exc
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        raise WorkspaceLockError("workspace lock directory must be a real directory")
    if st.st_mode & 0o077:
        raise WorkspaceLockError("workspace lock directory must be private (chmod 700)")
    return raw.resolve(strict=True)


def workspace_identity(canonical_root: Path) -> tuple[str, int, int]:
    """Return ``(workspace_id, st_dev, st_ino)`` for an existing directory.

    Using ``(st_dev, st_ino)`` ensures identical filesystem directories on
    case-insensitive filesystems (e.g. APFS/HFS+ on macOS) as well as symlinks
    and aliases map to the exact same lock identity.
    """
    try:
        st = os.stat(canonical_root)
    except OSError as exc:
        raise WorkspaceLockError(f"workspace cannot be statted: {exc}") from exc
    if not stat.S_ISDIR(st.st_mode):
        raise WorkspaceLockError(f"workspace {canonical_root} is not a directory")
    key = f"dev:{st.st_dev}:ino:{st.st_ino}".encode("utf-8")
    return hashlib.sha256(key).hexdigest(), int(st.st_dev), int(st.st_ino)


def workspace_id_for(canonical_root: Path) -> str:
    ws_id, _dev, _ino = workspace_identity(canonical_root)
    return ws_id


def _fsync_dir(path: Path) -> None:
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise WorkspaceLockError(f"cannot open lock directory for fsync: {exc}") from exc
    try:
        os.fsync(fd)
    except OSError as exc:
        raise WorkspaceLockError(f"cannot fsync lock directory: {exc}") from exc
    finally:
        os.close(fd)


def _unlink_quietly(path: Path) -> None:
    try:
        path.unlink()
    except OSError:
        pass


def _same_directory(a: Path, b: str | Path) -> bool:
    pb = Path(b).expanduser().resolve(strict=False)
    if str(a) == str(pb):
        return True
    try:
        return pb.exists() and os.path.samefile(a, pb)
    except OSError:
        return False


class WorkspaceLockStore:
    """Cross-supervisor durable workspace ownership store."""

    def _domain_for(
        self,
        root: Path | None,
        *,
        expected_lock_domain: str | None = None,
    ) -> tuple[Path, str, int, int]:
        if root is not None:
            canonical = canonical_workspace_root(root)
            domain = lock_domain_for(canonical)
            ws_id, dev, ino = workspace_identity(canonical)
        elif expected_lock_domain is not None:
            raw = Path(expected_lock_domain)
            if os.path.islink(raw):
                raise WorkspaceLockError("workspace lock directory must not be a symlink")
            try:
                st = os.lstat(raw)
            except OSError as exc:
                raise WorkspaceLockError(f"cannot access lock domain {raw}: {exc}") from exc
            if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
                raise WorkspaceLockError("workspace lock directory must be a real directory")
            if st.st_mode & 0o077:
                raise WorkspaceLockError("workspace lock directory must be private (chmod 700)")
            domain = raw.resolve(strict=True)
            ws_id, dev, ino = "", 0, 0
        else:
            raise WorkspaceLockError("workspace root or lock_domain is required")

        if expected_lock_domain is not None:
            if not _same_directory(domain, expected_lock_domain):
                raise WorkspaceLockError(
                    f"persisted lock_domain {expected_lock_domain!r} does not match authoritative domain {str(domain)!r}"
                )
        return domain, ws_id, dev, ino

    @staticmethod
    def _lock_path(domain: Path, ws_id: str) -> Path:
        return domain / f"{ws_id}.lock"

    @staticmethod
    def _owner_path(domain: Path, ws_id: str) -> Path:
        return domain / f"{ws_id}.owner.json"

    @contextmanager
    def _mutex(self, domain: Path, ws_id: str, *, timeout: float = _LOCK_TIMEOUT):
        if os.path.islink(domain):
            raise WorkspaceLockError("workspace lock directory must not be a symlink")
        lock_file = self._lock_path(domain, ws_id)
        if os.path.islink(lock_file):
            raise WorkspaceLockError("workspace mutex file must not be a symlink")
        try:
            fd = os.open(lock_file, os.O_CREAT | os.O_RDWR | _O_NOFOLLOW, 0o600)
        except OSError as exc:
            raise WorkspaceLockError(f"cannot open workspace lock file: {exc}") from exc
        deadline = time.monotonic() + timeout
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode) or (st.st_mode & 0o077):
                raise WorkspaceLockError("workspace lock file permissions or type invalid")
            while True:
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except OSError as exc:
                    if exc.errno not in (errno.EACCES, errno.EAGAIN):
                        raise WorkspaceLockError(f"cannot flock workspace lock: {exc}") from exc
                    if time.monotonic() >= deadline:
                        raise WorkspaceLockError("timed out waiting for workspace mutex") from exc
                    time.sleep(_LOCK_POLL)
            yield
        finally:
            os.close(fd)

    def _read_owner_unlocked(self, domain: Path, ws_id: str) -> dict | None:
        path = self._owner_path(domain, ws_id)
        if os.path.islink(path):
            raise WorkspaceLockError("workspace owner record must not be a symlink")
        try:
            fd = os.open(path, os.O_RDONLY | _O_NOFOLLOW)
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise WorkspaceLockError(f"cannot read workspace owner record: {exc}") from exc
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode) or (st.st_mode & 0o077):
                raise WorkspaceLockError("workspace owner record permissions or type invalid")
            with os.fdopen(fd, "r", encoding="utf-8") as stream:
                data = json.load(stream)
            if not isinstance(data, dict) or not isinstance(data.get("job_id"), str):
                raise WorkspaceLockError("corrupt workspace owner record")
            return data
        except WorkspaceLockError:
            raise
        except (OSError, json.JSONDecodeError, ValueError) as exc:
            raise WorkspaceLockError(f"corrupt workspace owner record: {exc}") from exc

    def _write_bytes_atomic(self, domain: Path, path: Path, encoded: bytes) -> None:
        tmp = domain / f".{path.name}.{os.getpid()}.tmp"
        try:
            fd = os.open(tmp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC | _O_NOFOLLOW, 0o600)
            try:
                view = memoryview(encoded)
                while view:
                    written = os.write(fd, view)
                    if written <= 0:
                        raise WorkspaceLockError("short write to workspace owner record")
                    view = view[written:]
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp, path)
            _fsync_dir(domain)
        except WorkspaceLockError:
            _unlink_quietly(tmp)
            raise
        except OSError as exc:
            _unlink_quietly(tmp)
            raise WorkspaceLockError(f"cannot persist workspace owner record: {exc}") from exc

    def owner(self, root: Path, *, expected_lock_domain: str | None = None) -> dict | None:
        """Return the durable owner record for ``root``, or None if unowned."""
        domain, ws_id, _dev, _ino = self._domain_for(root, expected_lock_domain=expected_lock_domain)
        with self._mutex(domain, ws_id):
            return self._read_owner_unlocked(domain, ws_id)

    def acquire(
        self,
        root: Path,
        job_id: str,
        *,
        state_dir: Path,
        state_db: Path,
        supervisor_generation: str,
        supervisor_pid: int | None = None,
        exclusive_same_db: bool = True,
    ) -> WorkspaceOwner:
        """Atomically claim durable ownership of ``root`` for ``job_id``."""
        canonical = canonical_workspace_root(root)
        domain = lock_domain_for(canonical)
        ws_id, dev, ino = workspace_identity(canonical)
        pid = os.getpid() if supervisor_pid is None else supervisor_pid
        resolved_state_dir = str(Path(state_dir).expanduser().resolve(strict=False))
        resolved_state_db = str(Path(state_db).expanduser().resolve(strict=False))
        lock_domain = str(domain)
        with self._mutex(domain, ws_id):
            existing = self._read_owner_unlocked(domain, ws_id)
            if existing is not None:
                same_db = existing.get("state_db") == resolved_state_db
                existing_ids = list(existing.get("job_ids") or [existing.get("job_id")])
                if same_db and (job_id in existing_ids or not exclusive_same_db):
                    if job_id not in existing_ids:
                        existing_ids.append(job_id)
                        updated = {**existing, "job_ids": existing_ids}
                        self._write_bytes_atomic(
                            domain,
                            self._owner_path(domain, ws_id),
                            (json.dumps(updated, sort_keys=True) + "\n").encode("utf-8"),
                        )
                    return WorkspaceOwner(
                        workspace_id=ws_id,
                        workspace_root=str(canonical),
                        device=dev,
                        inode=ino,
                        lock_domain=lock_domain,
                        job_id=job_id,
                        state_dir=resolved_state_dir,
                        state_db=resolved_state_db,
                        supervisor_generation=str(
                            existing.get("supervisor_generation", supervisor_generation)
                        ),
                        supervisor_pid=int(existing.get("supervisor_pid", pid)),
                        acquired_at=float(existing.get("acquired_at", time.time())),
                    )
                raise WorkspaceBusyError(
                    f"workspace {canonical} is reserved/quarantined by job "
                    f"{existing['job_id']} (state_dir={existing.get('state_dir')})",
                    owner=existing,
                )
            record = WorkspaceOwner(
                workspace_id=ws_id,
                workspace_root=str(canonical),
                device=dev,
                inode=ino,
                lock_domain=lock_domain,
                job_id=job_id,
                state_dir=resolved_state_dir,
                state_db=resolved_state_db,
                supervisor_generation=supervisor_generation,
                supervisor_pid=pid,
                acquired_at=time.time(),
            )
            self._write_bytes_atomic(
                domain,
                self._owner_path(domain, ws_id),
                (json.dumps(record.to_dict(), sort_keys=True) + "\n").encode("utf-8"),
            )
            return record

    def release(
        self,
        root: Path | None,
        job_id: str,
        *,
        state_db: Path | None = None,
        workspace_id: str | None = None,
        expected_lock_domain: str | None = None,
    ) -> bool:
        """Release durable ownership of ``root`` if owned by ``job_id`` and matching ``state_db``."""
        domain, computed_ws_id, _dev, _ino = self._domain_for(
            root, expected_lock_domain=expected_lock_domain
        )
        ws_id = workspace_id or computed_ws_id
        if not ws_id:
            raise WorkspaceLockError("workspace_id is required when releasing without root")
        resolved_db = (
            str(Path(state_db).expanduser().resolve(strict=False))
            if state_db is not None
            else None
        )
        with self._mutex(domain, ws_id):
            existing = self._read_owner_unlocked(domain, ws_id)
            if existing is None:
                return False
            existing_domain = existing.get("lock_domain")
            if existing_domain is not None and not _same_directory(domain, existing_domain):
                raise WorkspaceLockError(
                    f"ownership record lock_domain {existing_domain!r} does not match {str(domain)!r}"
                )
            existing_ids = [
                jid for jid in (existing.get("job_ids") or [existing.get("job_id")]) if isinstance(jid, str)
            ]
            if job_id not in existing_ids:
                return False
            if resolved_db is not None and existing.get("state_db") != resolved_db:
                return False
            remaining = [jid for jid in existing_ids if jid != job_id]
            if remaining:
                updated = {**existing, "job_id": remaining[0], "job_ids": remaining}
                self._write_bytes_atomic(
                    domain,
                    self._owner_path(domain, ws_id),
                    (json.dumps(updated, sort_keys=True) + "\n").encode("utf-8"),
                )
                return True
            try:
                self._owner_path(domain, ws_id).unlink()
            except FileNotFoundError:
                return False
            except OSError as exc:
                raise WorkspaceLockError(f"cannot release workspace owner record: {exc}") from exc
            _fsync_dir(domain)
            return True
