"""Durable cross-supervisor workspace ownership and exclusion (P2.2a).

Prevents independent supervisors (with separate state directories and journals)
from dispatching conflicting work into the same canonical Git checkout or
worktree.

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

LOCK_DIR_ENV = "SWITCHYARD_WORKSPACE_LOCK_DIR"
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


def default_lock_dir() -> Path:
    override = os.environ.get(LOCK_DIR_ENV)
    if override:
        return Path(override).expanduser()
    xdg = os.environ.get("XDG_STATE_HOME")
    base = Path(xdg).expanduser() if xdg else (Path.home() / ".local" / "state")
    return base / "switchyard" / "workspace-locks"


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


class WorkspaceLockStore:
    """Cross-supervisor durable workspace ownership store."""

    def __init__(self, lock_dir: Path | None = None):
        raw = Path(lock_dir) if lock_dir is not None else default_lock_dir()
        raw = raw.expanduser()
        if os.path.islink(raw):
            raise WorkspaceLockError("workspace lock directory must not be a symlink")
        try:
            raw.mkdir(parents=True, mode=0o700, exist_ok=True)
            st = os.lstat(raw)
        except OSError as exc:
            raise WorkspaceLockError(f"cannot initialize workspace lock directory: {exc}") from exc
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            raise WorkspaceLockError("workspace lock directory must be a real directory")
        if st.st_mode & 0o077:
            raise WorkspaceLockError("workspace lock directory must be private (chmod 700)")
        self.lock_dir = raw.resolve(strict=True)

    def _lock_path(self, ws_id: str) -> Path:
        return self.lock_dir / f"{ws_id}.lock"

    def _owner_path(self, ws_id: str) -> Path:
        return self.lock_dir / f"{ws_id}.owner.json"

    @contextmanager
    def _mutex(self, ws_id: str, *, timeout: float = _LOCK_TIMEOUT):
        if os.path.islink(self.lock_dir):
            raise WorkspaceLockError("workspace lock directory must not be a symlink")
        lock_file = self._lock_path(ws_id)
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

    def _read_owner_unlocked(self, ws_id: str) -> dict | None:
        path = self._owner_path(ws_id)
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

    def _write_owner_unlocked(self, ws_id: str, owner: WorkspaceOwner) -> None:
        path = self._owner_path(ws_id)
        tmp = self.lock_dir / f".{ws_id}.{os.getpid()}.owner.tmp"
        encoded = (json.dumps(owner.to_dict(), sort_keys=True) + "\n").encode("utf-8")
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
            _fsync_dir(self.lock_dir)
        except WorkspaceLockError:
            _unlink_quietly(tmp)
            raise
        except OSError as exc:
            _unlink_quietly(tmp)
            raise WorkspaceLockError(f"cannot persist workspace owner record: {exc}") from exc

    def owner(self, root: Path) -> dict | None:
        """Return the durable owner record for ``root``, or None if unowned."""
        try:
            canonical = Path(root).expanduser().resolve(strict=False)
            ws_id = workspace_id_for(canonical)
        except WorkspaceLockError:
            return self._find_owner_by_root(root)
        except OSError as exc:
            raise WorkspaceLockError(f"workspace path cannot be resolved: {exc}") from exc
        with self._mutex(ws_id):
            return self._read_owner_unlocked(ws_id)

    def _find_owner_by_root(self, root: Path) -> dict | None:
        try:
            target = str(Path(root).expanduser().resolve(strict=False))
        except OSError:
            return None
        for entry in sorted(self.lock_dir.glob("*.owner.json")):
            ws_id = entry.name[:-len(".owner.json")]
            with self._mutex(ws_id):
                rec = self._read_owner_unlocked(ws_id)
                if rec is not None and rec.get("workspace_root") == target:
                    return rec
        return None

    def find_stranded_owner(
        self,
        *,
        job_id: str,
        state_db: Path,
        root: Path | None = None,
    ) -> dict | None:
        """Locate a durable owner record matching ``(job_id, state_db)``."""
        resolved_db = str(Path(state_db).expanduser().resolve(strict=False))
        if root is not None:
            rec = self.owner(root)
            if rec is not None:
                ids = list(rec.get("job_ids") or [rec.get("job_id")])
                if rec.get("state_db") == resolved_db and job_id in ids:
                    return rec
        for entry in sorted(self.lock_dir.glob("*.owner.json")):
            ws_id = entry.name[:-len(".owner.json")]
            with self._mutex(ws_id):
                rec = self._read_owner_unlocked(ws_id)
                if rec is None:
                    continue
                ids = list(rec.get("job_ids") or [rec.get("job_id")])
                if rec.get("state_db") == resolved_db and job_id in ids:
                    return rec
        return None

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
        ws_id, dev, ino = workspace_identity(canonical)
        pid = os.getpid() if supervisor_pid is None else supervisor_pid
        resolved_state_dir = str(Path(state_dir).expanduser().resolve(strict=False))
        resolved_state_db = str(Path(state_db).expanduser().resolve(strict=False))
        lock_domain = str(self.lock_dir)
        with self._mutex(ws_id):
            existing = self._read_owner_unlocked(ws_id)
            if existing is not None:
                same_db = existing.get("state_db") == resolved_state_db
                existing_ids = list(existing.get("job_ids") or [existing.get("job_id")])
                if same_db and (job_id in existing_ids or not exclusive_same_db):
                    if job_id not in existing_ids:
                        existing_ids.append(job_id)
                        updated = {**existing, "job_ids": existing_ids}
                        tmp = self.lock_dir / f".{ws_id}.{os.getpid()}.owner.tmp"
                        encoded = (json.dumps(updated, sort_keys=True) + "\n").encode("utf-8")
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
                        os.replace(tmp, self._owner_path(ws_id))
                        _fsync_dir(self.lock_dir)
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
            self._write_owner_unlocked(ws_id, record)
            return record

    def release(
        self,
        root: Path | None,
        job_id: str,
        *,
        state_db: Path | None = None,
        workspace_id: str | None = None,
    ) -> bool:
        """Release durable ownership of ``root`` (or ``workspace_id``) if owned by ``job_id``."""
        ws_id = workspace_id
        if ws_id is None:
            if root is None:
                raise WorkspaceLockError("root or workspace_id is required for release")
            try:
                canonical = Path(root).expanduser().resolve(strict=False)
                ws_id = workspace_id_for(canonical)
            except WorkspaceLockError:
                rec = self._find_owner_by_root(root)
                if rec is None:
                    return False
                ws_id = str(rec["workspace_id"])
            except OSError as exc:
                raise WorkspaceLockError(f"workspace path cannot be resolved for release: {exc}") from exc
        resolved_db = (
            str(Path(state_db).expanduser().resolve(strict=False))
            if state_db is not None
            else None
        )
        with self._mutex(ws_id):
            existing = self._read_owner_unlocked(ws_id)
            if existing is None:
                return False
            existing_domain = existing.get("lock_domain")
            if existing_domain is not None and existing_domain != str(self.lock_dir):
                raise WorkspaceLockError(
                    f"ownership record lock_domain {existing_domain!r} does not match {str(self.lock_dir)!r}"
                )
            existing_ids = [jid for jid in (existing.get("job_ids") or [existing.get("job_id")]) if isinstance(jid, str)]
            if job_id not in existing_ids:
                return False
            if resolved_db is not None and existing.get("state_db") != resolved_db:
                return False
            remaining = [jid for jid in existing_ids if jid != job_id]
            if remaining:
                updated = {**existing, "job_id": remaining[0], "job_ids": remaining}
                tmp = self.lock_dir / f".{ws_id}.{os.getpid()}.owner.tmp"
                encoded = (json.dumps(updated, sort_keys=True) + "\n").encode("utf-8")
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
                os.replace(tmp, self._owner_path(ws_id))
                _fsync_dir(self.lock_dir)
                return True
            try:
                self._owner_path(ws_id).unlink()
            except FileNotFoundError:
                return False
            except OSError as exc:
                raise WorkspaceLockError(f"cannot release workspace owner record: {exc}") from exc
            _fsync_dir(self.lock_dir)
            return True
