"""Worker abstraction and mock implementations for Switchyard."""

from abc import ABC, abstractmethod
import os
from typing import Any, Optional, Set

from switchyard.models import Cost, Result, Speed, Task


def verify_process_group_terminated(process: Any, *, session_isolated: bool) -> bool:
    """Conservatively verify that a session-isolated worker process group has exited.

    Returns True only on POSIX when ``start_new_session=True`` was used, the
    direct child has a concrete returncode, and ``os.killpg(pid, 0)`` confirms
    no processes remain in the group. Descendants that escaped via ``setsid()``
    or ``setpgid()`` cannot be observed by process-group probing.
    """
    if not session_isolated or os.name != "posix":
        return False
    pid = getattr(process, "pid", None)
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        return False
    if getattr(process, "returncode", None) is None:
        return False
    try:
        os.killpg(pid, 0)
    except ProcessLookupError:
        return True
    except OSError:
        return False
    return False


class Worker(ABC):
    """Abstract base worker representing an external agent."""

    def __init__(
        self,
        name: str,
        capabilities: Set[str],
        speed: Speed = Speed.MEDIUM,
        cost: Cost = Cost.MEDIUM,
        available: bool = True,
    ) -> None:
        self.name = name
        self.capabilities = set(capabilities)
        self.speed = speed
        self.cost = cost
        self.available = available

    def is_available(self) -> bool:
        """Check if worker is currently available."""
        return self.available

    @abstractmethod
    async def execute(self, task: Task) -> Result:
        """Execute a task and return the result."""
        pass

    def __repr__(self) -> str:
        return (
            f"Worker(name={self.name!r}, capabilities={self.capabilities!r}, "
            f"speed={self.speed.value!r}, cost={self.cost.value!r}, available={self.available})"
        )


class MockWorker(Worker):
    """Mock worker configurable for testing and demonstration."""

    def __init__(
        self,
        name: str,
        capabilities: Set[str],
        speed: Speed = Speed.MEDIUM,
        cost: Cost = Cost.MEDIUM,
        available: bool = True,
        response_template: Optional[str] = None,
    ) -> None:
        super().__init__(name, capabilities, speed, cost, available)
        self.response_template = response_template or f"Executed by {name}: {{prompt}}"

    async def execute(self, task: Task) -> Result:
        output = self.response_template.format(prompt=task.prompt)
        return Result(
            output=output,
            worker_name=self.name,
            success=True,
            metadata={"speed": self.speed.value, "cost": self.cost.value},
        )


class MockCoder(MockWorker):
    """Fast, capable, high-cost coding worker."""

    def __init__(self, name: str = "mock-coder", available: bool = True) -> None:
        super().__init__(
            name=name,
            capabilities={"coding", "debugging", "repo-editing"},
            speed=Speed.FAST,
            cost=Cost.HIGH,
            available=available,
        )


class MockReasoner(MockWorker):
    """Medium-speed, low-cost reasoning worker."""

    def __init__(self, name: str = "mock-reasoner", available: bool = True) -> None:
        super().__init__(
            name=name,
            capabilities={"reasoning", "analysis", "summarization"},
            speed=Speed.MEDIUM,
            cost=Cost.LOW,
            available=available,
        )


class MockCheapWorker(MockWorker):
    """Slow, free coding worker for simple tasks."""

    def __init__(self, name: str = "mock-cheap-worker", available: bool = True) -> None:
        super().__init__(
            name=name,
            capabilities={"coding", "quick-edits"},
            speed=Speed.SLOW,
            cost=Cost.FREE,
            available=available,
        )
