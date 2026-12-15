"""Retry policy and the system interface.

Deliberately boring. The interesting failure in a sync engine is never the HTTP
call, it is what the engine concludes when the call fails.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Protocol


class RateLimited(Exception):
    """Retryable. The remote asked us to slow down."""

    def __init__(self, retry_after: float = 1.0) -> None:
        super().__init__(f"rate limited, retry after {retry_after}s")
        self.retry_after = retry_after


class Transient(Exception):
    """Retryable. A 5xx, a timeout, a reset connection."""


class Permanent(Exception):
    """Not retryable. A 4xx that will fail identically forever.

    Retrying these is how a sync engine turns one bad record into a rate-limit
    ban for every other record behind it.
    """


class System(Protocol):
    name: str

    def upsert(self, identity_key: str, record: dict[str, Any]) -> str: ...

    # Optional: `get(identity_key) -> dict | None`, the record the system holds
    # now. The engine uses it only when resuming an interrupted event, to learn
    # whether the write landed before the crash.


@dataclass
class RetryPolicy:
    attempts: int = 4
    base_delay: float = 0.5
    factor: float = 2.0
    max_delay: float = 30.0
    # Injected so tests are deterministic and do not actually sleep.
    sleep: Callable[[float], None] = field(default=lambda _s: None)

    def delay_for(self, attempt: int) -> float:
        """Exponential backoff, capped. attempt is 1-based."""
        return min(self.base_delay * (self.factor ** (attempt - 1)), self.max_delay)

    def run(self, op: Callable[[], Any]) -> Any:
        """Run op with retries. Permanent errors are never retried."""
        last: Exception | None = None
        for attempt in range(1, self.attempts + 1):
            try:
                return op()
            except Permanent:
                raise
            except RateLimited as exc:
                last = exc
                if attempt == self.attempts:
                    break
                # Honour the remote's own number when it is larger than ours.
                self.sleep(max(self.delay_for(attempt), exc.retry_after))
            except Transient as exc:
                last = exc
                if attempt == self.attempts:
                    break
                self.sleep(self.delay_for(attempt))
        assert last is not None
        raise last
