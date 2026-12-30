"""Thread-safe, nonblocking admission gate for one shared inference pool."""
import math
import threading
import time
from dataclasses import dataclass


def _integer(value, minimum):
    if type(value) is not int or value < minimum:
        raise ValueError("Expected an integer within bounds")


@dataclass(frozen=True)
class Grant:
    ticket: int
    mode: str
    tokens: int
    foreground: bool


@dataclass
class _Pending:
    grant: Grant
    priority: int
    queued: float
    bypasses: int = 0


class Gate:
    """Queue live requests and atomically reserve slots and tokens on poll()."""

    def __init__(self, slots, tokens, *, reserve_slots=0, reserve_tokens=0,
                 age_seconds=5, max_bypasses=3, max_queue=1024, clock=time.monotonic):
        for n in (slots, tokens, max_bypasses, max_queue):
            _integer(n, 1)
        for n in (reserve_slots, reserve_tokens):
            _integer(n, 0)
        if reserve_slots >= slots or reserve_tokens >= tokens:
            raise ValueError("Reserve must leave space for background work")
        if (type(age_seconds) not in (float, int) or not math.isfinite(age_seconds)
                or age_seconds <= 0 or not callable(clock)):
            raise ValueError("Supply a positive aging interval and a clock")
        self._slots, self._tokens = slots, tokens
        self._rs, self._rt = reserve_slots, reserve_tokens
        self._age, self._bypasses = age_seconds, max_bypasses
        self._clock = clock
        self._max_queue = max_queue
        self._lock = threading.Lock()
        self._running = {}
        self._queue = []
        self._counter = 0

    def submit(self, mode, tokens, *, foreground=False, priority=0):
        """Enqueue a request and return a unique integer ticket for this gate."""
        _integer(tokens, 1)
        _integer(priority, 0)
        if priority > 9 or type(foreground) is not bool:
            raise ValueError("Priority must be 0 to 9 and foreground must be Boolean")
        if type(mode) is not str or not mode.strip():
            raise ValueError("Supply a nonempty mode name")
        if tokens > self._tokens - (0 if foreground else self._rt):
            raise ValueError("Request can never fit its token budget")
        with self._lock:
            if len(self._queue) >= self._max_queue:
                raise OverflowError("Waiting queue is full")
            self._counter += 1
            grant = Grant(self._counter, mode, tokens, foreground)
            self._queue.append(_Pending(grant, priority, self._clock()))
            return grant.ticket

    def _rank(self, request, now):
        elapsed = max(0, now - request.queued)
        bonus = max(int(elapsed // self._age), request.bypasses // self._bypasses)
        return request.priority + bonus, -request.grant.ticket

    def _fits(self, grant):
        active = list(self._running.values())
        if (len(active) >= self._slots or
                sum(g.tokens for g in active) + grant.tokens > self._tokens):
            return False
        if grant.foreground:
            return True
        background = [g for g in active if not g.foreground]
        return (len(background) < self._slots - self._rs and
                sum(g.tokens for g in background) + grant.tokens <= self._tokens - self._rt)

    def _next(self, now):
        # The first different mode closes the batch. New arrivals cannot prolong it.
        mode = (next(iter(self._running.values())).mode if self._running
                else self._queue[0].grant.mode)
        batch = []
        for request in self._queue:
            if request.grant.mode != mode:
                break
            batch.append(request)
        if not batch:
            return None
        first = max(batch, key=lambda r: self._rank(r, now))
        if self._fits(first.grant):
            return first
        # If the leading background request cannot fit, only use reserved capacity.
        # This lets a large request accumulate room as current work completes.
        if first.grant.foreground:
            return None
        interactive = [g for g in self._running.values() if g.foreground]
        candidates = [
            r for r in batch if r.grant.foreground and self._fits(r.grant)
            and len(interactive) < self._rs
            and sum(g.tokens for g in interactive) + r.grant.tokens <= self._rt
        ]
        return max(candidates, key=lambda r: self._rank(r, now), default=None)

    def poll(self):
        """Claim all currently admissible work once. Release every grant after use."""
        grants = []
        with self._lock:
            now = self._clock()
            while self._queue and len(self._running) < self._slots:
                chosen = self._next(now)
                if chosen is None:
                    break
                for older in self._queue:
                    if older is chosen:
                        break
                    older.bypasses += 1
                self._queue.remove(chosen)
                grant = chosen.grant
                self._running[grant.ticket] = grant
                grants.append(grant)
        return grants

    def cancel(self, ticket):
        """Cancel pending work only. Returns False for active or unknown tickets."""
        _integer(ticket, 1)
        with self._lock:
            for request in self._queue:
                if request.grant.ticket == ticket:
                    self._queue.remove(request)
                    return True
        return False

    def release(self, ticket):
        """Free an active reservation. Reject stale or duplicate releases."""
        _integer(ticket, 1)
        with self._lock:
            if self._running.pop(ticket, None) is None:
                raise KeyError("Ticket is not active")

    def snapshot(self):
        with self._lock:
            active = list(self._running.values())
            mode = active[0].mode if active else None
            return {
                "mode": mode,
                "running": len(active),
                "tokens": sum(g.tokens for g in active),
                "waiting": len(self._queue),
                "draining": bool(active and self._queue and self._queue[0].grant.mode != mode),
            }
