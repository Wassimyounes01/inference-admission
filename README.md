![Inference Admission](assets/cover.svg)

# Inference Admission

**Keep room for live chat while background work runs.** This small Python library decides which requests may start on a shared inference pool. It tracks concurrent slots and reserved context tokens together, then drains one mode before switching to another.

**[Download ZIP](../../releases/download/v1.0.0/inference-admission-1.0.0.zip)** &nbsp; · &nbsp; [SHA-256](../../releases/download/v1.0.0/SHA256SUMS.txt) &nbsp; · &nbsp; [Release notes](../../releases/tag/v1.0.0)

**Python 3.10+** · **Standard library only** · **Thread-safe within one process**

## Can someone still ask a question while a batch runs?

A team runs a chat window while a folder of notes is being summarized. In the demo, two background jobs use 90 of 120 tokens. The third waits. A 30-token chat can still start immediately in the reserved slot.

- **Interactive editors** — Protect space for a writer's next question while older documents are processed in the background.
- **Shared hardware** — Let a text batch finish before switching to an image workload. Later text jobs wait their turn instead of delaying the switch indefinitely.

> [!TIP]
> Run `python demo.py` and follow the changing reservations in [the six-request replay](demo.py).

This tracks capacity within one process. Your application starts the work and must release each reservation, including after errors.

## Switch from catalog tagging to translation without starving the translator

A queue that fills every free slot with more of the current work can leave a different model mode waiting indefinitely during a busy import.

**Worked example** — Give the gate two slots and a 1,000-token pool. Start a 300-token tagging request. Queue a 300-token translation in another mode, followed by another tag. Poll again. The snapshot should show `draining` while the first tag runs, even with a spare slot. Release the first ticket and poll. The translation gets the next turn before the new tag.

**What you gain** — A continuous stream of new tags cannot extend that first batch past the waiting mode change. Follow the ticket order to verify the switch.

**When to keep it simple** — One mode with a single user may need only a queue. Your application must release tickets and handle model changes.

[Compare related tools](../../../genesis-suite/blob/codex/initial-release/TOOLS.md) · [Test against your current workflow](../../../genesis-suite/blob/codex/initial-release/WORKFLOWS.md)

## Watch six requests compete

From the extracted folder, run the deterministic replay and tests.

```sh
python demo.py
python -m unittest -v
```

The [demo](demo.py) uses a miniature pool with three slots and 120 tokens. It protects one slot and 30 tokens for interactive requests.

| Event | Admitted | Tokens in use | Why |
| --- | --- | ---: | --- |
| Three 45-token jobs arrive | Batch 1 and 2 | 90 | Background work has reached its share. |
| A 30-token chat arrives | Live chat | 120 | The reserved capacity fits it exactly. |
| The first three finish | Batch 3 | 45 | This job was waiting before the switch. |
| The last old job finishes | Image | 80 | The next mode can now take the pool. |
| The image finishes | Late batch | 30 | Its high priority could not jump the mode boundary. |

These are simulated reservations. The demo needs no model or server.

## Connect your dispatcher

Copy [admission.py](admission.py) into your application. A successful `poll()` reserves capacity immediately. Hand each grant to a worker and release its ticket on completion, including failed starts.

```python
from admission import Gate

gate = Gate(slots=4, tokens=16000, reserve_slots=1, reserve_tokens=4000)
batch = gate.submit("text", 10000)
chat = gate.submit("text", 3500, foreground=True, priority=5)

for grant in gate.poll():
    try:
        print(grant.ticket, grant.mode, grant.tokens)
    finally:
        gate.release(grant.ticket)

print(gate.snapshot())
```

Replace the print with your own work. For asynchronous dispatch, release inside the worker’s completion handler. Poll again on arrivals, cancellations and completions. If you poll from multiple threads, each ticket is granted once.

## Choose a policy

- **Reserve both resources.** Supply a conservative token estimate including formatted input, maximum output and padding. Background requests share the unreserved portion. Foreground requests may use the full pool. An impossible request raises `ValueError` immediately.
- **Keep compatible requests together.** A mode names jobs that can share one backend configuration. A different queued mode closes the current batch to later arrivals. The caller is responsible for actually switching the backend.
- **Bound priority jumps.** Higher priorities from 0 through 9 go first within a batch. Waiting earns one point every five seconds or every three bypasses, whichever gives the larger bonus. Ties favor the oldest request. Configure `age_seconds` and `max_bypasses` to change these intervals.
- **Let large jobs accumulate room.** A blocked leading job normally stops admission. A fitting foreground job can still use the protected slot and token allowance when a background request is blocked. Some capacity may intentionally sit idle.
- **Handle overload.** The default backlog is 1,024 waiting jobs. A full queue raises `OverflowError`. Use `cancel(ticket)` for pending work and `release(ticket)` for active work. Stale releases raise `KeyError`.

## Operating limits

One gate coordinates one process. Its state stays in memory. The caller manages timeouts, actual token accounting, model changes and recovery from failed workers. A job that never releases its ticket can delay a mode switch. The gate never preempts a running job.

[Read the test cases](test_admission.py) for concurrent polling, queue pressure, mode changes and 400 seeded arrivals.
