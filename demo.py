"""Replay two modes competing for a three-slot inference pool."""
from admission import Gate


def main():
    gate = Gate(3, 120, reserve_slots=1, reserve_tokens=30, clock=lambda: 0)
    names = {}

    def arrive(name, mode, tokens, **settings):
        ticket = gate.submit(mode, tokens, **settings)
        names[ticket] = name
        return ticket

    def dispatch():
        grants = gate.poll()
        started = ", ".join(names[g.ticket] for g in grants) or "none"
        state = gate.snapshot()
        print(f"Started {started:<22}  running {state['running']}  "
              f"tokens {state['tokens']:3}/120  waiting {state['waiting']}")
        return grants

    arrive("batch 1", "text", 45)
    arrive("batch 2", "text", 45)
    arrive("batch 3", "text", 45)
    initial = dispatch()
    arrive("live chat", "text", 30, foreground=True)
    chat = dispatch()
    arrive("image", "vision", 80)
    arrive("late batch", "text", 30, priority=9)
    for grant in initial + chat:
        gate.release(grant.ticket)
    for _ in range(3):
        for grant in dispatch():
            gate.release(grant.ticket)


if __name__ == "__main__":
    main()
