import random
import unittest
from concurrent.futures import ThreadPoolExecutor

from admission import Gate


def tickets(gate):
    return [g.ticket for g in gate.poll()]


class AdmissionTests(unittest.TestCase):
    def test_slots(self):
        gate = Gate(2, 100, reserve_slots=1)
        gate.submit("a", 5)
        gate.submit("a", 5)
        self.assertEqual(tickets(gate), [1])
        gate.release(1)
        self.assertEqual(tickets(gate), [2])

    def test_foreground_reserve(self):
        gate = Gate(3, 100, reserve_slots=1, reserve_tokens=30)
        gate.submit("a", 70)
        gate.submit("a", 1, priority=0)
        self.assertEqual(tickets(gate), [1])
        gate.submit("a", 30, foreground=True)
        self.assertEqual(tickets(gate), [3])
        self.assertEqual(gate.snapshot()["tokens"], 100)
        self.assertEqual(tickets(gate), [])
        gate.release(1)
        self.assertEqual(tickets(gate), [2])

    def test_reserve_not_double_counted(self):
        gate = Gate(3, 100, reserve_slots=1, reserve_tokens=20)
        gate.submit("a", 20, foreground=True)
        gate.submit("a", 45)
        gate.submit("a", 35)
        self.assertEqual(tickets(gate), [1, 2, 3])

    def test_foreground_still_obeys_budget(self):
        gate = Gate(2, 100)
        gate.submit("a", 51, foreground=True)
        gate.submit("a", 50, foreground=True)
        self.assertEqual(tickets(gate), [1])

    def test_mode_barrier(self):
        gate = Gate(3, 100)
        gate.submit("a", 10)
        self.assertEqual(tickets(gate), [1])
        gate.submit("b", 10)
        gate.submit("a", 10, priority=9, foreground=True)
        self.assertEqual(tickets(gate), [])
        self.assertTrue(gate.snapshot()["draining"])
        gate.release(1)
        self.assertEqual(tickets(gate), [2])
        gate.release(2)
        self.assertEqual(tickets(gate), [3])

    def test_priority_and_first_in_ties(self):
        gate = Gate(3, 100, clock=lambda: 0)
        for p in [0, 3, 3]:
            gate.submit("a", 1, priority=p)
        self.assertEqual(tickets(gate), [2, 3, 1])

    def test_aging(self):
        now = [0]
        gate = Gate(1, 100, age_seconds=2, clock=lambda: now[0])
        gate.submit("a", 50)
        now[0] = 18
        gate.submit("a", 50, priority=9)
        self.assertEqual(tickets(gate), [1])

    def test_bypass_bound(self):
        gate = Gate(1, 100, max_bypasses=2, clock=lambda: 0)
        gate.submit("a", 60)
        for _ in range(3):
            gate.submit("a", 10, priority=1)
        for ticket in (2, 3, 1):
            self.assertEqual(tickets(gate), [ticket])
            gate.release(ticket)

    def test_large_head_avoids_starvation(self):
        gate = Gate(3, 100)
        gate.submit("a", 60)
        gate.submit("a", 70)
        gate.submit("a", 10)
        self.assertEqual(tickets(gate), [1])
        gate.release(1)
        self.assertEqual(tickets(gate), [2, 3])

    def test_cancellation_removes_mode_barrier(self):
        gate = Gate(2, 100)
        gate.submit("a", 5)
        gate.submit("b", 10)
        gate.submit("a", 5)
        self.assertEqual(tickets(gate), [1])
        self.assertFalse(gate.cancel(1))
        self.assertTrue(gate.cancel(2))
        self.assertFalse(gate.cancel(2))
        self.assertEqual(tickets(gate), [3])
        gate.release(1)
        with self.assertRaises(KeyError):
            gate.release(1)

    def test_overflow(self):
        gate = Gate(1, 100, max_queue=1)
        gate.submit("a", 10)
        with self.assertRaises(OverflowError):
            gate.submit("a", 5)

    def test_invalid_configuration(self):
        for options in ({"reserve_tokens": 100}, {"reserve_slots": 2},
                        {"age_seconds": 0}, {"max_queue": True}, {"age_seconds": float("nan")}):
            with self.assertRaises(ValueError):
                Gate(2, 100, **options)

    def test_invalid_jobs(self):
        gate = Gate(2, 100, reserve_tokens=30)
        for mode, n in [("", 1), ("  ", 2), ("a", 0), ("a", True), ("a", 71)]:
            with self.assertRaises(ValueError):
                gate.submit(mode, n)
        self.assertEqual(gate.snapshot()["waiting"], 0)

    def test_threaded_claims_exactly_once(self):
        gate = Gate(12, 120)
        with ThreadPoolExecutor(max_workers=8) as pool:
            expected = list(pool.map(lambda _: gate.submit("a", 10), range(80)))
            claims = list(pool.map(lambda _: tickets(gate), range(8)))
            flat = [i for batch in claims for i in batch]
            self.assertEqual(len(flat), 12)
            self.assertEqual(len(set(flat)), 12)
            self.assertTrue(set(flat) <= set(expected))
            list(pool.map(gate.release, flat))
            self.assertEqual(gate.snapshot()["running"], 0)

    def test_seeded_arrivals(self):
        gen = random.Random(83)
        gate = Gate(4, 120, reserve_slots=1, reserve_tokens=20, clock=lambda: 0)
        active = {}
        for _ in range(400):
            if active and gen.random() < 0.8:
                ticket = gen.choice(list(active))
                gate.release(ticket)
                del active[ticket]
            gate.submit(gen.choice("aab"), gen.randint(1, 100),
                        foreground=gen.choice([True, False]), priority=gen.randrange(10))
            for grant in gate.poll():
                active[grant.ticket] = grant
            self.assertLessEqual(len({g.mode for g in active.values()}), 1)
            self.assertLessEqual(len(active), 4)
            self.assertLessEqual(sum(g.tokens for g in active.values()), 120)
            background = [g for g in active.values() if not g.foreground]
            self.assertLessEqual(len(background), 3)
            self.assertLessEqual(sum(g.tokens for g in background), 100)


if __name__ == "__main__":
    unittest.main()
