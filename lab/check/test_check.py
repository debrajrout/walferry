"""The checker must catch each kind of damage. Run: python -m unittest discover lab/check"""
import random, unittest
from compare import compare, compare_tables, final_state
from history import UNCHANGED, Change, parse
from soak import grew, longest, remarks
from values import from_debezium, from_postgres

K = {"public.t": ["id"]}


def c(op, key, **row):
    return Change(op, (key,), None if op == "d" else {"id": key, **row})


HISTORY = [c("c", 1, v=1), c("c", 2, v=1), c("u", 1, v=2), c("u", 1, v=3), c("d", 2), c("c", 2, v=9), c("u", 1, v=4)]


class Compare(unittest.TestCase):
    def bad(self, got, truth=HISTORY):
        return compare(truth, got)["bad"]

    def test_exact_copy(self):
        self.assertEqual(self.bad(HISTORY), {})

    def test_restart_may_repeat(self):
        for back in range(len(HISTORY)):
            for stop in range(back, len(HISTORY) + 1):
                self.assertEqual(self.bad(HISTORY[:stop] + HISTORY[back:]), {}, (back, stop))

    def test_every_single_loss_is_found(self):
        for i in range(len(HISTORY)):
            self.assertTrue(self.bad(HISTORY[:i] + HISTORY[i + 1:]), i)

    def test_every_swap_within_a_key_is_found(self):
        for i in range(len(HISTORY)):
            for j in range(i + 1, len(HISTORY)):
                if HISTORY[i].key == HISTORY[j].key:
                    got = HISTORY.copy()
                    got[i], got[j] = got[j], got[i]
                    self.assertTrue(self.bad(got), (i, j))

    def test_old_value_after_the_newest(self):
        self.assertIn("stale:", self.bad(HISTORY + [HISTORY[3]]))

    def test_changed_value(self):
        got = HISTORY.copy()
        got[2] = c("u", 1, v=2, extra=1)
        self.assertTrue(self.bad(got))
        got[2] = c("u", 1, v=None)
        self.assertTrue(self.bad(got))

    def test_row_postgres_never_had(self):
        self.assertTrue(self.bad(HISTORY + [c("c", 7, v=1)]))

    def test_nothing_delivered(self):
        self.assertTrue(self.bad([]))

    def test_changes_that_look_alike(self):
        same = [c("c", 1, v=1)] + [c("u", 1, v=5)] * 3
        self.assertEqual(self.bad(same, same), {})
        self.assertTrue(self.bad(same[:-1], same))  # one of three equal updates is missing

    def test_random_damage(self):
        rnd = random.Random(7)
        for _ in range(3000):
            truth, live = [], {}
            for n in range(rnd.randint(2, 25)):
                k = rnd.randint(1, 4)
                if k not in live:
                    truth.append(c("c", k, v=n)); live[k] = 1
                elif rnd.random() < .25:
                    truth.append(c("d", k)); del live[k]
                else:
                    truth.append(c("u", k, v=n))
            self.assertEqual(self.bad(truth, truth), {})
            i = rnd.randrange(len(truth))
            self.assertTrue(self.bad(truth[:i] + truth[i + 1:], truth))


class Copied(unittest.TestCase):
    """A tool that starts late and copies the existing rows."""
    H = [c("c", 1, v=1, big="B"), c("u", 1, v=2, big=UNCHANGED), c("u", 1, v=3, big=UNCHANGED), c("u", 1, v=4, big="C")]

    def bad(self, got, truth=None, once=True):
        return compare(truth or self.H, got, copied=True, once=once)["bad"]

    def r(self, v, big="B"):
        return c("r", 1, v=v, big=big)

    def test_good(self):
        self.assertEqual(self.bad([self.r(4, "C")]), {})
        self.assertEqual(self.bad([self.r(2)] + self.H[2:]), {})
        self.assertEqual(self.bad(self.H[1:]), {}, "changes from the middle of the history")
        self.assertEqual(self.bad([self.r(3)] + self.H[1:]), {}, "the copy was ahead of the stream")
        self.assertEqual(self.bad(self.H[:2] + [self.r(3)] + self.H[2:]), {})

    def test_bad(self):
        self.assertTrue(self.bad(self.H + [self.r(3)]), "an old copy after a newer change")
        self.assertTrue(self.bad(self.H[:3] + [self.r(2)] + self.H[3:]), "older than what was sent")
        self.assertTrue(self.bad([self.r(2), self.H[3]]), "a change is missing after the copy")
        self.assertTrue(self.bad([self.r(3)]), "ends too early")
        self.assertTrue(self.bad([self.r(9)]), "never existed")
        self.assertTrue(self.bad([self.r(3, "C")] + self.H[3:]), "values of two different moments")
        self.assertTrue(self.bad([]), "never copied")

    def test_restart_may_copy_again(self):
        again = [self.r(3), self.H[3], self.r(2), *self.H[2:]]
        self.assertEqual(self.bad(again, once=False), {})
        self.assertTrue(self.bad(again, once=True))

    def test_deleted_before_the_start(self):
        gone = [c("c", 1, v=1, big="B"), c("d", 1)]
        self.assertEqual(self.bad([], gone), {})
        self.assertTrue(self.bad([c("r", 1, v=1, big="B")], gone), "a deleted row came back")

    def test_tables(self):
        real = {(1,): {"id": 1, "v": 4, "big": "C"}}
        zero = {"missing": 0, "extra": 0, "different": 0, "unknown_values": 0}
        self.assertEqual(compare_tables(real, final_state(self.H)), zero)
        self.assertEqual(compare_tables(real, final_state(self.H[:3])), zero | {"different": 1})
        self.assertEqual(compare_tables(real, {}), zero | {"missing": 1})
        self.assertEqual(compare_tables({}, final_state(self.H)), zero | {"extra": 1})
        lost = final_state([c("c", 1, v=4, big=UNCHANGED)])
        self.assertEqual(compare_tables(real, lost), zero | {"unknown_values": 1})


class Parse(unittest.TestCase):
    def one(self, line):
        return parse(line, K)[1]

    def test_insert(self):
        line = """table public.t: INSERT: id[bigint]:1 a[text]:'it''s [x]: y' b[numeric]:1.50 "Odd ""Name"[integer[]]:'{1,2}' n[text]:null z[bit]:B'101' e[text]:''"""
        self.assertEqual(self.one(line), [Change("c", ("1",), {
            "id": "1", "a": "it's [x]: y", "b": "1.50", 'Odd "Name': "{1,2}", "n": None, "z": "101", "e": ""})])

    def test_null_word_in_quotes_is_text(self):
        self.assertEqual(self.one("table public.t: INSERT: id[bigint]:1 a[text]:'null'")[0].row["a"], "null")

    def test_unchanged_large_value(self):
        self.assertIs(self.one("table public.t: UPDATE: id[bigint]:1 a[text]:unchanged-toast-datum")[0].row["a"], UNCHANGED)

    def test_key_change(self):
        got = self.one("table public.t: UPDATE: old-key: id[bigint]:1 new-tuple: id[bigint]:2 a[text]:'x'")
        self.assertEqual([(g.op, g.key) for g in got], [("d", ("1",)), ("c", ("2",))])

    def test_full_identity_same_key(self):
        got = self.one("table public.t: UPDATE: old-key: id[bigint]:1 a[text]:'o' new-tuple: id[bigint]:1 a[text]:'n'")
        self.assertEqual([g.op for g in got], ["u"])

    def test_delete_and_frames(self):
        self.assertEqual(self.one("table public.t: DELETE: id[bigint]:5"), [Change("d", ("5",), None)])
        self.assertIsNone(parse("BEGIN 7", K))

    def test_unreadable_is_an_error(self):
        for line in ("nonsense", "table public.t: INSERT: (no-tuple-data)", "table public.t: INSERT: id[bigint]:1 junk"):
            with self.assertRaises(ValueError):
                parse(line, K)


class Values(unittest.TestCase):
    def test_same_value_both_ways(self):
        for typ, pg, dbz in [
            ("bigint", "9223372036854775807", 9223372036854775807), ("numeric(12,2)", "1.50", "1.5"), ("numeric", "NaN", "NaN"),
            ("boolean", "false", False), ("double precision", "0.1", 0.1), ("bytea", "\\x00ff", "AP8="), ("date", "1969-12-31", -1),
            ("timestamp with time zone", "2026-01-02 03:04:05.000006+00", "2026-01-02T03:04:05.000006Z"),
            ("timestamp without time zone", "1970-01-01 00:00:01", 1_000_000), ("jsonb", '{"b": 1, "a": [1.10]}', '{"a":[1.10],"b":1}'),
            ("text", "", ""), ("text", None, None)]:
            self.assertEqual(from_postgres(typ, pg), from_debezium(typ, dbz), typ)

    def test_differences_stay_different(self):
        self.assertNotEqual(from_postgres("numeric", "NaN"), from_debezium("numeric", None))
        self.assertNotEqual(from_postgres("text", ""), from_debezium("text", None))

    def test_unknown_type_is_an_error(self):
        with self.assertRaises(ValueError):
            from_postgres("point", "(1,2)")


class Remarks(unittest.TestCase):
    """The several-day test must say why a round was short, and must not call an empty round good."""

    def test_normal(self):
        self.assertEqual(remarks(70_000, [72_000] * 5, 0.1), ([], False))
        self.assertEqual(remarks(70_000, [], 0), ([], False))

    def test_sleep_and_little_work(self):
        self.assertEqual(remarks(29_202, [72_000] * 5, 39), (["the computer slept 39 s", "only 41% of the usual work"], False))

    def test_empty_round(self):
        self.assertTrue(remarks(0, [], 0)[1])
        self.assertTrue(remarks(0, [72_000], 0)[1])
        self.assertFalse(remarks(0, [72_000], 60)[1])


class Growth(unittest.TestCase):
    """The several-day test must see a slow leak, and must not cry about noise or a warm start."""

    def test_a_leak_is_seen(self):
        self.assertTrue(grew([30 + n for n in range(100)], 15))

    def test_steady_is_fine(self):
        self.assertFalse(grew([30, 45, 33, 38] * 25, 15))
        self.assertFalse(grew([5 * n for n in range(20)] + [100] * 80, 15))

    def test_a_restart_does_not_hide_a_leak(self):
        memory = [30 + n for n in range(100)] + [30 + n for n in range(60)]
        self.assertFalse(grew(memory, 15))
        self.assertTrue(grew(longest(memory, [100]), 15))

    def test_too_short_to_say(self):
        self.assertFalse(grew([1, 100, 1000], 15))


if __name__ == "__main__":
    unittest.main()
