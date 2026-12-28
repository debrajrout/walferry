"""Decides whether what a tool delivered is a correct copy of the true history.

The rule for each row key (at-least-once delivery, in order):
  the delivered events must walk through the true changes one step at a time.
  Going back and repeating is allowed (a restart does that). Skipping forward is
  not, and the walk must end on the last change, or readers keep an old value.
"""
from history import UNCHANGED


def same(truth, got, later=None):
    """`later`: the states of the row from this change on. Then the tool reads large values that an update did not touch
    from the table: such a value must be real at this change or later, never one from before."""
    if truth.op != got.op or truth.key != got.key:
        return False
    if truth.row is None or got.row is None:
        return truth.row is got.row
    if later is None or truth.row == got.row:
        return truth.row == got.row
    def fits(k, v):
        if truth.row[k] != UNCHANGED:
            return v == truth.row[k]
        return v == UNCHANGED or any(s is not None and s[k] in (v, UNCHANGED) for s in later)
    return truth.row.keys() == got.row.keys() and all(fits(k, v) for k, v in got.row.items())


def filled(truth):
    """The same history with unchanged large values written out, as a copied row shows them."""
    out, last = [], {}
    for c in truth:
        last = None if c.row is None else {k: (last or {}).get(k, v) if v == UNCHANGED else v for k, v in c.row.items()}
        out.append(last)
    return out


def shows(row, state):
    # A large value that moved here from another key is not in this key's history; skip only that value.
    return state is not None and row.keys() == state.keys() and all(state[k] == UNCHANGED or v == state[k] for k, v in row.items())


def walk(truth, got, copied=False, once=False, read=False):
    """None if correct, else (index of the first bad event, or None for a bad end, and the reason).

    copied: the tool started late and copied the existing rows (events "r"). A copied row may show any
            state, and the first change may come from the middle of the history.
    once:   a reader of committed rows. A copied row must not be older than what the reader already has."""
    at = {-1}  # the places in `truth` we may be at; several when changes look alike
    states = filled(truth) if copied or read else []
    match = (lambda i, event: same(truth[i], event, states[i:])) if read else (lambda i, event: same(truth[i], event))
    for n, event in enumerate(got):
        far = max(at)
        if event.op == "r" and copied:
            nxt = {i for i, state in enumerate(states) if shows(event.row, state) and not (once and i < min(at))}
            if not nxt:
                return n, "wrong: a copied row is older than what was already sent, or never existed"
            at = nxt
            continue
        reach = len(truth) if copied and n == 0 else min(far + 2, len(truth))
        nxt = {i for i in range(reach) if match(i, event)}  # any earlier one, or the next
        if not nxt:
            if any(match(i, event) for i in range(far + 2, len(truth))):
                return n, "lost: a change was skipped"
            if any(t.op == event.op for t in truth):
                return n, "wrong: values match no change of this row at this point"
            return n, "wrong: this row never had such a change"
        at = nxt
    if copied and not got and truth[-1].op == "d":
        return None  # it was gone before the tool looked
    if len(truth) - 1 not in at:
        reached = max(at)
        return None, ("lost: the last changes never arrived" if not got or not any(same(truth[-1], g) for g in got)
                      else f"stale: ends on change {reached + 1} of {len(truth)}")
    return None


def final_state(got):
    """The table that a reader of these events ends up with."""
    table = {}
    for e in got:
        if e.op == "d":
            table.pop(e.key, None)
        else:
            old = table.get(e.key, {})
            table[e.key] = {k: old.get(k, v) if v == UNCHANGED else v for k, v in e.row.items()}
    return table


def compare_tables(real, got):
    """Rows that differ. A large value that a reader cannot know (it moved to a new key) is counted apart."""
    out = {"missing": 0, "extra": 0, "different": 0, "unknown_values": 0}
    for key in real.keys() | got.keys():
        if key not in got:
            out["missing"] += 1
        elif key not in real:
            out["extra"] += 1
        else:
            unknown = [k for k, v in got[key].items() if v == UNCHANGED]
            out["unknown_values"] += len(unknown)
            out["different"] += any(real[key][k] != v for k, v in got[key].items() if k not in unknown)
    return out


def by_key(changes):
    out = {}
    for c in changes:
        out.setdefault(c.key, []).append(c)
    return out


def compare(truth, got, copied=False, once=False, read=False):
    """Returns {"keys", "changes", "events", "repeated", "bad": {reason: count}, "examples": [...]}"""
    t, g = by_key(truth), by_key(got)
    bad, examples = {}, []
    for key in t.keys() | g.keys():
        problem = walk(t[key], g.get(key, []), copied, once, read) if key in t else (0, "wrong: key does not exist in Postgres")
        if problem:
            at, why = problem
            kind = why.split(" ends on")[0]
            bad[kind] = bad.get(kind, 0) + 1
            if len(examples) < 5:
                examples.append({"key": key, "why": why, "event": at,
                                 "true": [c.op for c in t.get(key, [])][:12], "got": [c.op for c in g.get(key, [])][:12]})
    return {"keys": len(t), "changes": len(truth), "events": len(got), "repeated": max(0, len(got) - len(truth)),
            "bad": bad, "examples": examples}
