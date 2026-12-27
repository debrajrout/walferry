"""Decides whether what a tool delivered is a correct copy of the true history.

The rule for each row key (at-least-once delivery, in order):
  the delivered events must walk through the true changes one step at a time.
  Going back and repeating is allowed (a restart does that). Skipping forward is
  not, and the walk must end on the last change, or readers keep an old value.
"""
from history import UNCHANGED


def same(truth, got):
    if truth.op != got.op or truth.key != got.key:
        return False
    if truth.row is None or got.row is None:
        return truth.row is got.row
    return truth.row == got.row


def walk(truth, got):
    """None if correct, else (index of the first bad event, or None for a bad end, and the reason)."""
    at = {-1}  # the places in `truth` we may be at; several when changes look alike
    for n, event in enumerate(got):
        far = max(at)
        nxt = {i for i in range(min(far + 2, len(truth))) if same(truth[i], event)}  # any earlier one, or the next
        if not nxt:
            if any(same(t, event) for t in truth[far + 2:]):
                return n, "lost: a change was skipped"
            if any(t.op == event.op for t in truth):
                return n, "wrong: values match no change of this row at this point"
            return n, "wrong: this row never had such a change"
        at = nxt
    if len(truth) - 1 not in at:
        reached = max(at)
        return None, ("lost: the last changes never arrived" if not got or not any(same(truth[-1], g) for g in got)
                      else f"stale: ends on change {reached + 1} of {len(truth)}")
    return None


def by_key(changes):
    out = {}
    for c in changes:
        out.setdefault(c.key, []).append(c)
    return out


def compare(truth, got):
    """Returns {"keys", "changes", "events", "repeated", "bad": {reason: count}, "examples": [...]}"""
    t, g = by_key(truth), by_key(got)
    bad, examples = {}, []
    for key in t.keys() | g.keys():
        problem = walk(t[key], g.get(key, [])) if key in t else (0, "wrong: key does not exist in Postgres")
        if problem:
            at, why = problem
            kind = why.split(" ends on")[0]
            bad[kind] = bad.get(kind, 0) + 1
            if len(examples) < 5:
                examples.append({"key": key, "why": why, "event": at,
                                 "true": [c.op for c in t.get(key, [])][:12], "got": [c.op for c in g.get(key, [])][:12]})
    return {"keys": len(t), "changes": len(truth), "events": len(got), "repeated": max(0, len(got) - len(truth)),
            "bad": bad, "examples": examples}
