#!/usr/bin/env python3
"""Many crash runs, each on a fresh stack, until enough stops were survived. Results: lab/check/run/gate.jsonl"""
import argparse, collections, itertools, json, os, pathlib, subprocess, sys, threading, time

HERE = pathlib.Path(__file__).parent
# What each lab runs, in turns.
RUNS = [[["copy", "--stops", "15", "--how", "kill"]],
        [["mix", "--avro", "--servers", "--stops", "25"], ["mix", "--large", "--servers", "--stops", "25"]],
        [["fill", "--servers", "--stops", "12"]]]


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--stops", type=int, default=1000)
    a = a.parse_args()
    out = HERE / "run"
    out.mkdir(exist_ok=True)
    total, lock, results = collections.Counter(), threading.Lock(), open(out / "gate.jsonl", "a", buffering=1)

    def lab(n):
        turns = itertools.cycle(RUNS[n])
        while sum(total[w] for w in ("kill", "stop", "postgres", "kafka")) < a.stops and not total["failed"]:
            run = next(turns)
            cmd = [sys.executable, str(HERE / "crash.py"), *run]
            p = subprocess.run(cmd, env=os.environ | {"LAB": str(n)}, capture_output=True, text=True)
            lines = p.stdout.strip().splitlines()
            r = json.loads(lines[-1]) if lines else {"ok": False, "stopped": {}, "changes": 0}
            with lock:
                total.update(r["stopped"])
                total["runs"] += 1
                total["changes"] += r["changes"]
                total["failed"] += not r["ok"]
                results.write(json.dumps({"at": time.strftime("%F %T"), "run": " ".join(run), **r}) + "\n")
                if not r["ok"]:
                    (out / f"failed-{int(time.time())}.log").write_text(p.stdout + p.stderr)
                print(dict(total), flush=True)

    labs = [threading.Thread(target=lab, args=(n,)) for n in range(len(RUNS))]
    [t.start() for t in labs]
    [t.join() for t in labs]
    return 1 if total["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
