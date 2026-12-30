#!/usr/bin/env python3
"""Follow examples/quickstart/README.md as a new user would: run its commands in order and see what it says you see."""
import os, pathlib, re, subprocess, sys, tempfile, time, urllib.request

FOLDER = pathlib.Path(__file__).parents[2] / "examples" / "quickstart"
PORT = "28079"
# Its own name and port, so that it never touches a quickstart that somebody is using.
ENV = {**os.environ, "COMPOSE_PROJECT_NAME": "walferry-quickstart-test", "WALFERRY_PORT": PORT,
       "WALFERRY_IMAGE": os.environ.get("WALFERRY_IMAGE", "walferry:dev")}


def command(text):
    """The command as the page has it. Only -T is added, because there is no terminal here."""
    return ["bash", "-ec", text.replace("docker compose exec ", "docker compose exec -T ")]


def run(text):
    p = subprocess.run(command(text), cwd=FOLDER, env=ENV, capture_output=True, text=True, timeout=300)
    if p.returncode:
        raise RuntimeError(f"{text.strip()}\nexit {p.returncode}: {(p.stdout + p.stderr)[-2000:]}")
    return p.stdout


def like(shown, line):
    """The page leaves out parts of a long line and writes ... there."""
    at = 0
    for part in shown.split("..."):
        at = line.find(part.strip(" ,"), at)
        if at < 0:
            return False
    return True


def main():
    page = (FOLDER / "README.md").read_text()
    start, read, update, crash = re.findall(r"```sh\n(.*?)```", page, re.S)
    before, after = (b.strip().splitlines() for b in re.findall(r"```text\n(.*?)```", page, re.S))
    clone, folder, up = start.strip().splitlines()
    assert clone.startswith("git clone ") and folder == "cd walferry/examples/quickstart", start
    down = "docker compose down -v"
    assert down in page and "localhost:8080/status" in page
    run(down)
    out = tempfile.TemporaryFile("w+")
    reader = None
    try:
        run(up)
        reader = subprocess.Popen(command(read), cwd=FOLDER, env=ENV, stdout=out, stderr=subprocess.STDOUT)

        def arrived(count):
            end = time.time() + 60
            while True:
                out.seek(0)
                rows = [line for line in out.read().splitlines() if line.startswith("{")]
                if len(rows) >= count:
                    return rows
                if time.time() > end or reader.poll() is not None:
                    out.seek(0)
                    raise RuntimeError(f"{len(rows)} of {count} rows arrived. The reader said: {out.read()[-2000:]}")
                time.sleep(.2)

        shown = before + after
        arrived(len(before))
        run(update)
        rows = arrived(len(shown))
        for want, got in zip(shown, rows):
            assert like(want, got), f"the page shows\n{want}\nbut this arrived\n{got}"
        run(crash)
        arrived(len(shown) + 1)
        time.sleep(5)  # a repeated row would come now
        rows = arrived(len(shown) + 1)
        assert len(rows) == len(shown) + 1 and '"Chioma"' in rows[-1] and '"op":"c"' in rows[-1], rows[len(shown):]
        status = urllib.request.urlopen(f"http://127.0.0.1:{PORT}/status", timeout=10).read().decode()
        assert '"phase":"running"' in status, status
        print(f"ok: {len(rows)} rows arrived, as the page says")
    except Exception:
        print(subprocess.run(["docker", "compose", "logs", "--tail", "40"], cwd=FOLDER, env=ENV, capture_output=True, text=True).stdout, file=sys.stderr)
        raise
    finally:
        if reader:
            reader.kill()
        run(down)


if __name__ == "__main__":
    main()
