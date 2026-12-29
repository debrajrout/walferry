#!/usr/bin/env python3
"""Prints the licenses of everything that is built into walferry, also of the C libraries inside the Rust packages."""
import hashlib, json, pathlib, re, subprocess, sys

NAME = re.compile(r"^(un)?(licen[cs]e|copying|notice|copyright)([-._].*)?$", re.I)


def files(folder):
    """License files near the top of a package or of a C library that it carries."""
    for path in sorted(folder.rglob("*")):
        parts = path.relative_to(folder).parts
        if len(parts) <= 3 and NAME.match(path.name) and path.is_file() and not {"tests", "test", "examples"} & set(parts):
            yield path


def main():
    host = re.search(r"host: (\S+)", subprocess.check_output(["rustc", "-vV"], text=True))[1]
    meta = json.loads(subprocess.check_output(["cargo", "metadata", "--locked", "--format-version", "1", "--filter-platform", host]))
    packages, nodes = {p["id"]: p for p in meta["packages"]}, {n["id"]: n for n in meta["resolve"]["nodes"]}
    todo, used = list(meta["workspace_members"]), set()
    while todo:
        if (one := todo.pop()) not in used:
            used.add(one)
            # Build packages count too: the source of OpenSSL comes from one. Test packages are not in the program.
            todo += [d["pkg"] for d in nodes[one]["deps"] if any(k["kind"] != "dev" for k in d["dep_kinds"])]
    texts, unknown = {}, []
    print("walferry contains the software below. Each license text is printed once.\n")
    for p in sorted((packages[i] for i in used - set(meta["workspace_members"])), key=lambda p: (p["name"], p["version"])):
        found = []
        for path in files(pathlib.Path(p["manifest_path"]).parent):
            text = path.read_text(errors="replace").strip()
            number = texts.setdefault(hashlib.sha256(text.encode()).hexdigest(), (len(texts) + 1, text))[0]
            found.append(f"[{number}]")
        if not p["license"] and not found:
            unknown.append(p["name"])
        print(f"{p['name']} {p['version']}: {p['license'] or 'see the text'} {' '.join(dict.fromkeys(found))}".rstrip())
    for number, text in texts.values():
        print(f"\n{'=' * 100}\n[{number}]\n\n{text}")
    if unknown:
        sys.exit(f"no license found for: {', '.join(unknown)}")


if __name__ == "__main__":
    main()
