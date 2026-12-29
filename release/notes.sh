#!/bin/sh
# Checks that a tag, Cargo.toml and CHANGELOG.md agree, and prints the notes of that version: notes.sh v0.1.0
set -eu
version=${1#v}
[ "$1" = "v$version" ] || { echo "a release tag starts with v, such as v0.1.0" >&2; exit 1; }
grep -qx "version = \"$version\"" Cargo.toml || { echo "Cargo.toml has another version than $version" >&2; exit 1; }
notes=$(awk -v head="## $version" '$0 == head {on = 1; next} /^## / {on = 0} on' CHANGELOG.md)
[ -n "$notes" ] || { echo "CHANGELOG.md has no part \"## $version\"" >&2; exit 1; }
echo "$notes"
