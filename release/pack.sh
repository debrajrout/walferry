#!/bin/sh
# Takes the program out of an image and packs it: pack.sh IMAGE VERSION ARCH FOLDER
# The download and the image then hold the same, tested file.
set -eu
image=$1 name=walferry-$2-linux-$3 out=$4
work=$(mktemp -d)
box=$(docker create "$image")
trap 'docker rm "$box" >/dev/null; rm -rf "$work"' EXIT
mkdir -p "$work/$name" "$out"
for file in walferry LICENSE THIRD-PARTY-LICENSES; do docker cp -q "$box:/$file" "$work/$name/$file"; done
tar -czf "$out/$name.tar.gz" -C "$work" "$name"
echo "$out/$name.tar.gz"
