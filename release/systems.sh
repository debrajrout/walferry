#!/bin/sh
# Starts the packed program on the Linux systems that we support: systems.sh FILE.tar.gz
set -eu
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
tar -xzf "$1" -C "$work" --strip-components 1
for system in debian:12-slim debian:13-slim ubuntu:22.04 ubuntu:24.04 rockylinux:9 amazonlinux:2023; do
  docker pull -q "$system" >/dev/null
  printf '%s: ' "$system"
  docker run --rm -v "$work:/w:ro" "$system" /w/walferry --version
done
