#!/bin/sh
# Pushes the tested images walferry:amd64 and walferry:arm64 as one image: push.sh REPOSITORY VERSION
# The last line it prints is the digest, which is what gets signed.
set -eu
repo=$1 version=$2
if docker buildx imagetools inspect "$repo:$version" >/dev/null 2>&1; then
  echo "$repo:$version exists already; a version is never replaced" >&2
  exit 1
fi
parts=
for arch in amd64 arm64; do
  got=$(docker image inspect -f '{{.Architecture}}' "walferry:$arch")
  [ "$got" = "$arch" ] || { echo "walferry:$arch is for $got" >&2; exit 1; }
  docker tag "walferry:$arch" "$repo:$version-$arch"
  docker push "$repo:$version-$arch" >&2
  parts="$parts $repo:$version-$arch"
done
# shellcheck disable=SC2086
docker buildx imagetools create -t "$repo:$version" $parts >&2
docker buildx imagetools inspect "$repo:$version" --format '{{.Manifest.Digest}}'
