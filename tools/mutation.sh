#!/bin/sh
# Mutation-test the lines changed since a base commit with gremlins.
# usage: tools/mutation.sh [base] [workers]   (base defaults to the merge base with main)
# Runs in a fresh clone: gremlins copies the whole directory once per worker.
set -eu
repo=$(git rev-parse --show-toplevel)
base=${1:-$(git -C "$repo" merge-base HEAD main)}
workers=${2:-4}
gremlins=${GREMLINS:-$(go env GOPATH)/bin/gremlins}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
git clone -q "$repo" "$work/src"
git -C "$work/src" checkout -q "$(git -C "$repo" rev-parse HEAD)"
out="$repo/mutation-$(git -C "$repo" rev-parse --short HEAD).json"
cd "$work/src"
"$gremlins" unleash --diff "$base" --workers "$workers" --test-cpu 2 \
  --timeout-coefficient 3 --output "$out" .
echo "results: $out"
