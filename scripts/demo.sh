#!/bin/sh
set -eu

if [ "$#" -ne 1 ]; then
    printf 'usage: sh scripts/demo.sh NEW_WORK_DIRECTORY\n' >&2
    exit 2
fi
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
binary=${FORGECACHE_BIN:-"$repo/bin/forgecache"}
if [ ! -x "$binary" ]; then
    printf 'set FORGECACHE_BIN to the built forgecache executable\n' >&2
    exit 2
fi
mkdir -- "$1"
work=$(CDPATH= cd -- "$1" && pwd)
cp "$repo/examples/forgecache.json" "$work/config.json"
source="$repo/examples/fixture"
plan="$source/plan.json"
fc() { "$binary" -config "$work/config.json" "$@"; }

fc run -plan "$plan" -source "$source" -out "$work/cold" > "$work/cold.json"
fc run -plan "$plan" -source "$source" -out "$work/warm" > "$work/warm.json"
grep -F '"processes":2,"cache_hits":0,"input_trees":1,"published":true' "$work/cold.json"
grep -F '"processes":0,"cache_hits":2,"input_trees":1,"published":true' "$work/warm.json"
diff -r "$work/cold" "$work/warm"
test -x "$work/warm/package/dist/hello"
test -d "$work/warm/package/dist/empty"
grep -Fx 'hello from ForgeCache' "$work/warm/package/dist/report.txt"
grep -Fx 'fixture-v1' "$work/warm/package/dist/report.txt"

fc audit -deep > "$work/audit.json"
grep -F '"healthy":true' "$work/audit.json"

# Named checkpoint: first run executes, a second run resumes without processes
# and must not change the checkpoint bytes left on disk. A dedicated store keeps
# this section independent of the cold/warm cache above.
ckpt="$work/checkpoint-demo"
mkdir -- "$ckpt"
cp "$repo/examples/forgecache.json" "$ckpt/config.json"
c() { "$binary" -config "$ckpt/config.json" "$@"; }

c run -plan "$plan" -source "$source" -checkpoint ci -out "$ckpt/ci-cold" > "$work/ci-cold.json"
c run -plan "$plan" -source "$source" -checkpoint ci -out "$ckpt/ci-warm" > "$work/ci-warm.json"
grep -F '"processes":2,"cache_hits":0,"input_trees":1,"published":true' "$work/ci-cold.json"
grep -F '"resumed":false' "$work/ci-cold.json"
grep -F '"processes":0,"cache_hits":2,"input_trees":1,"published":true' "$work/ci-warm.json"
grep -F '"resumed":true' "$work/ci-warm.json"
diff -r "$ckpt/ci-cold" "$ckpt/ci-warm"
cp "$ckpt/.forgecache/store/checkpoints/ci" "$work/ci-record.json"
c run -plan "$plan" -source "$source" -checkpoint ci -out "$ckpt/ci-again" > "$work/ci-again.json"
cmp "$work/ci-record.json" "$ckpt/.forgecache/store/checkpoints/ci"
c checkpoints -name ci > "$work/checkpoints.json"
grep -F '"complete":true' "$work/checkpoints.json"

# The checkpoint keeps its inputs and results alive across collection, so the
# plan still resumes with zero processes after the action index is evicted.
c collect -keep-actions 0 -max-age 0s -grace 0s > "$work/collection.json"
c run -plan "$plan" -source "$source" -checkpoint ci -out "$ckpt/ci-after-collect" > "$work/ci-after-collect.json"
grep -F '"processes":0,"cache_hits":2' "$work/ci-after-collect.json"
c checkpoint-clear -name ci > "$work/checkpoint-clear.json"
test -z "$(ls -A "$ckpt/.forgecache/scratch")"

fc collect -keep-actions 0 -max-age 0s -grace 0s -dry-run > "$work/collect-plan.json"
fc collect -keep-actions 0 -max-age 0s -grace 0s > "$work/collection.json"
fc run -plan "$plan" -source "$source" -out "$work/rebuilt" > "$work/rebuilt.json"
grep -F '"processes":2,"cache_hits":0,"input_trees":1,"published":true' "$work/rebuilt.json"
diff -r "$work/cold" "$work/rebuilt"
test -z "$(ls -A "$work/.forgecache/scratch")"
printf 'ForgeCache demo passed. Receipts and artifacts: %s\n' "$work"
