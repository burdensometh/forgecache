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

# Read-only delivery reuses the approved records: zero subprocesses, and the
# published tree is byte identical to an executed build.
fc deliver -plan "$plan" -source "$source" -out "$work/delivered" > "$work/delivered.json"
grep -F '"processes":0,"cache_hits":2,"input_trees":1,"published":true' "$work/delivered.json"
grep -F '"status":"hit"' "$work/delivered.json"
diff -r "$work/cold" "$work/delivered"

fc audit -deep > "$work/audit.json"
grep -F '"healthy":true' "$work/audit.json"
fc collect -keep-actions 0 -max-age 0s -grace 0s -dry-run > "$work/collect-plan.json"
fc collect -keep-actions 0 -max-age 0s -grace 0s > "$work/collection.json"

# With the index reclaimed, delivery cannot repair or execute anything: the
# first non-reusable actions are reported unavailable and the target is absent.
if fc deliver -plan "$plan" -source "$source" -out "$work/blocked" > "$work/blocked.json" 2> "$work/blocked.err"; then
    printf 'expected delivery to fail on an empty store\n' >&2
    exit 1
fi
grep -F '"status":"unavailable"' "$work/blocked.json"
test ! -e "$work/blocked"

fc run -plan "$plan" -source "$source" -out "$work/rebuilt" > "$work/rebuilt.json"
grep -F '"processes":2,"cache_hits":0,"input_trees":1,"published":true' "$work/rebuilt.json"
diff -r "$work/cold" "$work/rebuilt"
test -z "$(ls -A "$work/.forgecache/scratch")"
printf 'ForgeCache demo passed. Receipts and artifacts: %s\n' "$work"
