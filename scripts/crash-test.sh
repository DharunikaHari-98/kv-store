#!/usr/bin/env bash
# Crash test. A writer saves numbered keys and prints each number AFTER the write returns.
# We stop it with kill -9 at a random moment, then reopen the database and check that
# every acknowledged write is still there. Repeats ROUNDS times on the same folder.
# Needs a built out/kv-store.jar (run ./build.sh first).
set -uo pipefail
cd "$(dirname "$0")/.."
ROUNDS=${ROUNDS:-5}
DIR=$(mktemp -d)
trap 'rm -rf "$DIR"' EXIT
JAR=out/kv-store.jar
FAIL=0
for r in $(seq 1 "$ROUNDS"); do
  rm -rf "$DIR/db" "$DIR/acks.txt"   # fresh database each round, so an old copy of a key cannot hide a lost write
  java -cp "$JAR" kv.Main crash-write "$DIR/db" > "$DIR/acks.txt" 2>"$DIR/err.txt" &
  WPID=$!
  sleep "$(awk -v r="$r" 'BEGIN{srand(r*7); printf "%.2f", 1.2 + rand()*2.5}')"
  kill -9 "$WPID" 2>/dev/null
  wait "$WPID" 2>/dev/null
  LAST=$(tail -n 1 "$DIR/acks.txt" | tr -d '[:space:]')
  case "$LAST" in ''|*[!0-9]*) echo "round $r: writer printed nothing"; FAIL=1; continue;; esac
  printf 'round %d: killed after %s acknowledged writes. ' "$r" "$((LAST + 1))"
  if java -cp "$JAR" kv.Main crash-verify "$DIR/db" "$LAST"; then :; else FAIL=1; fi
done
if [ "$FAIL" = 0 ]; then echo "PASS: no acknowledged write was lost in $ROUNDS crashes."; else echo "FAIL"; exit 1; fi
