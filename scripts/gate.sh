#!/usr/bin/env bash
set -uo pipefail

cd "$(dirname "$0")/.."
what="${1:-all}"
case "$what" in
  fmt|clippy|test|build|all) ;;
  *) echo "scripts/gate.sh: unknown step '$what'; one of fmt, clippy, test, build, all"; echo "GATE RED"; exit 1 ;;
esac
failed=0
step() {
  local name="$1"; shift
  echo "=== $name"
  "$@"
  local rc=$?
  if [ "$rc" -ne 0 ]; then echo "FAILED: $name"; failed=1; fi
}
wants() { [[ "$what" == all || "$what" == "$1" ]]; }

if wants fmt; then step "fmt" cargo fmt --all --check; fi
if wants clippy; then step "clippy" cargo clippy --all-targets -- -D warnings; fi
if wants test; then step "test" cargo test; fi
if wants build; then step "release build" cargo build --release; fi

if [ "$failed" -ne 0 ]; then echo "GATE RED"; exit 1; else echo "GATE GREEN"; fi
