#!/usr/bin/env bash
# Shows that a log goes into Vör, comes out, and is checked without Vör, with the real programs against Odin's development
# stack (odin/dev/up.sh starts it). It prints one line for each step, and ends with 0 only when every step held.
set -euo pipefail
cd "$(dirname "$0")/.."
export GOWORK=off

# Aviary's own program comes from its module, at the version that go.mod names.
go build -o bin/vor ./cmd/vor
go build -o bin/vor-verify ./cmd/vor-verify
go build -o bin/vor-send ./cmd/vor-send
go build -o bin/aviary-verify github.com/iRavenIO/aviary/go/record/cmd/aviary-verify
go test -c -tags=integration,proof -o bin/proof ./internal/app

said="$(mktemp)"
trap 'rm -f "$said"' EXIT
bin="$PWD/bin"
(cd internal/app && VOR_BIN="$bin" "$bin/proof" -test.run '^TestProof$' -test.timeout 20m) | tee "$said"

# Without a stack the program runs nothing and ends with 0.
held="$(grep -c '^step [1-5] holds: ' "$said" || true)"
if [ "$held" -ne 5 ]; then
	echo "the proof did not hold: $held of 5 steps" >&2
	exit 1
fi
