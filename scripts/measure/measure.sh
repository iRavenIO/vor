#!/usr/bin/env bash
# Measures Vör with its real programs against Odin's development stack (odin/dev/up.sh starts it), and writes
# docs/measurements.md. It takes some minutes. Run nothing else beside it.
set -euo pipefail
cd "$(dirname "$0")/../.."
export GOWORK=off

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# vor.ledger.block_ms takes no less than 200. Only the program that is measured here takes 0 too.
sed 's/number("vor.ledger.block_ms", 1000, 200, 10000)/number("vor.ledger.block_ms", 1000, 0, 10000)/' settings.go >"$work/settings.go"
if cmp -s settings.go "$work/settings.go"; then
	echo "settings.go has no such line for vor.ledger.block_ms" >&2
	exit 1
fi
printf '{"Replace":{"%s":"%s"}}' "$PWD/settings.go" "$work/settings.go" >"$work/overlay.json"
go build -overlay "$work/overlay.json" -o bin/vor-measure ./cmd/vor
go test -c -tags=integration,measure -o bin/measure ./internal/app

bin="$PWD/bin"
(cd internal/app && VOR_BIN="$bin" VOR_MEASURED="$work/tables.md" "$bin/measure" -test.run '^TestMeasure$' -test.timeout 60m) | tee "$work/said"
# Without a stack the program measures nothing and ends with 0.
grep -q '^measured$' "$work/said"

case "$(uname -s)" in
Darwin)
	machine="$(sysctl -n machdep.cpu.brand_string), $(sysctl -n hw.ncpu) cores, $(($(sysctl -n hw.memsize) / 1073741824)) GB of memory, macOS $(sw_vers -productVersion)"
	;;
*)
	machine="$(sed -n 's/^model name[^:]*: //p' /proc/cpuinfo | head -1), $(nproc) cores, $(awk '/MemTotal/ {printf "%d", $2 / 1048576}' /proc/meminfo) GB of memory, $(uname -sr)"
	;;
esac
containers="$(docker info --format '{{.NCPU}} cores, {{.MemTotal}}' | awk '{printf "%s %s %.0f GB of memory", $1, $2, $3 / 1073741824}')"
odin="$(go list -m -f '{{.Dir}}' github.com/iRavenIO/odin)"
images="$(sed -n 's/^ *image: *//p' "$odin/dev/compose.yaml" | grep -E 'rqlite|openbao|valkey|nats|rustfs|clickhouse' | sort -u | paste -sd, - | sed 's/,/, /g')"

{
	cat <<TEXT
# Measurements

What Vör costs on one machine. \`make measure\` writes this page. The numbers say what to expect in order of size, and they are no promise: the stores ran beside the program on the same machine.

- **Date:** $(date -u +%Y-%m-%d)
- **Machine:** $machine
- **Containers:** $containers
- **Versions:** Vör as it is in the commit of this page, $(go version | cut -d' ' -f3), $images

TEXT
	cat "$work/tables.md"
	cat <<'TEXT'
The setting `vor.ledger.block_ms` takes 200 or more. For the rows with 0 the same program was built with that one limit lowered.

## What was not measured

- Many senders at once, and several copies of `vor ingest`.
- Stores on other machines: each answer of the object store, the database and the key service then takes longer.
- A store that already holds millions of records.
- The time that a device needs to write and sign its own log.
- Records with long texts. These had one short line each. Vör keeps the bytes as they come and compresses nothing, so longer records need that much more.
- Reading: lists, exports, the daily check and the deletion of a stream.
- The memory that the programs need.
TEXT
} >docs/measurements.md
