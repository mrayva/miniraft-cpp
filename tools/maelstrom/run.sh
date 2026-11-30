#!/usr/bin/env bash
# Run Maelstrom's lin-kv workload against examples/maelstrom.cpp and report
# whether the history is linearizable.
#
#   tools/maelstrom/run.sh [--reads consistent|leader|log] [--election-timeout-ms N] \
#                          [-- extra maelstrom test options]
#
# Defaults: 5 nodes, 60 s, partitions every 10 s, consistent reads. Maelstrom
# 0.2.4 is downloaded to $MAELSTROM_HOME (default ~/.cache/miniraft-maelstrom)
# on first use; it needs Java 11 or later. Results go to $MAELSTROM_STORE
# (default build/maelstrom/store/latest). Exits 0 only if the workload checker
# (Knossos linearizability per key) and the exception checker both pass.
# Without gnuplot, Maelstrom cannot draw latency plots and reports an overall
# :unknown; this script does not count that against the run.
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
version=0.2.4
home=${MAELSTROM_HOME:-${XDG_CACHE_HOME:-$HOME/.cache}/miniraft-maelstrom}
work=${MAELSTROM_WORK:-$repo/build/maelstrom}
binary=${MAELSTROM_NODE:-$repo/build/examples/maelstrom}

node_args=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --reads|--election-timeout-ms) node_args+=("$1" "$2"); shift 2 ;;
        --) shift; break ;;
        *) echo "unknown option $1 (pass maelstrom options after --)" >&2; exit 2 ;;
    esac
done

if [[ ! -x $binary ]]; then
    echo "$binary is missing; build it with: cmake --build build --target maelstrom" >&2
    exit 2
fi
if [[ ! -x $home/maelstrom/maelstrom ]]; then
    mkdir -p "$home"
    echo "Downloading Maelstrom $version to $home" >&2
    curl -fsSL "https://github.com/jepsen-io/maelstrom/releases/download/v$version/maelstrom.tar.bz2" \
        | tar xj -C "$home"
fi

# Maelstrom runs --bin without arguments, so wrap the node and its options.
mkdir -p "$work"
wrapper=$work/node.sh
{
    echo '#!/bin/sh'
    printf 'exec %q' "$binary"
    for arg in "${node_args[@]+"${node_args[@]}"}"; do printf ' %q' "$arg"; done
    echo
} > "$wrapper"
chmod +x "$wrapper"

cd "$work"
status=0
"$home/maelstrom/maelstrom" test -w lin-kv --bin "$wrapper" \
    --node-count 5 --time-limit 60 --rate 50 --concurrency 2n \
    --nemesis partition --nemesis-interval 10 "$@" > maelstrom.log 2>&1 || status=$?

results=$work/store/latest/results.edn
if [[ ! -f $results ]]; then
    tail -40 maelstrom.log >&2
    echo "Maelstrom produced no results (exit $status)" >&2
    exit 1
fi
verdict() { grep -E "^[{ ]:$1 \{:valid\? " "$results" | head -1 | sed -E 's/.*:valid\? ([^,}]+).*/\1/'; }
workload=$(verdict workload)
exceptions=$(verdict exceptions)
counts=$(grep -m4 -E "^ +:(count|ok-count|fail-count|info-count) " "$results" | tr -d ' ,' | tr '\n' ' ')
echo "lin-kv: workload valid? $workload, exceptions valid? $exceptions; $counts"
echo "results: $results"
[[ $workload == true && $exceptions == true ]]
