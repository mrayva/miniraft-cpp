#!/usr/bin/env bash
# Source-based coverage of the library (miniraft/) from the unit tests, a
# simulation sweep and, with --kv, short runs of the kv fault harness.
#
#   tools/coverage.sh [--build DIR] [--seeds N] [--kv SECONDS] [--jobs N]
#
# Builds DIR (default build-cov) with clang and -DMINIRAFT_COVERAGE=ON, runs
# ctest and test_simulation in each of its modes with every binary writing a
# continuous-mode .profraw (%c: killed servers keep their counts), merges them and
# writes:
#   DIR/coverage/summary.txt     per-file line, function and branch coverage
#   DIR/coverage/sources.txt     the same split by source: ctest, simulation, kv
#   DIR/coverage/uncovered.txt   library functions that no run executed
#   DIR/coverage/html/index.html annotated sources
# Needs clang++, llvm-profdata and llvm-cov of the same version (set LLVM_BIN
# to their directory if they are not on PATH as plain names).
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
BUILD=$ROOT/build-cov
SEEDS=200
KV_SECONDS=0
JOBS=$(nproc)
while [ $# -gt 0 ]; do
    case $1 in
        --build) BUILD=$(realpath -m "$2"); shift 2 ;;
        --seeds) SEEDS=$2; shift 2 ;;
        --kv) KV_SECONDS=$2; shift 2 ;;
        --jobs) JOBS=$2; shift 2 ;;
        -h|--help) sed -n '2,18p' "$0"; exit 0 ;;
        *) echo "unknown argument $1" >&2; exit 2 ;;
    esac
done

CXX=${CXX:-clang++}
if [ -z "${LLVM_BIN:-}" ]; then
    # The profile format follows the compiler: use the tools of its version.
    major=$("$CXX" --version | sed -n 's/.*clang version \([0-9]*\).*/\1/p' | head -1)
    if [ -n "$major" ] && [ -x "/usr/lib/llvm-$major/bin/llvm-cov" ]; then
        LLVM_BIN=/usr/lib/llvm-$major/bin
    else
        LLVM_BIN=$(dirname "$(command -v llvm-cov)")
    fi
fi
PROFDATA=$LLVM_BIN/llvm-profdata
COV=$LLVM_BIN/llvm-cov

CC=${CC:-clang} CXX=$CXX cmake -S "$ROOT" -B "$BUILD" -DCMAKE_BUILD_TYPE=Debug \
    -DMINIRAFT_COVERAGE=ON > /dev/null
cmake --build "$BUILD" -j "$JOBS" > /dev/null

OUT=$BUILD/coverage
PROF=$OUT/profiles
rm -rf "$OUT"
mkdir -p "$PROF/ctest" "$PROF/simulation" "$PROF/kv"

echo "ctest"
(cd "$BUILD" && LLVM_PROFILE_FILE=$PROF/ctest/%c%p-%m.profraw ctest -j "$JOBS" --output-on-failure \
    > "$OUT/ctest.log" 2>&1) || { tail -30 "$OUT/ctest.log"; echo "ctest failed" >&2; exit 1; }

echo "simulation: $SEEDS seeds in each mode"
sim=$BUILD/test/test_simulation
modes=(
    "plain"
    "group SIM_GROUP_COMMIT=1"
    "clients SIM_CLIENTS=1"
    "transfers SIM_TRANSFERS=1"
    "priority SIM_PRIORITY=1"
    "admin SIM_ADMIN=1"
    "pipeline1 SIM_PIPELINE=1"
    "pipeline4 SIM_PIPELINE=4"
    "wipe SIM_WIPE_PERCENT=10"
    "async-storage SIM_ASYNC_STORAGE=1 SIM_GROUP_COMMIT=1 SIM_CLIENTS=1"
    "clock-skew SIM_CLOCK_SKEW=1 SIM_CLIENTS=1 SIM_TRANSFERS=1"
    "all SIM_GROUP_COMMIT=1 SIM_CLIENTS=1 SIM_TRANSFERS=1 SIM_PRIORITY=1 SIM_ADMIN=1 SIM_PIPELINE=2 SIM_CLOCK_SKEW=1"
    "long SIM_STEPS=8000 SIM_CLIENTS=1 SIM_ADMIN=1"
)
first=1000
pids=()
for mode in "${modes[@]}"; do
    read -r name settings <<< "$mode"
    # Each mode starts at its own seed so the modes do not repeat schedules.
    env $settings SIM_SEEDS="$SEEDS" SIM_FIRST_SEED=$first \
        LLVM_PROFILE_FILE="$PROF/simulation/$name-%c%p.profraw" "$sim" > "$OUT/simulation-$name.log" 2>&1 &
    pids+=($!)
    first=$((first + 100000))
done
for pid in "${pids[@]}"; do
    wait "$pid" || { echo "a simulation mode failed; see $OUT/simulation-*.log" >&2; exit 1; }
done

if [ "$KV_SECONDS" -gt 0 ]; then
    echo "kv fault harness: $KV_SECONDS s in each mode"
    harness=(
        "default"
        "idempotent --idempotent"
        "membership --membership"
        "membership-long --membership-long"
        "storage-faults --storage-faults"
        "sync-storage --sync-storage --idempotent"
        "large-values --value-bytes 60000"
    )
    seed=61
    pids=()
    for mode in "${harness[@]}"; do
        read -r name flags <<< "$mode"
        LLVM_PROFILE_FILE="$PROF/kv/$name-%c%p.profraw" python3 "$ROOT/tools/faults/kv_linearizability.py" \
            --binary "$BUILD/examples/kv" --seed $seed --seconds "$KV_SECONDS" \
            --workdir "$OUT/kv-$name" $flags > "$OUT/kv-$name.log" 2>&1 &
        pids+=($!)
        seed=$((seed + 1))
        # Four clusters at a time.
        if [ ${#pids[@]} -ge 4 ]; then wait "${pids[0]}" || true; pids=("${pids[@]:1}"); fi
    done
    for pid in "${pids[@]}"; do wait "$pid" || true; done
    grep -H -E "^\[ *[0-9.]+s\] (PASS|FAIL)" "$OUT"/kv-*.log | sed "s#$OUT/##" || true
fi

echo "merging"
for source in ctest simulation kv; do
    if compgen -G "$PROF/$source/*.profraw" > /dev/null; then
        "$PROFDATA" merge -sparse "$PROF/$source"/*.profraw -o "$PROF/$source.profdata"
    fi
done
"$PROFDATA" merge -sparse "$PROF"/*.profdata -o "$PROF/all.profdata"

# Every instrumented executable: the library is linked into each of them.
objects=()
while IFS= read -r binary; do
    if [ ${#objects[@]} -eq 0 ]; then objects=("$binary"); else objects+=(-object "$binary"); fi
done < <(find "$BUILD/test" "$BUILD/examples" "$BUILD/tools" -type f -perm -u+x \
             ! -path '*/CMakeFiles/*' ! -name '*.py' ! -name '*.sh' ! -path "$OUT/*" | sort)
sources=("$ROOT/miniraft")
# Functions that share a name across test binaries (test helpers) are reported
# as "mismatched data"; library code is compiled once and is not affected.
report() { "$COV" report "${objects[@]}" -instr-profile="$1" "${sources[@]}" 2>/dev/null |
               sed "s#$ROOT/##"; }

report "$PROF/all.profdata" > "$OUT/summary.txt"
{
    for source in ctest simulation kv; do
        [ -f "$PROF/$source.profdata" ] || continue
        echo "== $source only"
        report "$PROF/$source.profdata" | awk 'NR > 2 && $1 !~ /^-/ {
            printf "%-34s lines %8s  branches %8s\n", $1, $10, $13 }'
    done
} > "$OUT/sources.txt"

"$COV" export "${objects[@]}" -instr-profile="$PROF/all.profdata" -skip-expansions "${sources[@]}" \
    2> /dev/null > "$OUT/export.json"
python3 - "$OUT/export.json" "$ROOT" > "$OUT/uncovered.txt" <<'EOF'
import collections, json, os, subprocess, sys
data = json.load(open(sys.argv[1]))
root = sys.argv[2]
# A function appears once per binary that contains it: keep the largest count.
count, name = collections.defaultdict(int), {}
for function in data["data"][0]["functions"]:
    path = os.path.relpath(function["filenames"][0], root)
    if not path.startswith("miniraft/"):
        continue
    key = (path, function["regions"][0][0])
    count[key] = max(count[key], function["count"])
    name[key] = function["name"]
never = sorted(key for key, value in count.items() if value == 0)
names = subprocess.run(["c++filt"], input="\n".join(name[key] for key in never),
                       capture_output=True, text=True).stdout.splitlines()
for (path, line), demangled in zip(never, names):
    print(f"{path}:{line} {demangled}")
EOF
rm "$OUT/export.json"

"$COV" show "${objects[@]}" -instr-profile="$PROF/all.profdata" -format=html \
    -show-line-counts-or-regions -show-branches=count -output-dir="$OUT/html" \
    "${sources[@]}" 2> /dev/null

tail -1 "$OUT/summary.txt" | awk '{ print "total: lines " $10 ", functions " $7 ", branches " $13 }'
echo "wrote $OUT/summary.txt, sources.txt, uncovered.txt and html/index.html"
