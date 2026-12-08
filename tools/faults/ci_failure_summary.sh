#!/bin/sh
# Print a Markdown table of a workflow run's jobs that did not succeed, with
# the fault schedule seed each one printed, for the run's summary page.
#
#   tools/faults/ci_failure_summary.sh OWNER/REPO RUN_ID [ATTEMPT]
#
# Needs gh with a token that can read Actions (GH_TOKEN in CI). Jobs that are
# still running (such as the one calling this) and skipped jobs are left out.
set -eu
repo=$1 run=$2 attempt=${3:-1}
jobs=$(gh api --paginate "repos/$repo/actions/runs/$run/attempts/$attempt/jobs" \
    --jq '.jobs[] | select(.conclusion != null and .conclusion != "success" and .conclusion != "skipped")
          | [.id, .name, .conclusion] | @tsv')
if [ -z "$jobs" ]; then
    echo "Every job passed."
    exit 0
fi
echo "| Job | Result | Seed |"
echo "|---|---|---|"
printf '%s\n' "$jobs" | while IFS="$(printf '\t')" read -r id name conclusion; do
    # The run step prints "fault schedule seed: N (...)"; the echoed script
    # itself shows $SEED unexpanded, so only the printed line has digits.
    logs=$(gh api "repos/$repo/actions/jobs/$id/logs" 2>/dev/null) || true
    seed=$(printf '%s\n' "$logs" | grep -o 'fault schedule seed: [0-9][0-9]*' | head -n 1 | sed 's/.*: //') || true
    # The fault harness prints INFRASTRUCTURE: when only LazyFS failed.
    if printf '%s\n' "$logs" | grep -q 'INFRASTRUCTURE: '; then conclusion="$conclusion (LazyFS, not miniraft)"; fi
    echo "| $name | $conclusion | ${seed:--} |"
done
