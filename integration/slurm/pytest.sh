#!/usr/bin/env bash
set -euo pipefail
[[ $(hostname) == cwtest && -f /run/slurm/ready && $(id -un) == runner ]]
cd /opt/workflows
results=$(mktemp -d /work/tests-XXXXXXXX)
export CW_TEST_SLURM=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
status=0
python -m pytest -v -ra --tb=short -p no:cacheprovider tests/test_workflows.py tests/slurm_checks.py \
    "$@" --basetemp="$results/cases" || status=$?
if [[ -d $results/cases ]]; then
    sacct -X --array -o JobID,State,Start,End,ExitCode > "$results/accounting.txt"
    find "$results/cases" -type f -name exit -print -exec cat {} \; > "$results/receipts.txt"
    if [[ ${CI:-} == true ]]; then
        cat "$results/accounting.txt" "$results/receipts.txt"
        find "$results/cases" -name index.json -print -exec cat {} \;
    fi
fi
if [[ -f /run/slurm/dev ]]; then echo "Run files, accounting and receipts: $results"; fi
exit "$status"
