#!/usr/bin/env bash
set -uo pipefail
mode=${1:?expected test, wheels or upgrade}
results="$RUNNER_TEMP/$mode-matrix"

summarize() {
    local bounds=(lowest latest) total=0 passed=0 skipped=0 dir bound result
    {
        echo "### ${RUNNER_OS:-local} $mode matrix"
        echo
        if [[ $mode == upgrade ]]; then
            bounds=(upgrade)
            echo '| Python | Upgrade |'
            echo '| --- | --- |'
        elif [[ $mode == test ]]; then
            case ${1:-} in
                lowest) echo '| Python | Lowest |' ;;
                latest) echo '| Python | Latest |' ;;
                locked) echo '| Python | Locked |' ;;
                *) echo "Unknown dependency bound: ${1:-}" >&2; return 1 ;;
            esac
            bounds=("$1")
            echo '| --- | --- |'
        else
            echo '| Python | Lowest | Latest |'
            echo '| --- | --- | --- |'
        fi
        for dir in "$results"/*; do
            printf '| %s |' "${dir##*/}"
            for bound in "${bounds[@]}"; do
                result=$(<"$dir/$bound")
                printf ' %s |' "$result"
                total=$((total + 1))
                if [[ $result == Passed ]]; then passed=$((passed + 1)); fi
                if [[ $result == Skipped ]]; then skipped=$((skipped + 1)); fi
            done
            echo
        done
    } >> "$GITHUB_STEP_SUMMARY"
    local notice="$passed of $total combinations passed."
    if ((skipped)); then notice+=" $skipped skipped after failure."; fi
    echo "::notice title=${RUNNER_OS:-local} $mode matrix::$notice"
}

if [[ $2 == summary ]]; then
    set -e
    summarize "${3:-}"
    exit 0
fi

python=${2:?expected Python version}
bound=${3:?expected dependency bound}
run_cell() {
    if [[ $mode == upgrade ]]; then
        uv sync --all-packages --upgrade --python "$python"
    else
        uv sync --all-packages --locked --python "$python"
        if [[ $bound != locked ]]; then
            pins="$RUNNER_TEMP/requirements-$python-$bound.txt"
            uv run --no-sync python scripts/dependency_versions.py "$bound" > "$pins"
            if [[ $mode == wheels ]]; then
                # The installed-wheel checks run uv in an isolated environment.
                export UV_PYTHON="$python"
                for package in vercel-internal-core vercel-queue vercel-sandbox; do
                    VERCEL_TEST_CONSTRAINTS="$pins" uv run --no-sync python scripts/bundle_release.py \
                        test-wheel --package "$package" --dist-dir dist
                done
                return
            fi
            interpreter=$(uv run --no-sync python -c 'import sys; print(sys.executable)')
            uv pip install --python "$interpreter" -r "$pins"
            uv pip check --python "$interpreter"
        fi
    fi

    # Nested Poe commands must not restore the locked versions.
    export UV_NO_SYNC=1
    # Keep warnings, errors and Poe's failure summary, not every passing test.
    export LOGRAIL=warning
    if [[ $mode == test ]]; then
        export VERCEL_DEVALUE_JS="$RUNNER_TEMP/devalue"
        export VERCEL_WORKFLOW_CLI="$RUNNER_TEMP/workflow-cli/node_modules/workflow"
        export PYTEST_ADDOPTS="-o faulthandler_timeout=120"
    fi
    echo "Running tests on Python $python with $bound dependencies"
    if [[ $mode == upgrade ]]; then
        uv run poe test
        if [[ $python == 3.14 ]]; then
            uv run poe test-examples
        fi
        ./scripts/build.sh
    else
        uv run poe test -- -m 'not live'
    fi
}

mkdir -p "$results/$python" || exit 1
export WORKSPACE_POE_FAILED_TASKS="$results/$python/$bound.tasks"
: > "$WORKSPACE_POE_FAILED_TASKS"
(set -e; run_cell)
status=$?
result=Passed
if ((status)); then
    tasks=$(<"$WORKSPACE_POE_FAILED_TASKS")
    result="Failed: ${tasks:-exit $status}"
    echo "::error title=Python $python / $bound::${RUNNER_OS:-local} $mode — $result"
fi
echo "$result" > "$results/$python/$bound"
exit "$status"
