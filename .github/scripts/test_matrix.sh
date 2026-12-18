#!/usr/bin/env bash
set -uo pipefail
mode=${1:?expected test, wheels or upgrade}
results="$RUNNER_TEMP/$mode-matrix"

summarize() {
    local bounds=(lowest latest) total=0 passed=0 dir bound result
    {
        echo "### ${RUNNER_OS:-local} $mode matrix"
        echo
        if [[ $mode == upgrade ]]; then
            bounds=(upgrade)
            echo '| Python | Upgrade |'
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
            done
            echo
        done
    } >> "$GITHUB_STEP_SUMMARY"
    echo "::notice title=${RUNNER_OS:-local} $mode matrix::$passed of $total combinations passed."
}

if [[ $2 == summary ]]; then
    set -e
    summarize
    exit 0
fi

python=${2:?expected Python version}
bound=${3:?expected dependency bound}
run_cell() {
    if [[ $mode == upgrade ]]; then
        uv sync --all-packages --upgrade --python "$python"
    else
        uv sync --all-packages --locked --python "$python"
        pins="$RUNNER_TEMP/requirements-$python-$bound.txt"
        uv run --no-sync python scripts/dependency_versions.py "$bound" > "$pins"
        if [[ $mode == wheels ]]; then
            for package in vercel-internal-core vercel-queue vercel-sandbox; do
                VERCEL_TEST_CONSTRAINTS="$pins" uv run --no-sync python scripts/bundle_release.py \
                    test-wheel --package "$package" --dist-dir dist
            done
            return
        fi
        interpreter=$(uv run --no-sync python -c 'import sys; print(sys.executable)')
        uv pip install --python "$interpreter" -r "$pins"
        uv pip check --python "$interpreter"
        if [[ -n ${CELERY_PROBE_LOG:-} ]]; then
            uv run --no-sync python -c 'import pathlib, shutil, sysconfig; dest = pathlib.Path(sysconfig.get_path("purelib")); shutil.copyfile(".github/diagnostics/celery_import_probe.py", dest / "_vercel_celery_import_probe.py"); (dest / "_vercel_celery_import_probe.pth").write_text("import _vercel_celery_import_probe\n")'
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
    if [[ -n ${CELERY_PROBE_SAMPLE:-} ]]; then
        bad=0
        (
            cd integrations/vercel-celery
            echo "Sampling $CELERY_PROBE_SAMPLE fresh ggt collectors"
            bad=0
            for ((i=1; i<=CELERY_PROBE_SAMPLE; i++)); do
                log="$RUNNER_TEMP/ggt-sample-$i.log"
                if ! uv run --no-sync ggt --list . > "$log" 2>&1 || [[ $(grep -c 'tests.integration.test_celery_vqs_worker::' "$log") != 6 ]]; then
                    echo "Sample $i failed"
                    cat "$log"
                    bad=$((bad + 1))
                fi
            done
            echo "$bad/$CELERY_PROBE_SAMPLE samples failed"
            ((bad == 0))
        ) || bad=1
        LOGRAIL=info uv run poe test vercel-celery || bad=1
        return "$bad"
    fi
    uv run poe test
    if [[ $python == 3.12 ]]; then
        uv run poe test-examples
    fi
    if [[ $mode == upgrade ]]; then
        ./scripts/build.sh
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
