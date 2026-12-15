#!/usr/bin/env bash
# Run each cell in a subshell so a failure does not skip subsequent cells.
set -u
mode=${1:?expected test, wheels or upgrade}
versions=(3.11 3.12 3.13 3.14 3.15)
bounds=(lowest latest)
case "$mode" in
    test) ;;
    wheels) versions=(3.12) ;;
    upgrade) bounds=(upgrade) ;;
    *) exit 2 ;;
esac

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
        uv pip install -r "$pins"
        uv pip check
    fi

    # Nested Poe commands must not restore the locked versions.
    export UV_NO_SYNC=1
    uv run poe test
    if [[ $python == 3.12 ]]; then
        uv run poe test-examples
    fi
    if [[ $mode == upgrade ]]; then
        ./scripts/build.sh
    fi
}

total=$((${#versions[@]} * ${#bounds[@]}))
failed=0
summary=${GITHUB_STEP_SUMMARY:-/dev/null}
report="$RUNNER_TEMP/failed-tasks.txt"
{
    echo "### ${RUNNER_OS:-local} $mode matrix"
    echo
    if [[ $mode == upgrade ]]; then
        echo '| Python | Upgrade |'
        echo '| --- | --- |'
    else
        echo '| Python | Lowest | Latest |'
        echo '| --- | --- | --- |'
    fi
} >> "$summary"

for python in "${versions[@]}"; do
    row="| $python |"
    for bound in "${bounds[@]}"; do
        label="Python $python / $bound"
        echo "::group::$label"
        : > "$report"
        (
            set -e
            export WORKSPACE_POE_FAILED_TASKS="$report"
            run_cell
        )
        status=$?
        echo '::endgroup::'
        result=Passed
        if ((status)); then
            tasks=$(<"$report")
            result="Failed: ${tasks:-exit $status}"
            echo "::error title=$label::${RUNNER_OS:-local} $mode — $result"
            failed=$((failed + 1))
        fi
        row+=" $result |"
    done
    echo "$row" >> "$summary"
done
echo "::notice title=${RUNNER_OS:-local} $mode matrix::$((total - failed)) of $total combinations passed."
exit "$((failed > 0))"
