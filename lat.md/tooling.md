# Tooling

Repository tooling for checks, changelogs, releases, and publishing, all driven from the workspace root through Poe tasks.

Contributor commands are listed in [[CONTRIBUTING.md]]; this page explains the design behind them.

## Workspace tasks

Lint, typecheck, and test tasks are defined once and inherited by every package, then fanned out by a Python runner.

Packages include the shared [[scripts/poe/poe.toml]] and only override tasks for genuine differences. The runner in [[scripts/poe/workspace_poe.py]] maps scopes — package names, `root`, or paths — to owning packages and runs them in parallel; the full design is in [[scripts/poe/README.md]].

Example tests are opt-in: a package declares its own `test-examples` task and owns discovery, credentials, setup, and cleanup, so live examples skip safely when secrets are missing.

### Git hooks

Repo-managed hooks run the same checks against exactly what is being committed or pushed, not the dirty worktree.

`uv run poe setup` installs hooks from `scripts/githooks/`. Pre-commit runs against a snapshot of the staged index and pre-push against the pushed commit tree, selected with `WORKSPACE_POE_GIT_SCOPE`. CI uses the pull request's base commit and remains authoritative.

The hook and news-fragment tests use [[tests/unit/conftest.py#git_tmp_path]] for disposable repositories so cleanup can remove read-only Git objects on Windows.

### Dependency compatibility matrix

[[.github/workflows/ci.yml]] uses five test jobs. Linux and Windows each split lowest and latest dependencies across two runners. macOS shares one runner across both bounds to avoid queueing for a second machine.

[[scripts/run_test_matrix.py#main]] runs the five Python versions sequentially in each single-bound job, reusing the checkout and normal ggt parallelism. On macOS, the pool defaults to two concurrent cells; `TEST_MATRIX_WORKERS` selects one to ten.

On macOS, [[scripts/run_test_matrix.py#cell_workspace]] gives each combination a detached worktree, virtual environment and temporary directory. Cells share the installed JavaScript fixtures and uv's download cache, persisted across runs using [[uv.lock]]. Each cell keeps the standard [[scripts/poe/workspace_poe.py#run_group]] package parallelism but sets `WORKSPACE_POE_GGT_PARALLEL=0` so [[scripts/poe/tasks/tool]] defaults to one ggt worker per package.

[[.github/scripts/test_matrix.sh]] excludes live tests from all 30 compatibility cells. The Linux latest job runs `poe test-live` and `poe test-examples` once per CI run on Python 3.12 with locked dependencies. Only that step receives API credentials; missing credentials still skip the corresponding tests.

[[scripts/poe/workspace_poe.py#live_test_scopes]] discovers live API modules under each workspace member's `tests/live/` directory and runs them through the package test task with `-m live`. It excludes `test_examples.py`, which belongs to the separate example aggregate.

[[tests/unit/test_workflow_matrix.py#test_compatibility_cells_run_once_and_only_one_job_runs_live|Matrix coverage]] checks that each OS, Python version and dependency bound occurs once and that only one job opts into live tests.

The pool groups each cell's output. After a failure it stops starting cells, lets active cells finish cleanup and marks unstarted combinations as skipped in the per-package failure summary. GitHub Actions cancels the other test jobs when a test job fails. The scheduled upgrade workflow retains its own test and example selection.

[[scripts/dependency_versions.py#runtime_requirements]] reads installed workspace metadata, including extras and interpreter markers, omitting local peers. [[scripts/dependency_versions.py#workspace_requirements]] keeps development tools locked while allowing shared runtime requirements to vary.

[[scripts/dependency_versions.py#resolve_boundary]] selects the lowest or latest jointly compatible direct dependencies with wheels for the current interpreter. Transitive dependencies use compatible recent releases. [[tests/unit/test_dependency_versions.py#test_boundary_respects_project_config|Local index tests]] verify uv's release cutoffs and exceptions. Bundled wheels use the same pins as constraints, without installing unrelated dependencies.

[[scripts/poe/workspace_poe.py#print_failure_summary]] reports failed task names separately from tracebacks so the matrix can identify affected packages without parsing logs. [[tests/unit/test_publish.py#publish_summary]] keeps simulated release reports out of the real GitHub job summary.

Workflow SHA pins and transitive actions are recorded in [[.github/workflows/actions.lock]]. Regenerate with `gh actions-lock --no-narrow` to preserve inline SHAs for the offline security audit.

## Releases

Packages are released independently, with version bumps derived from news fragments and workspace dependency cascades.

Release mechanics are documented in [[RELEASING.md]]. Package discovery and ordering come from uv workspace metadata via [[scripts/workspace.py#packages]] and [[scripts/workspace.py#topological_names]], never from a hard-coded package list.

### News fragments

Every user-visible package change carries a fragment at `changes/<package>/<id>.<type>.md`, which becomes exactly one changelog entry.

In the interactive editor, [[scripts/clogedit.py#ChangelogApp#action_next|Enter]] first saves the package selection, then edits each selected package at its highlighted change level. The [[tests/unit/test_clogapp.py#test_clogedit_edits_each_selected_package_at_its_highlighted_level|multi-package test]] checks the editor calls and resulting drafts using explicit widget choices.

Types map to bumps: `breaking` is major (minor while a package is `0.x`), `feature` is minor, and `bugfix`, `docs`, and `internal` are patch; the largest bump per package wins. [[scripts/release.py#compute_releases]] adds dependency-only patch releases for dependents whose workspace lower bounds must move.

Packages at the unpublished `0.0.0` sentinel are exempt from enforcement and cascades; their first fragment promotes them to `0.1.0`. A package adopting a distribution name that already has PyPI releases declares the last one as `previous-version`, and [[scripts/release.py#previous_version]] makes its first release continue from there. CI enforces fragments with `uv run poe check-news-fragments`.

### Dynamic dependencies

Published dependency lists are generated at build time so workspace lower bounds always match the sibling versions being released.

Packages declare dependencies under `[tool.vercel.release.dependencies]` and mark `project.dependencies` dynamic. [[scripts/hatch_build.py#WorkspaceDependenciesMetadataHook]] rewrites workspace requirements to the current sibling versions while preserving markers, extras, and upper bounds. Local development resolves the same packages through `[tool.uv.sources]` workspace links.

Each package's `hatch_build.py` only locates that shared hook and runs it. A source archive and a generated bundle carry their own copy, and [[src/vercel-drives/hatch_build.py#_shared_hook_path]] runs that copy and nothing else, because the directories above an unpacked archive may be writable by other users. Only a checkout has no packaged copy, and there [[src/vercel-drives/hatch_build.py#_declared_hook_source]] runs the file the package's own sdist `force-include` ships as that copy. The location is declared once, inside the package, and is never discovered: uv passes a build hook nothing that names the workspace root, and an ancestor's `[tool.uv.workspace]` claiming the package is not authority to run its code. [[tests/unit/test_release_system.py#test_unpacked_source_archive_never_runs_a_hook_from_outside_it|One regression test]] plants a hook above an unpacked archive, and [[tests/unit/test_release_system.py#test_checkout_runs_only_the_hook_its_own_pyproject_names|another]] plants a workspace and hook in a shared `src/` directory; neither hook runs.

The workspace root itself is not buildable: [[scripts/no_root_build.py]] is its build backend and always fails.

### Publishing

Merged release PRs are published by GitHub Actions through PyPI trusted publishing; maintainers never upload from their machines.

[[scripts/publish.py]] has `detect`, `build`, and `publish` stages that communicate through a JSON plan. Every package builds and passes installed-wheel checks before any upload. Release PRs carry the `release` label, which makes CI run the same stages with `--dry-run`.

Most packages also publish a `-bundle` variant with their third-party dependencies vendored, assembled by [[scripts/bundle_release.py#build_bundle_package]]. The common HTTP stack is vendored once into a shared `vercel-internal-shared-vendored-deps` distribution so bundles do not each carry a copy. AnyIO and the integrated frameworks stay ordinary peer dependencies because they share state with application code.

Packages extracted from the unbundled `vercel` distribution opt out through [[scripts/bundle_release.py#UNBUNDLED_PACKAGES]]. This keeps changes to their wheel layout from accidentally enabling bundle publication.

Libraries with required compiled extensions cannot be vendored, because bundling drops `*.so` files: Pydantic needs `pydantic-core`, and cbor2 needs its `_cbor2` module. Every package that depends on one must list it in [[scripts/bundle_release.py#EXTERNAL_DEPENDENCIES]], or its bundle fails to build or import.

[[.github/scripts/test_installed_wheel.sh]] detects vendored HTTP clients in the package and its local bundle dependency wheels. It adapts test imports and excludes respx-dependent tests because respx patches only unvendored transports; workspace tests retain that coverage.

## Knowledge graph checks

This `lat.md/` graph is validated in CI so links into source code and between sections cannot silently rot.

The `lat.md check` job in [[.github/workflows/ci.yml]] runs Lat's checker on every push and pull request, and **CI Overall** requires it to pass. Locally, run `lat check` after changing documented code or these files; agent-facing workflow instructions live in the generated section of [[AGENTS.md]].
