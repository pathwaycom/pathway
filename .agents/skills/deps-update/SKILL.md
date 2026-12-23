---
name: deps-update
description: >-
  Routine dependency maintenance for Pathway: upgrade the Rust toolchain to the
  latest stable release, and bump Rust crates and Python packages whose
  changelogs bring security fixes, bug fixes, or optimizations. Use only when
  the user explicitly asks to update dependencies, upgrade Rust, bump
  libraries, or invokes $deps-update / /deps-update. Do not activate during
  ordinary development work, and not merely to port, install, or edit this
  skill.
---

# Pathway Dependency Update Skill

Pathway has three classes of dependencies, and each run of this skill goes
through all three:

1. **The Rust toolchain** — a new stable compiler ships roughly every month.
2. **Rust crates** — `Cargo.toml` / `Cargo.lock`.
3. **Python packages** — `pyproject.toml`.

The guiding principle: **upgrade only when it buys something.** A bump is
justified by a security fix, a bug fix, or an optimization. "There is a newer
version" is not a reason. The toolchain is the exception: it always moves to
the latest stable release.

## Discovery and repository context

The canonical skill lives in `.agents/skills/deps-update/` in the Pathway
project. `.claude/skills` is a relative symlink to `.agents/skills`, sharing
all skills between Codex and Claude Code. Invoke it as `$deps-update` in Codex
or `/deps-update` in Claude Code.

Before anything else, determine which repository you are in. The Pathway
project is mirrored from the private IoT-Pathway monorepo to the public
`pathwaycom/pathway` repository, and the scope of the work differs:

- **IoT-Pathway checkout** — the Pathway project is `public/pathway/`; the
  monorepo root contains a second `rust-toolchain.toml`, `pixi.toml` /
  `pixi.lock`, `.jenkins/`, and other Rust crates. Detect it by the presence
  of `../../.jenkins/integration_tests/` and `../../pixi.toml` relative to the
  Pathway project.
- **Standalone `pathwaycom/pathway` checkout** — only the Pathway project
  itself. There is no Jenkins infrastructure and no integration-test compose
  file.

Resolve paths from the actual checkout rather than assuming the working
directory. Read the project `CLAUDE.md` for the required checks and the
CHANGELOG rules before changing anything.

## Phase 1 — Rust toolchain

### Find the target version

Take the **latest stable** Rust release (e.g. from
`https://static.rust-lang.org/dist/channel-rust-stable.toml` or
`rustup check`). In IoT-Pathway the toolchain is also pinned through pixi, so
confirm the same version is available on conda-forge
(`pixi search rust`); if conda-forge lags, use the newest version available
in both and say so in the report. If the project is already on the latest
stable, skip to Phase 2.

### Update every place the version is pinned — and nothing else

Do not rely on a hardcoded list alone: before editing, look at the previous
toolchain upgrades to see what they touched, and mirror that set. In
IoT-Pathway:

```bash
git log --format='%h %ad %s' --date=short -G'channel' -- public/pathway/rust-toolchain.toml | head
git show --stat <commit>   # for the last two or three upgrades
```

As of the last upgrades, the set is:

| Location | What |
|---|---|
| `rust-toolchain.toml` (monorepo root) | `channel = "X.Y.Z"` — its header comment asks to keep it in sync with the two below |
| `pixi.toml` (monorepo root) | `[feature.rust.dependencies]`: `rust` and `rust-src`, e.g. `"X.Y.Z.*"` |
| `pixi.lock` (monorepo root) | regenerate with pixi; do not hand-edit |
| `public/pathway/rust-toolchain.toml` | `channel = "X.Y.Z"` |
| `public/pathway/Cargo.toml` | `rust-version = "X.Y.Z"` |
| `public/pathway/.github/workflows/pull.yml` | `env.RUST_TOOLCHAIN` |

In a standalone checkout only the last three apply. Other workflows
(`cargo-sort.yml`, `pytest.yml`) read the version from `rust-toolchain.toml`
and need no edit — verify that is still the case with a repository-wide grep
for the old version string, both in the project and in every `.github/`
directory.

**Do not touch places that are not updated as part of regular upgrades**,
even if they pin an older toolchain — for example `rustup toolchain install`
lines in `public/dockerhub/pathway/Dockerfile-*` or `docker/Dockerfile-*`. If
the grep finds such places, list them in the report as "found, intentionally
left as is" and let the developer decide.

### Fix lints and formatting

A new compiler brings new clippy lints and occasionally `rustfmt` changes.
Run `cargo fmt` and `cargo clippy --all-targets` and fix **all** warnings
(zero tolerance, per `CLAUDE.md`). Fix the code; use `#[allow(...)]` only
when the lint is genuinely wrong for that spot, and add a comment explaining
why.

In IoT-Pathway, also run `cargo fmt` and `cargo clippy --all-targets` on the
other Rust crates that use the root toolchain and are maintained regularly —
previous upgrades touched `public/pathway-benchmarks/**/services/*` and
`projects/nato/simulation`. Leave `projects/pathway/experimental/**`,
`experimental/**`, and `third_party/**` alone. The vendored forks under
`public/pathway/external/` are compiled as part of the engine, so warnings
the engine build surfaces there must be fixed too.

## Phase 2 — Rust crates

### How versions are expressed

Crates in `public/pathway/Cargo.toml` are written with full versions
(`tokio = "1.54.1"`). Cargo treats that as a caret minimum; the version
actually built is pinned in `Cargo.lock`. A justified bump therefore updates
**both**: raise the version in `Cargo.toml` and update the lock
(`cargo update -p <crate> --precise <version>`). Keep `Cargo.toml` sorted —
CI runs `cargo sort --check --check-format` on every manifest outside
`external/`.

### Find candidates

- `cargo outdated --root-deps-only` (and without the flag for transitive
  crates), or the crates.io API when the tool is missing.
- `cargo audit` for known vulnerabilities — it includes **transitive**
  crates. An advisory is a reason to bump, not a gate: when no compatible
  fixed release exists (an upstream crate still pins the vulnerable range),
  skip it, say why in the report, and go on with the other updates.
- Do not use `cargo deny`. `deny.toml` is an old on-demand configuration that
  CI does not run and nobody maintains; its license and advisory findings
  on `develop` are not this skill's to fix, and they never block an update.

### Decide per crate

For every direct dependency with a newer version, read the changelog
between the current and the candidate version: `CHANGELOG.md` in the crate's
repository, GitHub releases, or the docs.rs / crates.io release notes. Bump
when the changelog mentions any of:

- a **security** fix or advisory;
- a **bug fix**;
- an **optimization** / performance improvement.

Deciding whether a bug fix or an optimization actually affects Pathway is
often impossible to verify. Lean toward **assuming it does**, and skip only on
obvious counterexamples: the fix is in a feature or platform we do not enable
(check the `features = [...]` list), in an API we never call, or in a
target we do not build for. Write the reason down either way — it goes into
the report.

Additional rules:

- **Transitive crates** in `Cargo.lock` are bumped by the same criteria — an
  advisory, a bug fix, or an optimization — with
  `cargo update -p <crate> --precise <version>`. Never run a blanket
  `cargo update`.
- **Major / semver-breaking versions** are allowed when justified; adapt the
  code to the new API.
- **Inline comments are constraints while they are still true.** E.g.
  `tantivy = "..."  # don't bump before the RAG integration test failure is
  investigated` or a `~` requirement. Check whether the reason still holds
  (is the referenced issue fixed? does the test pass now?). If it holds, skip
  and say so; if it no longer holds, bump and remove or update the comment.
- **Families move together**: `pyo3` + `pyo3-build-config` +
  `pyo3-async-runtimes` + `pyo3-log` + `numpy`; `opentelemetry*`;
  `iceberg*`; `aws-*`; `reqwest` and its duplicated alias.
- The vendored forks under `external/` (timely, differential) are out of
  scope.
- A new transitive crate needs a license compatible with the project's
  (permissive, such as MIT, Apache-2.0 or BSD); name it in the report when
  it is anything else.

### Audit behavior changes of every version that moves

Reading a changelog to *justify* a bump is not enough: the same entries can
change behavior that Pathway's code relies on, and a fix in a library breaks
the code that worked around the old behavior. Pathway 0.34.0 shipped such a
regression: `tokio-postgres` 0.7.18 → 0.7.19 — a patch release, taken for its
fixes — started to read `tcp_user_timeout` in a connection string as
milliseconds instead of seconds. Pathway's Python side still divided the
libpq-style milliseconds by 1000 for the old parser, so the default
five-minute timeout became 300 ms, and the Postgres connectors dropped their
connections whenever the server paused for longer. The unit tests checked
only the settings dictionary, not what the library finally received, and the
integration tests never paused the server, so everything stayed green.

Therefore, after all bumps are chosen:

1. **List every version that moved**, from the lock diff, not from the list
   of crates you chose: `git diff -- Cargo.lock` (and the installed Python
   versions before and after). Bumping one crate pulls up others; each one
   counts, patch releases included.
2. **Read the changelog of each moved version range for behavior changes**,
   whatever the reason for the bump: units and defaults (timeouts, sizes,
   intervals), parsing of configuration and connection strings, retry and
   reconnection semantics, error types and messages Pathway matches on,
   serialization and wire formats, ordering, rounding, time zones, feature
   flags turned on or off. Fixed bugs count as behavior changes.
3. **Find Pathway code that depends on each change**: grep both the Rust
   engine and the Python package (`python/pathway/io/`, `xpacks/`), which
   often build strings or options that a Rust library parses. Search for the
   option or API name, and for comments that describe the library's old
   behavior or a workaround (`interprets`, `unlike libpq`, `workaround`,
   `seconds`, `milliseconds`, the crate's name).
4. **Adapt the code in the same change**, and add a test that pins the
   effective value at the boundary — what the library actually receives or
   does (the final connection string, the socket option, the bytes written)
   — rather than an intermediate value of ours. Where a unit test cannot
   reach the boundary, add an integration test that exercises the changed
   behavior (e.g. a server that pauses longer than the old wrong value).
5. If the dependency cannot be adapted to right away, do not take that bump;
   revert it and record why.

The report lists every behavior change found and what was done about it,
including "checked, Pathway does not depend on it".

## Phase 3 — Python packages

Python dependencies in `public/pathway/pyproject.toml`
(`[project] dependencies` and `[project.optional-dependencies]`) are pinned
loosely, with lower and sometimes upper bounds. Requirements files under
`examples/` and `integration_tests/` are out of scope.

- **Lower bound (`>=`)**: raise it to the version that contains the
  justifying fix, using the same security / bug fix / optimization criteria
  and the same bias as for Rust. Raising the floor is what forces users onto
  the fixed version, so this is the main lever.
- **Upper bound (`<`)**: move it to admit a new major version only if the
  tests pass with that version installed (unit tests, plus integration tests
  where available — see Phase 4).
- Respect environment markers (`python_version < '3.15'` etc.): handle each
  marker-specific line separately.
- Inline comments (e.g. `setuptools < 82.0.0  # required due to ...`) are
  constraints while the referenced problem still exists — check it.
- Find candidates with `pip index versions <pkg>` or the PyPI JSON API; check
  advisories with `pip-audit` if available. Read changelogs from the
  project's release notes or `CHANGELOG`.
- Audit the behavior changes of every package whose version moved, the same
  way as for Rust crates (Phase 2, "Audit behavior changes of every version
  that moves").

Install the new versions into the development environment before testing, so
the tests actually run against what you declared.

## Phase 4 — Verification

Run in this order and fix everything before moving on:

1. The full `CLAUDE.md` check list (`black`, `flake8`, `mypy`, `typos`,
   `cargo fmt`, `cargo clippy --all-targets`), plus
   `cargo sort --check --check-format`.
2. All Python unit tests:
   `pytest -v --doctest-modules --pyargs pathway`.
3. **All** integration test suites — not only those of connectors whose
   libraries changed. A dependency bump can break things far from where it
   was made.
   - **IoT-Pathway**: use the Jenkins-identical flow from
     `.jenkins/integration_tests/readme.md`
     (`integration-tests.sh build_docker_image`, then every suite from the
     `TESTS` map, with `-n 24` for the slow ones). Use an isolated Compose
     project name and never tear down another checkout's containers. The
     `bug-fix` skill describes this flow in detail.
   - **Standalone checkout**: run the integration tests whose services you
     can bring up locally; list the rest in the report as **not verified**.
     Never invent a CI-equivalent run.
   - Revert any temporary port or config edits made for local runs.
4. If a bump breaks something you cannot fix with a reasonable change,
   **revert that one bump** (keep the others) and record it in the report with
   the failure.

### The real Jenkins job (IoT-Pathway only)

Passing locally is not the end: the change must also pass the
`Pathway-IntegrationTest` job in Jenkins. That job runs on a pushed branch.
When the invocation itself already authorizes commits, pushes and Jenkins
runs — a scheduled run whose instructions grant this — follow those
instructions and do not ask. Otherwise, once local verification is green,
**ask the user** how to proceed:

- **The user commits and pushes** — print a suggested branch name and commit
  message, and the exact steps to trigger the Jenkins job for that branch, and
  stop.
- **You commit and push** — only with that explicit answer. Create a feature
  branch (never commit to `develop` or any protected branch), commit, push
  (never force-push), trigger the Jenkins job for all suites, wait for it, and
  fix and re-run on failures as described below. Do not open or merge a PR
  unless asked.

Do not choose for the user; unless the invocation authorizes it, this
decision is theirs every run.

Name the branch `deps-update/YYYY-MM-DD/<description>`: the date of the run
in Europe/Paris and a short lowercase kebab-case summary of the main change,
e.g. `deps-update/2026-12-23/rust-1-93-tokio-openssl`.

#### Acceptance rule and re-runs

A dependency update is accepted only when **every** integration suite has
passed in a single Jenkins run on the commit that is being merged. A green
subset is never enough, because a bump can break a suite far from the code it
touched.

After a failure, fix or revert, push, and re-run:

- **Did the fix change dependencies?** Any change to `Cargo.toml`,
  `Cargo.lock`, `pyproject.toml`, `pixi.toml` / `pixi.lock` or the toolchain,
  a revert of a bump included, and any code change made to adapt to an API,
  needs a new **full** run, even if only one suite failed before. A trivial
  change unrelated to dependencies, such as a comment, a doc, a CHANGELOG
  line or this skill, does not need a re-run: the last full green run still
  stands.
- **The failed suites include neither of the long ones (`WORDCOUNT`, `RAG`):**
  first re-run only the failed suites. It is fast and shows whether the fix
  works. Only when that subset is green, trigger the full run, which is the
  one that counts.
- **`WORDCOUNT` or `RAG` must be re-run:** skip the subset step and trigger
  the full run at once. The long suite sets the wall-clock time anyway, so
  splitting gains nothing.

Report the full run that accepted the change (a link to the build and its
result) and every earlier run with its failures.

## Phase 5 — Report

Print the report directly in the conversation for the user who invoked the
skill — not to a file and not as an artifact — unless the invocation names
another destination (a scheduled run puts it into the PR description and its
own end-of-run message). Structure:

1. **Rust toolchain**: old → new, every file changed, places found but
   intentionally left unchanged, lint fixes made (briefly, by kind).
2. **Rust crates**: a table of every crate considered —
   `crate | old → new (or "skipped") | reason | behavior changes and what was done | changelog link`.
   Include transitive crates that moved and crates that were skipped because
   of an inline constraint.
3. **Python packages**: the same table, noting whether the lower or the upper
   bound moved.
4. **Reverted bumps**: what failed and why.
5. **Verification**: which checks, unit tests, and integration suites ran and
   their results; which suites were **not** verified and why; Jenkins status.
6. **CHANGELOG**: per `CLAUDE.md`, the CHANGELOG is for Python users only.
   Add an entry only for user-visible effects — e.g. a raised lower bound of a
   Python dependency because of a security or bug fix. Engine-only crate and
   toolchain updates never go into the CHANGELOG.

## What not to do

- Do not upgrade for the sake of upgrading.
- Do not treat a patch release, or a bump made for a security fix, as free of
  behavior changes: audit it like any other.
- Do not run a blanket `cargo update` or `pip install -U` over everything.
- Do not touch pins that are not part of regular upgrades (Dockerfiles,
  experimental projects, `third_party/`, vendored forks, example
  requirements).
- Do not commit, push, or trigger Jenkins without the user's answer from
  Phase 4, unless the invocation itself authorizes it.
