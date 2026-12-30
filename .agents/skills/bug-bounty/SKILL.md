---
name: bug-bounty
description: >-
  Hunt for real bugs in a user-specified part of the Pathway codebase through
  source analysis, reproducible tests, and verified fixes. Use only when the
  user explicitly requests bug hunting, a bug bounty, or an equivalent request
  in any language. Do not activate during ordinary development or when asked
  only to port, install, or edit this skill.
---

# Bug Bounty

Autonomous bug hunting in a user-defined scope of the Pathway codebase. Work
through varied hypotheses, confirm real defects with tests, fix their root
causes, and record the evidence. Continue until the stopping criteria below
are met or the user stops the investigation. Do not claim that testing proves
the absence of bugs.

## Discovery and repository paths

The canonical skill lives in `.agents/skills/bug-bounty/` in the Pathway
project. `.claude/skills` is a relative symlink to `.agents/skills`, so Codex
and Claude Code use the same files. Invoke it as `$bug-bounty` in Codex or
`/bug-bounty` in Claude Code; explicit natural-language requests also apply.

Read the applicable project instructions (`AGENTS.md`, or `CLAUDE.md` where
the project keeps its conventions) and `CONTRIBUTING.md` before changing code.
Respect the user's scope and existing authorization for branch changes,
commits, and pushes.

Locate the Pathway project directory first; it contains `python/pathway/`,
`src/`, and `integration_tests/`. Run Python and Rust test commands there.
The public repository does not include the private Jenkins infrastructure.
In an IoT-Pathway checkout, Pathway is under `public/pathway/` and
`.jenkins/integration_tests/` is two levels above it. Check the project root
and its nearby parent directories for that infrastructure. Use files that
actually exist; if they are absent, build a local Compose environment as
described below. Missing private infrastructure alone is not a blocker.

## Step 0 — Get the scope

Use the scope already given in the request or conversation. If it is missing
or too ambiguous to guide the investigation, ask the user in free text:

> "What part of the codebase should I hunt for bugs in?"

Do not proceed until you have a clear scope description.

## Step 1 — Environment check (once per run)

Before searching for bugs:

1. Check whether Docker containers needed for this scope are already up and healthy. If they are, leave them alone — do not restart anything that already works. Reuse them only when doing so will not modify another contributor's test state.
2. If the scope requires integration tests against an external system and suitable containers are not running, prepare and start the **minimal** Compose environment using the available-infrastructure or standalone path below. Include only the services and dependencies this scope needs.
3. Confirm the existing tests relevant to this scope pass against this environment before hunting for new bugs. Diagnose baseline failures first: fix environment setup when that is the cause; treat a confirmed in-scope product defect as a finding. Report unrelated failures separately rather than broadening the scope.

Use the checkout's documented build and authentication flows. If credentials
or human authentication are required, explain the missing step and continue
independent analysis while waiting. Do not invent credentials or print secrets.

### When Jenkins infrastructure is available

Read the discovered `.jenkins/integration_tests/readme.md`, driver script,
and `docker-compose-integration.yml`. Reuse their service definitions,
versions, healthchecks, and initialization steps for the selected tests.
Resolve paths relative to those files and run driver commands from their
actual checkout root. Do not assume these private files exist in every clone.

### Standalone public checkout

When no nearby Jenkins configuration exists, create the environment yourself:

1. Read the selected integration tests, fixtures, connection settings, and
   available project documentation to identify the required services,
   supported versions, ports, schemas, and initialization steps. Consult the
   external system's official documentation for missing setup details.
2. Write a minimal local Compose file with pinned service image versions.
   Add a Dockerfile when custom initialization or a test-runner image is
   needed, and build those images with `docker compose build`. Use real
   services rather than mocks. Configure test endpoints using existing
   environment/configuration hooks where possible.
3. Start the selected services with `docker compose up -d`. Wait for meaningful
   healthchecks and any init jobs to complete before testing. Include required
   setup such as users, databases, replica sets, extensions, or broker topics;
   an open TCP port alone does not prove readiness.
4. Run the selected tests against these services using the public checkout's
   documented Pathway build and test environment. Rebuild custom images when
   their source changes. Record service versions, setup, and commands so the
   environment can be reproduced. Describe differences from known CI settings
   without claiming exact Jenkins parity.

For either path, use an isolated Compose project and the same project name
for build, startup, test execution, and teardown. Clean up only its own
containers and volumes. Keep temporary Compose files, Dockerfiles, and local
endpoint adjustments out of the delivered fixes unless a reusable test
environment is explicitly part of the task. Report an environment blocker
only if a required dependency or capability cannot actually be provided.

## Scope includes the Rust engine

When the user's scope includes engine-level behavior, inspect `src/` as well
as `python/` and trace their interaction. Do not assume that complex code is
necessarily defective. Write Rust unit or integration tests where appropriate
and apply the same hypothesis, failing-test, fix, and passing-test loop.
Run the relevant Rust tests and required formatting/lint checks documented
by the project, including `cargo clippy --all-targets` where required. If an
applicable instruction restricts engine edits, resolve that restriction using
the user's existing authorization; ask only if the necessary permission is
still missing. This skill does not override project instructions by itself.

## What counts as a bug

1. **Documented-behavior violation** — some input/parameter combination makes the framework behave differently from what the docs/docstrings/type signatures promise.
2. **Crash on valid input** — a well-formed input causes the system to crash or exit abnormally instead of completing or returning a controlled error. Pay special attention to edge cases and high load/large data volumes.
3. **Missing guardrails** — invalid input is silently accepted and produces a confusing downstream error instead of a clear, immediate validation error. Example: writing a table to a DB sink whose schema doesn't match the Pathway table schema — the first write is doomed to fail, but the user gets no upfront signal.

Establish the expected behavior from documentation, contracts, and surrounding
code before classifying a finding. An unsupported feature or a preferred API
design alone is not a confirmed bug.

## How to look for bugs

Don't limit yourself to a fixed checklist. Always include, but go well beyond:

- Edge cases (empty input, boundary values, type coercion)
- Large data volumes / high load
- Persistence and recovery (restart, replay, at-least-once semantics)
- For connectors to external systems: read that system's own documentation and look for reserved words, limits, or behaviors Pathway doesn't account for
- **Static analysis of the implementation**: read the actual source code of what you're testing and reason about it directly — don't only black-box fuzz from the public API. Spot suspicious code by inspection (e.g. unhandled branch, off-by-one, missing retract(), unbounded state) and turn that suspicion into a hypothesis to test.
- Race conditions, concurrency, ordering guarantees across workers

Generate genuinely varied hypotheses across these categories before considering the scope exhausted — don't camp on one category just because it found something.

## Loop — repeat per bug

1. **Hypothesize and write a test.** Decide whether a unit test or integration test is appropriate (integration test if it concerns an external system — DB, queue, cloud storage, etc.). Place the test in the existing test file/location where a normal test like it would live — it must read as an ordinary, deliberately-written test. Test name, docstring, and comments must describe the **correct/desired behavior**, never "current broken behavior" and never any indication it was found via automated bug hunting.
2. **Confirm it fails.** Run the test, confirm it reproduces the problem against the real environment (real Docker service for integration tests, not a mock). Report on screen: the problem found and the name of the test added.
3. **Fix it.** Minimal, backward-compatible fix. Check for the same flaw elsewhere and fix occurrences within the authorized scope. Report out-of-scope occurrences separately. Report what was changed.
   - **Tradeoff exception:** resolve routine implementation choices using the request and existing contracts. If correctness requires a product decision the user has not settled, present the options and measured trade-offs where available. Continue independent work while waiting; once answered, apply the choice and resume the loop.
4. **Confirm the fix.** Re-run the test that failed in step 2, confirm it now passes. Run the required project checks for the changes. For a flaky-test finding, use the `bug-fix` skill's reproduction and verification procedure, including its scoped green streak; retain the environment setup selected above when private CI infrastructure is unavailable.
5. **Commit when authorized.** Keep one logical fix per commit, with a short summary and a body naming the regression test and root cause. Follow the user's instructions and project rules; invoking this skill alone does not override a no-commit rule or authorize a push. If commits are not authorized, retain the changes locally and record the affected files instead.
6. **Document and continue.** Append an entry to the run's report file (see below), then move on to the next hypothesis.

Periodically, after related fixes and before concluding the investigation, run
the relevant suite within the user's stated scope to check for regressions.
Match the project's current test options and parallelism; do not hard-code a
worker count or broaden the hunt to unrelated suites. Remove temporary
instrumentation, local endpoint changes, and other investigation scaffolding
before delivering the fixes.

## Stopping criteria

Keep working autonomously — this can and should take a long time. Before stopping, deliberately reason (use extended thinking) about whether the scope is actually exhausted; don't stop after one quiet stretch.

For a normally completed investigation, **both** must hold:

- You've tried a genuinely diverse spread of hypotheses (different categories: edge cases, load, persistence, guardrails, external-doc mismatches, static-analysis-driven hypotheses) with no new confirmed bug in roughly the last 6–8 attempts, AND
- Source review and test evidence leave no unresolved plausible hypothesis
  from the bug classes above within the examined scope.

Honor an explicit time limit, stop request, or resource constraint. If an
external blocker prevents further useful progress, report it and distinguish
blocked checks from completed ones. On completion or interruption, summarize
the evidence, hypotheses tried and ruled out, remaining uncertainties, and
untested areas. A quiet streak is a stopping heuristic, not proof of correctness.

If, while running, real-world bug severity becomes a useful tiebreaker for what to try next, prioritize bugs more likely to bite real production users — but this is a soft preference, not a hard rule.

## Report artifact

Maintain a single report file for the run, not committed to git:
`bug_bounty_report_<scope-slug>_<date>.md`, created at the Git checkout root.
Exclude that specific file using the checkout's local Git exclude file
(`git rev-parse --git-path info/exclude`); preserve existing exclusions and do
not edit the shared `.gitignore` just to hide the report.

For each bug found, append:

- Hypothesis / reasoning that led to it
- Test name and what it checked
- Confirmation it failed pre-fix
- The root cause and fix (commit reference if committed, otherwise file paths)
- Confirmation it passed post-fix

Also maintain in the same file:

- A running list of hypotheses tried and ruled out (no bug found), tagged by category
- A list of any tradeoffs surfaced to the user mid-run and how they were resolved

End the file with the final evidence and coverage summary when the run concludes.
