---
name: pathway-connector
description: >-
  Implement, extend, test, benchmark, or document Pathway input and output
  connectors for databases, queues, storage systems, and other data sources
  or sinks. Use for connector engineering tasks, including adding read/write
  support for an external system. Do not activate merely to port, install,
  or edit this skill.
---

# Pathway Connector Implementation Skill

A complete, ordered workflow for implementing, testing, benchmarking, and shipping a
Pathway connector (input, output, or both) against an external data source.

## Discovery and working directory

The canonical skill lives in `.agents/skills/pathway-connector/` in the
Pathway project. `.claude/skills` links to `.agents/skills`, sharing the same
files between Codex and Claude Code. Invoke it as `$pathway-connector` in
Codex or `/pathway-connector` in Claude Code; matching engineering requests
also apply.

Read applicable project instructions and `CONTRIBUTING.md`. Resolve code and
test paths below from the Pathway project directory, which contains
`python/pathway/`, `src/`, and `integration_tests/`. In IoT-Pathway this is
`public/pathway/`; in the public Pathway repository it is the checkout root.
Follow the requested scope: an extension, test fix, documentation change, or
benchmark does not require rebuilding an entire connector. Apply the steps
and checklist items relevant to the task. Commit and push only as authorized.

---

## Step 0 — Gather Requirements Before Touching Any Code

Use requirements already stated in the request and conversation. For new
connector behavior, establish:

1. **Target system**: What database, queue, or storage system are we connecting to?
   (e.g. "Apache Pulsar", "ClickHouse", "Redis Streams")
2. **Connector type(s)**: Input connector, output connector, or both?
3. **Multithreading**: Does the target system's client support parallel reads/writes across
   multiple workers? (If unsure, say so — you will investigate in Step 1.)

Ask about missing product requirements that affect the implementation.
Investigate client concurrency support yourself during Step 1 rather than
requiring the user to know it.

---

## Step 1 — Research Phase

### 1a. Study Existing Connectors

Before writing a single line, read existing connector implementations to understand the
expected patterns. Look at:

- `src/connectors/` — Rust connector implementations
- `python/pathway/io/` — Python-side connector wrappers
- `src/persistence/` — Persistence / seek mechanics

Pick 2–3 connectors that are most similar to the target system (e.g. if adding a
Kafka-like queue, read the Kafka and Redpanda connectors). Identify:
- How `read()` / `write()` are structured in Rust
- How `DataStorage` and `DataFormat` are constructed
- How `seek` is implemented (input only)
- Whether `send_all_threads()` returns `True` or `False` (output only)
- Where helpers live (`src/connectors/data_storage/`) and which ones are reusable

### 1b. Research the Target System's Rust Ecosystem

Prefer **production-ready Rust crates** over Python bindings. Check crates.io for:
- Official or widely-adopted async client crates
- Stability signals: version ≥ 1.0, recent maintenance, download count
- Async support (tokio-compatible preferred)

If no suitable Rust crate exists, document the reason and fall back to a Python
`ConnectorSubject` approach — but note this is a last resort.

### 1c. Resolve Ambiguities From Codebase, Not From Guesses

If you encounter uncertainty during implementation (e.g. how to handle a type, where
a helper belongs, error variant naming), **look at existing connectors first** and
mirror their pattern. Do not invent structure.

---

## Step 2 — Implementation

### File Layout

Follow the current structure of similar connectors:
- Rust storage implementation: `src/connectors/data_storage/<source_name>.rs`
- Register in the relevant connector modules and `src/python_api.rs`
- Python wrapper: `python/pathway/io/<source_name>/__init__.py`
- Shared helpers: `src/connectors/data_storage/` (reuse existing code)

### Input Connector (Rust)

Implement the reader trait. Required:
- `read()` — main data ingestion loop (cold-start snapshot + streaming if applicable)
- `seek()` — restore position from persisted offset for at-least-once delivery
- `storage_type()` — return the connector's string identifier

If the source has two distinct read modes (e.g. snapshot via SELECT, streaming via CDC /
WAL), implement both and clearly separate them. Annotate which mode is active.

For error handling: define a **dedicated error enum** for this connector in its own file.
Do **not** add variants to the global error enum. Expose a single `#[error(transparent)]`
variant in `ReadError`:

```rust
#[error(transparent)]
MyConnector(#[from] MyConnectorError),
```

### Output Connector (Rust)

Implement the writer trait. Required:
- `write()` — batch write logic
- `send_all_threads()` — return `true` if the connector supports parallel writes, `false` otherwise

Snapshot mode: do **not** write `time` or `diff` columns. Mirror Pathway collection
semantics — deletions from the Pathway collection must produce deletions in the target.

### Python Wrapper

Follow the pattern in `python/pathway/io/`:

```python
@check_arg_types
@trace_user_frame
def read(...) -> pw.Table:
    # construct DataStorage, DataFormat, DataSourceOptions
    # return table_from_datasource(...)

@check_arg_types
@trace_user_frame
def write(table, ...) -> None:
    # construct DataStorage, DataFormat
    # call table.to(GenericDataSink(...))
```

- If the connector requires a license scope, check it at the top of
  `read()` / `write()` in Python and where it is constructed in
  `python_api.rs`, following the current licensing conventions.
- Docstring: document **observable user-facing behaviour only** — no implementation details.
  If the connector creates indexes or structures in the target system, document that.

---

## Step 3 — Tests

### Choosing Test Type

| Situation | Test type |
|---|---|
| Target system runs entirely in-process (SQLite, DuckDB, files) | Unit tests — preferred |
| Target system requires a running server (Postgres, Kafka, Redis…) | Integration tests against real Docker image |

Prefer unit tests for in-process behavior; validate external-system behavior
against the real service. Read current workflows for when each suite runs.

### Integration Test Setup

1. Find the relevant suite under `integration_tests/` and follow its fixtures
   and test layout. Database tests commonly live in `db_connectors/`; queues
   and other systems may have their own suite.
2. Look for `.jenkins/integration_tests/` at the checkout root and in nearby
   parent directories (two levels above the Pathway project in IoT-Pathway).
   If present, read its `readme.md`, driver, and
   `docker-compose-integration.yml`; reuse the required service definitions
   and initialization, and follow the documented test invocation.
3. If those private files are absent, create a minimal local Compose file
   using the tests, fixtures, and the service's official documentation.
   Pin service image versions; add Dockerfiles and run `docker compose build`
   when custom images are needed, then start the required services with
   `docker compose up -d`. Install the checkout's documented test environment
   and run the selected pytest node IDs against these services. Missing
   Jenkins files alone must not prevent integration testing.
4. In either case, start only the relevant services and their dependencies.
   Wait for healthchecks and initialization jobs to complete before testing.
   Use an isolated Compose project consistently for startup and teardown;
   leave other contributors' containers and volumes alone.
5. Prefer existing configuration hooks for local endpoints. Revert temporary
   port/configuration edits and remove investigation scaffolding before
   delivery. Record the environment and commands actually used; do not claim
   Jenkins parity for a standalone setup.

**Test dependencies:** keep test-only packages out of runtime dependencies.
Use the existing test dependency convention: the integration-test Dockerfile
when Jenkins infrastructure owns that environment, or the public checkout's
test extras/dependency groups or a local test-runner requirements file.
Do not introduce a dependency on private files into the public checkout.

Run the new tests and relevant regressions with the project's documented
parallelism and options. Select the relevant file or node IDs; run a broader
suite when the change warrants it. For example, from the Pathway directory:

```bash
pytest integration_tests/db_connectors/test_<source_name>.py -n 24
```

### Test Coverage Required

Write tests for all of the following that apply:

**1. Basic scenarios and edge cases**
- Happy path: write data, read it back
- Empty source / empty batch
- Large batch (see Step 4 for the threshold)
- Connection failure handling

**2. Persistence / seek behaviour** (input connector only, if seek is implemented)
- Write data → checkpoint → restart → verify no rows are lost or duplicated
- Verify at-least-once semantics

**3. Roundtrip / parsing tests** (only if both input and output connectors exist)
- File suffix: `_parsing.py`
- For every supported Pathway data type: write via output connector, read back via input
  connector, assert the row is byte-for-byte identical
- If a Pathway type maps to a non-native target type, document the mapping in a table
  in both the test file and the RST doc, and add explicit tests for each mapped type

**4. Large-volume test**
- Generate ~1 GB of representative data
- Verify completion without errors and record elapsed time on the test machine
- Verify no memory or connection limit is hit

---

## Step 4 — Benchmarks

Locate the existing `pathway-benchmarks` checkout and its `connectors/`
directory; do not assume it is a sibling of the current working directory.
Reuse the target system's harness or add a subdirectory for it when needed.
Run benchmarks when connector performance is part of the requested work.

### Input Connector Benchmarks

Run two benchmark types:

**A. Cold-start throughput** (rows/sec at 1, 2, 4, 8 workers)
- Use `null` sink (or file sink if you want to verify correctness and check for backlog growth)
- Measure rows ingested per second for each worker count

**B. Streaming throughput** (rows/sec, single worker count sufficient)
- If cold-start and streaming use different mechanisms (e.g. SELECT vs CDC/WAL),
  benchmark them separately and label clearly

**Scalability requirement** (multithreaded connectors only):
Investigate throughput as worker count doubles (1→2→4→8). If it does not
increase, identify the limiting resource: connector serialization, source
partitioning, client limits, or saturation of the target system. Fix connector
parallelism defects and report measured external limits; a throughput plateau
alone does not establish a bug.

### Output Connector Benchmarks

Run one benchmark type:

**Write throughput** (rows/sec at 1, 2, 4, 8 workers)
- Use filesystem source: create enough files that they distribute fairly across workers
  (at least 4× the max worker count — i.e. ≥32 files for an 8-worker run)
- If `send_all_threads()` returns `true`, measure scaling and investigate limits

**Scalability analysis**: apply the same investigation as for input connectors.

### Benchmark Report

Produce a Markdown report in the connector's benchmark directory with:
- Table of results (workers × throughput for each benchmark type)
- Whether the connector is single-threaded or multithreaded
- Notes on any observed bottlenecks

---

## Step 5 — Pre-Ship Checklist

Go through every item. Do not mark an item done until you have verified it in the code.

- [ ] **License scope**, if required, checked in Python and in `python_api.rs`
- [ ] **Docstring** on `read()` and/or `write()`: observable behaviour only, no internals.
      Documents any indexes/structures created in the target system.
- [ ] **Type mapping table**: if any Pathway type serialises to a non-native target type,
      there is a table in the RST doc and tests for each mapping.
- [ ] **Connectors overview**: add a link in
      `docs/2.developers/4.user-guide/20.connect/30.connectors-overview.md`
      when adding a connector.
- [ ] **RST doc**, when the website checkout is available: follow the numbered
      `.rst` files in its `pathway-api-docgen/sphinx-overrides/7.pathway-io/`
      directory for connector-level content (auth setup, type tables, concepts).
      Function-specific content stays in Python docstrings only. No duplication.
      If the website is absent, document the public API in this checkout and
      report any website follow-up without creating private directory paths.
- [ ] **CHANGELOG.md**: add one concise entry. No internal details. Example:
      `Added ClickHouse input and output connectors.`
- [ ] **connectors.json**, when the website checkout is available: update its
      `server/data/connectors.json` for a new connector; otherwise report the
      registry follow-up.
- [ ] **Snapshot mode** (output only): `time` and `diff` are not written to the target.
      Deletions from the Pathway collection produce deletions in the target.
- [ ] **Large-volume test** passes (Step 3 item 4): no limit errors; elapsed time recorded
- [ ] **All required project checks pass** in their documented order. Typical checks:
  ```bash
  black .
  isort --check .
  flake8 python integration_tests
  mypy python integration_tests
  cargo fmt
  cargo clippy --all-targets   # zero warnings
  ```

---

## Reference: Key Files

| Purpose | Path |
|---|---|
| Rust connector implementations | `src/connectors/data_storage/` |
| Shared Rust helpers | `src/connectors/data_storage/` |
| Python API bindings | `src/python_api.rs` |
| Python connector wrappers | `python/pathway/io/` |
| Integration tests | `integration_tests/` (choose the relevant suite) |
| Benchmark directory | `connectors/` in the benchmarks checkout |
| Connectors overview doc | `docs/2.developers/4.user-guide/20.connect/30.connectors-overview.md` |
| RST overrides, if website present | `pathway-api-docgen/sphinx-overrides/7.pathway-io/` in the website checkout |
| Connectors registry, if website present | `server/data/connectors.json` in the website checkout |
| Integration environment | See Integration Test Setup for Jenkins discovery or standalone Compose |
