# Contributing to the Pathway Live Data Framework

Welcome! This guide is intended to help developers that are new to the community
to make contributions to the Pathway Live Data Framework project. Please be sure to also read our [code of conduct](CODE_OF_CONDUCT.md). We work hard to make this a welcoming community for all, and we're excited to have you on board!

## The basics

* Use the [Issue Tracker](https://github.com/pathwaycom/pathway/issues) to
  report bugs, crashes, performance issues, etc... Please include as much detail
  as possible.
* [Discord](https://discord.com/invite/pathway) is our main gathering place - jump in and ask us anything!
* [Our forum](https://discord.com/channels/1042405378304004156/1044276516290314381) is a great
  venue to ask questions, start a design discussion, or post an RFC.

## What helps us most: your ideas and your experience

Recent progress in AI tooling has made writing code dramatically cheaper. It has
not made *reviewing* code cheaper. Reading an unfamiliar change, understanding
how it interacts with the rest of the system, and taking responsibility for it
still costs a human reviewer the same attention it always did. Good code has, if
anything, become more valuable rather than less - but the scarce resources have
shifted, and today the two scarcest things in this project are review capacity
and a clear sense of which problem is worth solving next.

You can help most with the second one. **Opening an issue is the single most
valuable contribution you can make**, and it is the way we prefer to hear from
you. We would love to know:

* how you use Pathway Live Data Framework in your own project, and what your setup looks like;
* which features are missing, or which ones don't quite fit your use case;
* where you ran into friction, confusion, or a workaround you weren't happy with;
* bugs you hit, with as much detail as you can share;
* usage patterns that recur for you and might deserve first-class support;
* anything else about the implementation that you think we should know.

Once a problem is well described, implementing it on our side is usually fast: we
work with the latest frontier models on a codebase we know from the inside, and
we can iterate quickly. What we cannot generate on our own is your perspective -
the context of a real project using Pathway Live Data Framework in a way we haven't anticipated. That
is exactly the part we're asking you for.

## Contributing code

We are eager to build the Pathway Live Data Framework together with the community
and are excited to have you here!

Please send us a pull request if **either** of the following is true:

* **The change is small and self-contained** - a bug fix, a small correction, a
  docs improvement: something a reviewer can read end to end in one short sitting.
  Changes like these are easy for us to accept and usually land quickly.
* **You have explicit approval from a maintainer** to work on it. The way
  to get it is to file an issue or ask us on Discord and tell us what you'd like
  to build. You'll get design advice up front and a much faster review afterwards.

For anything larger, please start with an issue rather than with code. **If a
substantial pull request arrives without prior maintainer approval, we reserve the
right to close it without a detailed review** - not out of any ill will, but because
reconstructing the context around a large external change and validating it can take
more effort than solving the same problem from scratch with full knowledge of the
codebase. We'd very much like to avoid that outcome for work you've already put
effort into, which is exactly why we ask you to check with us first.

### Why we ask for this

We'd rather explain the reasoning than simply state the rule.

When a substantial change arrives from outside, the context that makes review fast
is missing. We don't know which tools and models were involved, what they were
asked to do, how the author evaluated the output, or how the change was reconciled
with the rest of the system. Reconstructing all of that from the diff alone
regularly takes longer than implementing the same feature ourselves would have.

This is not a judgment of AI-assisted work - we use these tools every day, and
we're glad you do too. It simply reflects where the bottleneck now sits, and we
think it's fairer to say so openly than to leave good-faith pull requests waiting
in a queue.

### Sharing how you worked

**Every substantial pull request should come with a short account of how it came
about** - what you were aiming for, how you satisfied yourself that it is correct,
and which parts you would most like a reviewer to scrutinize. This applies whatever
tools were or weren't involved: we won't ask anyone to prove anything about how a
change was produced, we just need the context a diff cannot carry on its own.

If you worked with AI tooling, sharing the session is often the easiest way to do
this. Most agents can export a transcript (`/export` in Claude Code, `/chat share`
in Gemini CLI, shared transcripts in Cursor, or the session file the tool keeps on
disk), and the prompts alone are already useful. Do read a transcript before
publishing it - they pick up environment variables, file contents and pasted
credentials, automatic redaction is best-effort at most, and a model may echo a
secret back in its own reply. If in doubt, a few honest sentences beat a leaked key.

For a **small fix** none of this matters much: send it without a word of context and
it will still be reviewed. For a **substantial contribution** it is a requirement -
a large pull request that arrives with no account of how it was made is unlikely to
be reviewed, and will usually be closed. This is not meant to diminish the effort
behind it. The cost of producing a change and the cost of understanding one have
simply drifted a long way apart, and without any context that whole gap lands on a
maintainer.

## Coding agents and skills

The repository comes with instructions for coding agents in [`AGENTS.md`](AGENTS.md)
and with **skills** for common tasks in [`.agents/skills/`](.agents/skills/), such as
adding or extending a connector or investigating a failing or flaky test. Each skill
is a `SKILL.md` file that says when it applies and describes how we do that task:
which files to touch, which tests and checks to run, and what a finished change
looks like.

Before you start, look through the skills and check whether one already covers what
you want to do. If it does, please use it rather than your own approach: a change
made along the same path as the maintainers' is easier to review and much more
likely to be accepted. In Claude Code a skill is invoked as `/<name>`, in Codex as
`$<name>`, and most agents also load a matching skill on their own.

## Running the PR Python tests

The **Python tests** workflow runs on pull requests to `main`, pushes to `main`,
and manual dispatch. Updating a PR starts one workflow run. New commits to that
PR cancel its previous run; a failure on one Python version does not cancel the
other version.

No license secret is required for public PRs. Tests that require licensed
features use `only_with_license_key`; doctests request the `requires_license`
fixture. Without a configured key (including an empty Actions secret), these
cases are reported as `xfail`. When `PATHWAY_LICENSE_KEY` is available, they run
normally against the real implementation. No license checks are mocked.

The workflow builds one ABI3 wheel from the checked-out commit using Python 3.10,
then installs that wheel with `tests-core` on **Python 3.10 and 3.15**, the minimum
and maximum supported versions. Each version runs all core package tests and
module doctests, excluding `pathway.xpacks`, in two modes:

* `PATHWAY_THREADS=1 PATHWAY_RUNTIME_TYPECHECKING=1`
* `PATHWAY_THREADS=4 PATHWAY_RUNTIME_TYPECHECKING=0`

Both are full test runs, with six pytest workers and a 900-second per-test
timeout. Runtime typechecking adds checks of computed values during execution.
The four-thread run also executes if the typechecking run fails. Optional
ML/document dependencies are covered by the separate full package workflows.

To reproduce a matrix entry locally on Linux, install the native Rust build
prerequisites (including Clang/LLVM and PostgreSQL development libraries), then
build the wheel:

```bash
uv venv --python 3.10 .buildenv
uv pip install --python .buildenv/bin/python 'maturin>=1.4,<2'
.buildenv/bin/maturin build --locked --profile dev --compatibility linux \
  --interpreter .buildenv/bin/python --out dist
```

Install and verify it with the selected interpreter (`3.10` or `3.15`):
Optionally set `PATHWAY_LICENSE_KEY` to include the licensed cases.

```bash
TEST_PYTHON=3.15
uv python install "$TEST_PYTHON" 3.10
uv venv --seed --python "$TEST_PYTHON" .testenv
source .testenv/bin/activate
export PATHWAY_AIRBYTE_PYTHON=$(uv python find 3.10)
WHEEL=(dist/pathway-*.whl)
uv pip install "${WHEEL[0]}[tests-core]"
PACKAGE_DIR=$(python -c 'import pathway; print(next(iter(pathway.__path__)))')
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
export PYTEST_ADDOPTS='--dist worksteal -n 6 --timeout=900'
PATHWAY_THREADS=1 PATHWAY_RUNTIME_TYPECHECKING=1 \
python -m pytest -v --confcutdir .testenv --doctest-modules \
  "$PACKAGE_DIR" --ignore "$PACKAGE_DIR/xpacks" \
  --junitxml=test-results/pytest-typechecking.xml
PATHWAY_THREADS=4 PATHWAY_RUNTIME_TYPECHECKING=0 \
python -m pytest -v --confcutdir .testenv --doctest-modules \
  "$PACKAGE_DIR" --ignore "$PACKAGE_DIR/xpacks" \
  --junitxml=test-results/pytest-four-threads.xml
```

The first CI build can take considerably longer than later runs, which reuse
the Cargo cache. The wheel is available as the `pathway-core-wheel` artifact.
Each test job uploads its JUnit report as `pytest-core-python-3.10` or
`pytest-core-python-3.15`, including when pytest fails. Each artifact contains
separate `pytest-typechecking.xml` and `pytest-four-threads.xml` reports for the
two modes that ran. Artifacts are retained for seven days.

## How pull requests are handled

We use a standard GitHub fork + pull request model for merging and reviewing
changes. New pull requests should be made against the main upstream branch.
After a pull request is opened it will be reviewed, and merged after
passing continuous integration tests and being accepted by a project or
sub-system maintainer.

We maintain a [Changelog](https://github.com/pathwaycom/pathway/blob/main/CHANGELOG.md) where all notable changes to this project are documented. The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

We ask that developers sign our [contributor license
agreement](https://cla-assistant.io/pathwaycom/pathway). The
process of signing the CLA is automated, and you'll be prompted with instructions
the first time you submit a pull request to the project.
