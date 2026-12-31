# Integration Tests / light nightly

The workflow runs daily at 03:43 UTC on the default branch. To check an open PR,
choose **Actions → Integration Tests / light nightly → Run workflow**, keep the
default branch selected and enter the PR number. Review the PR before dispatching.
You can also use the GitHub CLI.

```bash
gh workflow run light-nightly-checks.yml -R pathwaycom/pathway -f pr=123
```

The build records the tested SHA in the run summary and packages one wheel
and the matching tests. Four parallel jobs use the workflow branch's Docker
configuration. Each suite that runs uploads its own JUnit report. Dispatch
again to test a newer commit.

| Suite | Coverage |
| --- | --- |
| Monitoring | Local dashboard, license checks and OTLP collectors. Without a key, only the dashboard and the missing-license check run. |
| Stdlib | The full memory test and the Qdrant tests on an internal Docker network. The existing Qdrant tests are marked `xfail`. |
| Iceberg | A REST catalog with PostgreSQL for metadata. The suite requires a key. Local cases use no AWS credentials or S3 cleanup. |
| Airbyte | File and GitHub connectors with access to PyPI and GitHub. The GitHub tests use a dummy token. No Cloud Run jobs are created. |

Only monitoring and Iceberg receive `PATHWAY_LICENSE_KEY`, and only on scheduled
runs and PRs from the same repository. Fork PRs run without secrets. The workflow
reports the Iceberg skip in the run summary when the key is unavailable.
The `--integration-light` flag skips the AWS Glue and Cloud Run cases.
Regular pytest runs still include them.

## Run locally

Put a single Linux x86-64 wheel compatible with Python 3.11 in `dist/`.
For Iceberg and full monitoring coverage, export `PATHWAY_LICENSE_KEY`.
Run from the repository root and replace `stdlib` with `monitoring`, `iceberg`
or `airbyte` to select another suite.

```bash
export COMPOSE_FILE=.github/ci/light-nightly/compose.yml
mkdir -p test-results
docker compose run --rm --build stdlib
docker compose down --volumes --remove-orphans
```
