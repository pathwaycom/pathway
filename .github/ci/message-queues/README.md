# Integration Tests / message queues

This suite runs daily at 03:17 UTC on the default branch. To test an open PR,
including one from a fork, choose **Actions → Integration Tests / message queues
→ Run workflow**, leave the default branch selected, and enter the PR number.
Review the PR before dispatching it. The build compiles its head commit and
packages the matching tests. The Compose stack comes from the workflow branch.

You can also start a run with the GitHub CLI.

```bash
gh workflow run message-queue-tests.yml -R pathwaycom/pathway -f pr=123
```

The run summary shows the tested SHA. The JUnit report is available as
`message-queue-results`. Dispatch again to test a later push.

## Coverage

Pytest collects the entire `integration_tests/kafka` directory.

- Every run starts Kafka, Schema Registry, NATS, JetStream and two Mosquitto
  brokers on an internal Docker network.
- Scheduled runs and PRs from branches in the same repository can use the
  `PATHWAY_LICENSE_KEY` Actions secret. With a key, Compose starts two Pulsar
  brokers, RabbitMQ Streams and two Kinesalite emulators. The test container
  also gets network access for license validation.
- Fork PRs run without the key. The module-level `requires_license` fixture
  skips those broker tests when the key is missing or empty. An invalid or
  insufficient key still fails the tests.
- Only S3 backfilling needs AWS credentials. GitHub Actions supplies none.

## Local run

Place a single Linux x86-64 Pathway wheel compatible with Python 3.11 in
`dist/`. To include the licensed tests, export `PATHWAY_LICENSE_KEY` before
running these commands from the repository root.

```bash
export COMPOSE_FILE=.github/ci/message-queues/compose.yml
if [[ -n "${PATHWAY_LICENSE_KEY:-}" ]]; then
  export COMPOSE_FILE="$COMPOSE_FILE:.github/ci/message-queues/compose.licensed.yml"
fi
mkdir -p test-results
docker compose run --rm --build tests
docker compose down --volumes
```
