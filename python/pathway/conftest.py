# Copyright © 2026 Pathway

from __future__ import annotations

import os
from collections.abc import Generator

import pytest
import yaml
from click.testing import CliRunner

from pathway import cli
from pathway.internals import config, parse_graph
from pathway.tests.utils import (
    AIRBYTE_FAKER_CONNECTION_REL_PATH,
    SerializationTestHelper,
    make_port_fixture,
    only_with_license_key,
)


@pytest.fixture(autouse=True)
def parse_graph_teardown() -> Generator[None, None, None]:
    yield
    parse_graph.G.clear()


@pytest.fixture(autouse=True)
def environment_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KAFKA_USERNAME", "pathway")
    monkeypatch.setenv("KAFKA_PASSWORD", "Pallas'sCat")
    monkeypatch.setenv("BEARER_TOKEN", "42")
    monkeypatch.setenv("MINIO_S3_ACCESS_KEY", "Otocolobus")
    monkeypatch.setenv("MINIO_S3_SECRET_ACCESS_KEY", "manul")
    monkeypatch.setenv("S3_ACCESS_KEY", "Otocolobus")
    monkeypatch.setenv("S3_SECRET_ACCESS_KEY", "manul")
    monkeypatch.setenv("DO_S3_ACCESS_KEY", "Otocolobus")
    monkeypatch.setenv("DO_S3_SECRET_ACCESS_KEY", "manul")
    monkeypatch.setenv("WASABI_S3_ACCESS_KEY", "Otocolobus")
    monkeypatch.setenv("WASABI_S3_SECRET_ACCESS_KEY", "manul")
    monkeypatch.setenv("OVH_S3_ACCESS_KEY", "Otocolobus")
    monkeypatch.setenv("OVH_S3_SECRET_ACCESS_KEY", "manul")
    monkeypatch.setenv("SLACK_CHANNEL_ID", "Otocolobus")
    monkeypatch.setenv("SLACK_TOKEN", "manul")
    monkeypatch.setenv("TIKTOKEN_CACHE_DIR", "")
    monkeypatch.delenv("PATHWAY_MONITORING_SERVER", raising=False)
    monkeypatch.setenv("OPENAI_API_KEY", "manul")


@pytest.fixture(autouse=True)
def local_pathway_config(environment_variables):
    with config.local_pathway_config() as cfg:
        yield cfg


@pytest.fixture
@only_with_license_key
def requires_license() -> None:
    """Require a configured license key for a test or doctest."""


@pytest.fixture
def skip_without_license() -> None:
    """Skip a test or doctest when licensed features cannot be exercised."""
    if not config.get_pathway_config().license_key:
        pytest.skip("requires a Pathway license key")


environment_stash_key = pytest.StashKey[dict[str, str]]()


@pytest.hookimpl(tryfirst=True)
def pytest_runtest_setup(item: pytest.Item) -> None:
    item.stash[environment_stash_key] = os.environ.copy()


@pytest.hookimpl(trylast=True)
def pytest_runtest_teardown(item: pytest.Item) -> None:
    saved_env = item.stash[environment_stash_key]
    new_env = os.environ.copy()

    if new_env != saved_env:
        os.environ.update(saved_env)
        for key in new_env.keys() - saved_env.keys():
            del os.environ[key]

    if list(item.iter_markers("environment_changes")):
        return

    # OpenMP runtimes loaded lazily inside a test (e.g. by faiss or scikit-learn
    # on their first parallel call) set KMP_* variables process-wide. That is
    # runtime-library initialization noise, not the test misusing the
    # environment, so those keys are exempt from the equality check.
    def without_openmp_keys(env: dict[str, str]) -> dict[str, str]:
        return {k: v for k, v in env.items() if not k.startswith("KMP_")}

    assert without_openmp_keys(saved_env) == without_openmp_keys(
        new_env
    ), "environment changed during the test run"


# FIXME: if you plan to use more than 16 pathway processes, increase the block size
port = make_port_fixture(block_size=16)


@pytest.fixture
def tmp_path_with_airbyte_config(tmp_path):
    start_dir = os.getcwd()
    try:
        os.chdir(tmp_path)
        runner = CliRunner()
        result = runner.invoke(
            cli.create_source,
            [
                "faker",
                "--image",
                "airbyte/source-faker:6.2.10",
            ],
        )
        assert result.exit_code == 0
    finally:
        os.chdir(start_dir)

    with open(tmp_path / AIRBYTE_FAKER_CONNECTION_REL_PATH, "r") as f:
        config = yaml.safe_load(f)

    # https://docs.airbyte.com/integrations/sources/faker#reference
    config["source"]["config"]["records_per_slice"] = 500
    config["source"]["config"]["records_per_sync"] = 500
    config["source"]["config"]["count"] = 500
    config["source"]["config"]["always_updated"] = False
    with open(tmp_path / AIRBYTE_FAKER_CONNECTION_REL_PATH, "w") as f:
        yaml.dump(config, f)

    return tmp_path


@pytest.fixture
def serialization_tester():
    return SerializationTestHelper()
