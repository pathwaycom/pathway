import os
import pathlib
import re
import subprocess
import time

import pytest
import requests

import pathway as pw
from pathway.internals import api
from pathway.internals.config import local_pathway_config
from pathway.tests.utils import run_all


def test_detailed_monitoring_insufficient_license(tmp_path: pathlib.Path):
    with local_pathway_config() as config:
        config.license_key = None
        pw.set_monitoring_config(
            detailed_metrics_dir=tmp_path / "metrics",
        )
        with pytest.raises(
            api.EngineError,
            match=re.escape(
                'the feature(s) you used ["MONITORING"] require a Pathway license key, which is free.'
            ),
        ):
            run_all()


@pytest.mark.requires_license
def test_monitoring_license_detailed_metrics_created(
    tmp_path: pathlib.Path, monkeypatch
):
    pw.set_license_key(os.environ.get("PATHWAY_LICENSE_KEY"))
    monkeypatch.setenv("PATHWAY_RUN_ID", "test_run")

    metrics_path = tmp_path / "metrics"
    db_file_path = metrics_path / "metrics_test_run.db"

    pw.set_monitoring_config(detailed_metrics_dir=metrics_path)
    run_all()

    assert metrics_path.exists()
    assert metrics_path.is_dir()
    assert db_file_path.exists()
    assert db_file_path.is_file()


# The dashboard is among the first tests of the suite, and in a full run every
# suite starts at once: its process imports Pathway and the web stack while the
# machine is busiest, so starting up can take many times longer than on an idle
# machine.
DASHBOARD_STARTUP_TIMEOUT_S = 90


def test_web_dashboard_spawn(tmp_path, tcp_port):
    metrics_dir = tmp_path / "metrics"
    metrics_dir.mkdir()
    # Create an empty metrics db file so dashboard can start
    db_file = metrics_dir / "metrics_empty.db"
    db_file.write_bytes(b"\x00")
    port = tcp_port
    env = os.environ.copy()
    env["PATHWAY_DETAILED_METRICS_DIR"] = str(metrics_dir)
    log_path = tmp_path / "dashboard.log"
    with open(log_path, "wb") as log:
        proc = subprocess.Popen(
            [
                "uvicorn",
                "pathway.web_dashboard.dashboard:app",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
            ],
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    started = time.monotonic()

    def failure(reason: str) -> str:
        elapsed = time.monotonic() - started
        output = log_path.read_text(errors="replace")
        return f"{reason} after {elapsed:.1f}s; dashboard output:\n{output}"

    try:
        while True:
            returncode = proc.poll()
            if returncode is not None:
                pytest.fail(failure(f"Dashboard exited with code {returncode}"))
            try:
                r = requests.get(f"http://127.0.0.1:{port}/", timeout=10)
                break
            except requests.RequestException:
                pass
            if time.monotonic() - started > DASHBOARD_STARTUP_TIMEOUT_S:
                pytest.fail(failure("Dashboard did not start"))
            time.sleep(0.2)
        # Once it answers at all, it must answer correctly: no more retries.
        assert r.status_code == 200, failure(f"Main page returned {r.status_code}")
        assert "<html" in r.text.lower()
        r_api = requests.get(
            f"http://127.0.0.1:{port}/metrics/available_range", timeout=10
        )
        assert r_api.status_code == 200, failure(
            f"available_range returned {r_api.status_code}"
        )
        assert "min" in r_api.json()
        assert "max" in r_api.json()
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
