# Copyright © 2026 Pathway

import subprocess
import sys

import pytest

_SIGTERM_SCRIPT = """
import os, signal, time
import pathway as pw


class Gen(pw.io.python.ConnectorSubject):
    def run(self):
        i = 0
        while True:
            self.next(a=i)
            if i == 0:
                # The reader only starts after pw.run installs its signal handler.
                os.kill(os.getpid(), signal.SIGTERM)
            i += 1
            time.sleep(0.001)


class InSchema(pw.Schema):
    a: int


t = pw.io.python.read(Gen(), schema=InSchema, autocommit_duration_ms=50)
pw.io.null.write(t)


# Exercise startup that takes longer than the old fixed signal delay.
time.sleep(STARTUP_DELAY)
try:
    pw.run(monitoring_level=pw.MonitoringLevel.NONE)
except SystemExit as e:
    print("GRACEFUL", e.code, flush=True)
    raise
"""


@pytest.mark.parametrize("startup_delay", [0, 3])
def test_sigterm_graceful_shutdown(startup_delay: int):
    # SIGTERM during pw.run must unwind the engine gracefully (SystemExit
    # with the conventional 128+15 code) instead of killing the process on
    # the spot. Run in a subprocess so that a regression terminates the
    # child (returncode -SIGTERM), not the test runner.
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            _SIGTERM_SCRIPT.replace("STARTUP_DELAY", str(startup_delay)),
        ],
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert "GRACEFUL 143" in result.stdout, (result.stdout, result.stderr)
    assert result.returncode == 143, (result.returncode, result.stderr)


_SIGTERM_DURING_READ_SCRIPT = """
import os, signal, threading, time
import pathway as pw

run_returned = threading.Event()


class Subject(pw.io.python.ConnectorSubject):
    terminated = False

    def run(self):
        self.next(a=1)

    def _read(self):
        # The engine's reader thread is inside Python when the run is aborted.
        if not self.terminated:
            self.terminated = True
            os.kill(os.getpid(), signal.SIGTERM)
            time.sleep(1)
        if run_returned.is_set():
            print("READER OUTLIVED RUN", flush=True)
        return super()._read()


class InSchema(pw.Schema):
    a: int


pw.io.null.write(pw.io.python.read(Subject(), schema=InSchema))
try:
    pw.run(monitoring_level=pw.MonitoringLevel.NONE)
except SystemExit as e:
    run_returned.set()
    time.sleep(2)  # a reader that outlived the run reports itself meanwhile
    print("GRACEFUL", e.code, flush=True)
    raise
"""


def test_sigterm_stops_python_reader_before_run_returns():
    # A reader thread still calling into Python once pw.run has returned can
    # abort the process while the interpreter finalizes.
    result = subprocess.run(
        [sys.executable, "-c", _SIGTERM_DURING_READ_SCRIPT],
        capture_output=True,
        text=True,
        timeout=90,
    )
    assert "READER OUTLIVED RUN" not in result.stdout, (result.stdout, result.stderr)
    assert "GRACEFUL 143" in result.stdout, (result.stdout, result.stderr)
    assert result.returncode == 143, (result.returncode, result.stderr)
