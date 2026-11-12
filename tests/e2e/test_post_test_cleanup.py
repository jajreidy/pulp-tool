"""Tests for e2e post-test-cleanup helpers."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path

E2E_DIR = Path(__file__).resolve().parents[2] / "e2e"
CLEANUP_PY = E2E_DIR / "post-test-cleanup.py"

_spec = importlib.util.spec_from_file_location("post_test_cleanup", CLEANUP_PY)
assert _spec and _spec.loader
_cleanup = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = _cleanup
_spec.loader.exec_module(_cleanup)

_pulp_cli_destroy_succeeded_or_missing = _cleanup._pulp_cli_destroy_succeeded_or_missing


def test_pulp_cli_destroy_succeeded_or_missing_accepts_not_found() -> None:
    missing = subprocess.CompletedProcess(
        args=[],
        returncode=1,
        stdout="",
        stderr=("Error: Could not find container distribution with {'name': 'ns__oci__bid'}."),
    )
    assert _pulp_cli_destroy_succeeded_or_missing(missing)

    ok = subprocess.CompletedProcess(args=[], returncode=0, stdout="", stderr="")
    assert _pulp_cli_destroy_succeeded_or_missing(ok)


def test_pulp_cli_destroy_succeeded_or_missing_rejects_real_errors() -> None:
    denied = subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr="denied: forbidden")
    assert not _pulp_cli_destroy_succeeded_or_missing(denied)
