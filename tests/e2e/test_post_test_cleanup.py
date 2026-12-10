"""Tests for e2e post-test-cleanup helpers."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

E2E_DIR = Path(__file__).resolve().parents[2] / "e2e"

sys.path.insert(0, str(E2E_DIR))

import container_oci_cleanup as container_oci_cleanup_mod  # noqa: E402
from container_oci_cleanup import (  # noqa: E402
    _pulp_cli_destroy_container_resource,
    _pulp_cli_destroy_succeeded_or_missing,
    config_path_for_pulp_cli,
    destroy_container_push_oci,
    strip_pulp_tool_only_cli_keys,
)


def test_strip_pulp_tool_only_cli_keys_removes_cluster() -> None:
    raw = '[cli]\nbase_url = "https://example.com"\ncluster = "e2e-cluster"\ndomain = "tenant"\n'
    assert "cluster" not in strip_pulp_tool_only_cli_keys(raw)
    assert "base_url" in strip_pulp_tool_only_cli_keys(raw)


def test_pulp_client_from_config_path_reads_sibling_secrets(tmp_path: Path) -> None:
    cfg = tmp_path / "transfer-cli.toml"
    cfg.write_text('[cli]\nbase_url = "https://example.com"\ndomain = "tenant"\n', encoding="utf-8")
    (tmp_path / "username").write_text("user\n", encoding="utf-8")
    (tmp_path / "password").write_text("pass\n", encoding="utf-8")
    from container_oci_cleanup import pulp_client_from_config_path

    client = pulp_client_from_config_path(cfg)
    try:
        assert client.config.get("username") == "user"
        assert client.config.get("password") == "pass"
    finally:
        client.close()


def test_config_path_for_pulp_cli_writes_sibling_when_cluster_present(tmp_path: Path) -> None:
    cfg = tmp_path / "transfer-cli.toml"
    cfg.write_text('[cli]\ncluster = "e2e-cluster"\nbase_url = "https://example.com"\n', encoding="utf-8")
    resolved = config_path_for_pulp_cli(cfg)
    assert resolved != cfg
    assert resolved.name == "transfer-cli.toml.pulp-glue"
    assert "cluster" not in resolved.read_text(encoding="utf-8")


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


def test_destroy_container_push_oci_prefers_api(tmp_path: Path) -> None:
    cfg = tmp_path / "cli.toml"
    cfg.write_text("[cli]\nbase_url = 'https://example.com'\n", encoding="utf-8")
    path = "tenant/oci/bid"
    with (
        patch.object(container_oci_cleanup_mod, "_destroy_container_push_oci_via_api", return_value=True),
        patch.object(container_oci_cleanup_mod, "_destroy_container_push_oci_via_pulp_cli") as mock_cli,
    ):
        assert destroy_container_push_oci(cfg, path)
    mock_cli.assert_not_called()


def test_destroy_container_push_oci_cli_repository_names(tmp_path: Path) -> None:
    from e2e.names import container_distribution_api_name

    cfg = tmp_path / "cli.toml"
    cfg.write_text("[cli]\nbase_url = 'https://example.com'\n", encoding="utf-8")
    path = "tenant/oci/test-transfer-pulp-oras-cp-run1"
    api_name = container_distribution_api_name(path)
    with (
        patch.object(container_oci_cleanup_mod, "_destroy_container_push_oci_via_api", return_value=False),
        patch.object(container_oci_cleanup_mod, "_pulp_cli_destroy_container_resource", return_value=True) as mock,
    ):
        assert destroy_container_push_oci(cfg, path)
    assert mock.call_count == 2
    dist_call = mock.call_args_list[0]
    assert dist_call.kwargs["resource"] == "distribution"
    assert dist_call.kwargs["names"] == [api_name]
    repo_call = mock.call_args_list[1]
    assert repo_call.kwargs["resource"] == "repository"
    assert repo_call.kwargs["names"] == [path, api_name]


def test_pulp_cli_destroy_container_resource_succeeds_on_second_name(tmp_path: Path) -> None:
    cfg = tmp_path / "cli.toml"
    cfg.write_text("[cli]\n", encoding="utf-8")
    fail = MagicMock(returncode=1, stderr="missing", stdout="")
    ok = MagicMock(returncode=0, stderr="", stdout="")
    with patch.object(container_oci_cleanup_mod.subprocess, "run", side_effect=[fail, ok]):
        assert _pulp_cli_destroy_container_resource(cfg, resource="repository", names=["a", "b"])
