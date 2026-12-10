"""Shared Pulp CLI teardown for container-push OCI storage (e2e in-test and post-test)."""

from __future__ import annotations

import subprocess
import sys
import tomllib
from pathlib import Path
from typing import TYPE_CHECKING, Any

from names import container_distribution_api_name
from pulp_cli_env import env_for_pulp_cli

if TYPE_CHECKING:
    from pulp_tool.api.pulp_client.client import PulpClient

_last_destroy_failure = ""

# Keys under ``[cli]`` that pulp-tool reads but pulp-glue rejects (e.g. ``transfer-cli.toml``).
_PULP_TOOL_ONLY_CLI_KEYS = frozenset({"cluster"})


def strip_pulp_tool_only_cli_keys(toml_text: str) -> str:
    """Return TOML text without pulp-tool-only ``[cli]`` settings for ``pulp --config``."""
    out: list[str] = []
    for line in toml_text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or stripped.startswith("["):
            out.append(line)
            continue
        key = stripped.partition("=")[0].strip()
        if key in _PULP_TOOL_ONLY_CLI_KEYS:
            continue
        out.append(line)
    body = "\n".join(out).rstrip()
    return f"{body}\n" if body else ""


def destroy_container_push_oci_last_error() -> str:
    """Human-readable reason when :func:`destroy_container_push_oci` returned False."""
    return _last_destroy_failure


def pulp_client_from_config_path(config_path: Path) -> PulpClient:
    """
    Build :class:`~pulp_tool.api.pulp_client.client.PulpClient` for e2e configs.

    Merges Konflux sibling ``username`` / ``password`` files beside ``cli.toml``.
    """
    from pulp_tool.api.pulp_client.client import PulpClient

    resolved = config_path.resolve()
    with resolved.open("rb") as handle:
        data = tomllib.load(handle)
    cli: dict[str, Any] = dict(data.get("cli") or {})
    parent = resolved.parent
    for key, filename in (("username", "username"), ("password", "password")):
        if not str(cli.get(key) or "").strip():
            secret_path = parent / filename
            if secret_path.is_file():
                cli[key] = secret_path.read_text(encoding="utf-8").strip()
    domain_raw = cli.get("domain")
    domain = str(domain_raw).strip() if domain_raw is not None else None
    if domain == "":
        domain = None
    return PulpClient(cli, domain=domain, config_path=resolved)


def config_path_for_pulp_cli(config_path: Path) -> Path:
    """
    Path safe for pulp-glue.

    When ``config_path`` includes pulp-tool-only keys, writes ``<name>.pulp-glue`` beside it.
    """
    text = config_path.read_text(encoding="utf-8")
    cleaned = strip_pulp_tool_only_cli_keys(text)
    if cleaned.rstrip() == text.rstrip():
        return config_path
    compat = config_path.with_name(f"{config_path.name}.pulp-glue")
    compat.write_text(cleaned, encoding="utf-8")
    return compat


def _pulp_cli_destroy_succeeded_or_missing(result: subprocess.CompletedProcess[str]) -> bool:
    """True when destroy succeeded or the resource was already absent (idempotent cleanup)."""
    if result.returncode == 0:
        return True
    text = f"{result.stderr or ''}{result.stdout or ''}".lower()
    return "could not find" in text


def _pulp_cli_destroy_container_resource(
    config_path: Path,
    *,
    resource: str,
    names: list[str],
) -> bool:
    """Destroy a container distribution or repository; try alternate Pulp API ``name`` shapes."""
    last = subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr="")
    for label in names:
        cmd = [
            "pulp",
            "--config",
            str(config_path),
            "container",
            resource,
            "destroy",
            "--name",
            label,
        ]
        last = subprocess.run(cmd, capture_output=True, text=True, env=env_for_pulp_cli())
        if _pulp_cli_destroy_succeeded_or_missing(last):
            return True
    print(
        f"Warning: Failed to destroy container {resource} (tried {names!r}): {last.stderr}",
        file=sys.stderr,
    )
    return False


def _destroy_container_push_oci_via_api(config_path: Path, registry_base_path: str) -> bool:
    """Teardown via pulp-tool HTTP client (accepts ``transfer-cli.toml`` including ``cluster``)."""
    global _last_destroy_failure  # noqa: PLW0603
    try:
        from pulp_tool.utils.pulp_container_oci import destroy_container_push_oci_storage
    except ImportError:
        _last_destroy_failure = "pulp_tool not available for API container OCI destroy"
        return False
    try:
        client = pulp_client_from_config_path(config_path)
        try:
            destroy_container_push_oci_storage(client, registry_base_path)
        finally:
            client.close()
        return True
    except Exception as exc:  # pylint: disable=broad-except
        _last_destroy_failure = f"pulp-tool API destroy failed: {exc}"
        print(
            f"Warning: pulp-tool API container OCI destroy failed for {registry_base_path!r}: {exc}",
            file=sys.stderr,
        )
        return False


def _destroy_container_push_oci_via_pulp_cli(config_path: Path, registry_base_path: str) -> bool:
    """Teardown via ``pulp container … destroy`` (post-test cleanup / API fallback)."""
    api_name = container_distribution_api_name(registry_base_path)
    cli_config = config_path_for_pulp_cli(config_path)
    try:
        dist_ok = _pulp_cli_destroy_container_resource(
            cli_config,
            resource="distribution",
            names=[api_name],
        )
        if not dist_ok:
            return False
        repo_ok = _pulp_cli_destroy_container_resource(
            cli_config,
            resource="repository",
            names=[registry_base_path, api_name],
        )
        if not repo_ok:
            print(
                "Warning: container-push repository destroy failed after distribution teardown; "
                f"registry path was {registry_base_path!r}",
                file=sys.stderr,
            )
        return True
    finally:
        if cli_config != config_path:
            cli_config.unlink(missing_ok=True)


def destroy_container_push_oci(config_path: Path, registry_base_path: str, dry_run: bool = False) -> bool:
    """Destroy a Pulp container-push repository + distribution pair (``--pulp-oras-cp-target``)."""
    global _last_destroy_failure  # noqa: PLW0603
    _last_destroy_failure = ""
    api_name = container_distribution_api_name(registry_base_path)
    if dry_run:
        print(f"[DRY RUN] Would destroy container distribution: {api_name}")
        print(
            "[DRY RUN] Would destroy container-push repository: "
            f"{registry_base_path!r} and/or {api_name!r}"
        )
        return True
    if _destroy_container_push_oci_via_api(config_path, registry_base_path):
        return True
    if _destroy_container_push_oci_via_pulp_cli(config_path, registry_base_path):
        return True
    if not _last_destroy_failure:
        _last_destroy_failure = "pulp-tool API and pulp CLI container OCI teardown both failed (see stderr)"
    return False
