"""Test helpers for legacy container-push repository POST (disallowed in production provisioning)."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from pulp_tool.exceptions import PulpToolHTTPError
from pulp_tool.models.pulp_api import RepositoryRequest
from pulp_tool.utils.pulp_container_oci import (
    CONTAINER_PUSH_REPO_ENDPOINT,
    PulpContainerOciError,
    _get_container_resource,
)
from pulp_tool.utils.repository_manager import _is_distribution_uniqueness_error

if TYPE_CHECKING:
    from pulp_tool.api.pulp_client.client import PulpClient

logger = logging.getLogger(__name__)


def _container_repository_href_from_task(*, client: PulpClient, task_href: str, name: str) -> str:
    task = client.wait_for_finished_task(task_href)
    created = task.created_resources or []
    for resource in created:
        if "container-push" in resource and "repositories" in resource:
            return resource
    raise PulpContainerOciError(f"Container-push repository task did not create a repository: {name!r}")


def create_container_push_repository(client: PulpClient, name: str) -> str:
    """Exercise container-push repository POST for unit tests (production uses distributions only)."""
    request = RepositoryRequest(name=name)
    try:
        response = client._create_repository(CONTAINER_PUSH_REPO_ENDPOINT, request)
    except PulpToolHTTPError as exc:
        if exc.response is not None and exc.response.status_code == 400:
            if _is_distribution_uniqueness_error(exc.response.text):
                existing = _get_container_resource(client, CONTAINER_PUSH_REPO_ENDPOINT, name)
                if existing and existing.get("pulp_href"):
                    logger.info("Using existing Pulp container-push repository %s", name)
                    return str(existing["pulp_href"])
        raise PulpContainerOciError(f"Failed to create container-push repository {name!r}: {exc}") from exc
    payload = response.json()
    href = payload.get("pulp_href")
    if isinstance(href, str) and href.strip():
        return href.strip()
    task_href = payload.get("task")
    if isinstance(task_href, str) and task_href.strip():
        return _container_repository_href_from_task(client=client, task_href=task_href.strip(), name=name)
    raise PulpContainerOciError(f"Unexpected create container-push repository response for {name!r}")


def ensure_container_push_repository_best_effort(client: PulpClient, registry_base_path: str) -> None:
    """Best-effort repository POST when the API allows it (tests and legacy behavior only)."""
    existing = _get_container_resource(client, CONTAINER_PUSH_REPO_ENDPOINT, registry_base_path)
    if existing:
        return
    try:
        create_container_push_repository(client, registry_base_path)
        client.invalidate_get_cache()
    except PulpContainerOciError as exc:
        logger.info(
            "Container-push repository %s not pre-provisioned via API (%s); expecting registry push to create it",
            registry_base_path,
            exc,
        )
