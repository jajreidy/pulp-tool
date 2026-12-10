"""Resolve pull/transfer artifact locations (build-id URL, local path, or OCI ORAS pull)."""

from __future__ import annotations

import logging
from pathlib import Path

from ..utils.config_manager import ConfigManager
from ..utils.oci_pull import is_oci_artifact_reference
from ..utils.oras_publish import OrasPublishError
from ..utils.results_json_io import ResultsJsonIOError, resolve_results_json_path
from ..utils.validation.build_id import sanitize_build_id_for_repository, strip_namespace_from_build_id
from .base import KonfluxBaseModel


class PullArtifactLocationError(ValueError):
    """Invalid pull artifact location inputs or resolution failure."""


class PullArtifactLocationRequest(KonfluxBaseModel):
    """Inputs for resolving ``pulp_results.json`` path before pull/transfer load."""

    artifact_location: str | None = None
    namespace: str | None = None
    build_id: str | None = None
    source_config_path: str | None = None
    dest_config_path: str | None = None

    def resolve(self, oci_dest_dir: Path | None = None) -> str:
        """
        Resolve to a local path or HTTPS URL to ``pulp_results.json``.

        OCI manifest references require ``oci_dest_dir`` for ORAS pull.
        """
        if self.artifact_location and (self.namespace or self.build_id):
            raise PullArtifactLocationError("Cannot use --artifact-location with --build-id and --namespace")

        location = self.artifact_location
        if self.namespace or self.build_id:
            if not (self.namespace and self.build_id):
                raise PullArtifactLocationError("Both --build-id and --namespace must be provided together")
            metadata_config_path = self.source_config_path or self.dest_config_path
            if not metadata_config_path:
                raise PullArtifactLocationError("--config is required when using --build-id and --namespace")
            config_manager = ConfigManager(metadata_config_path)
            config_manager.load()
            base_url = config_manager.get("cli.base_url")
            content_build_id = sanitize_build_id_for_repository(strip_namespace_from_build_id(self.build_id))
            location = f"{base_url}/api/pulp-content/{self.namespace}/{content_build_id}/artifacts/pulp_results.json"
            logging.info("Auto-generated artifact location: %s", location)
        elif not location:
            raise PullArtifactLocationError(
                "Either --artifact-location OR (--build-id AND --namespace) must be provided"
            )

        if location and is_oci_artifact_reference(location):
            if oci_dest_dir is None:
                raise PullArtifactLocationError("Internal error: OCI artifact location requires oci_dest_dir")
            try:
                local_json = resolve_results_json_path(location, oci_dest_dir)
                logging.info("ORAS-pulled pulp_results.json to %s", local_json)
                return str(local_json)
            except (OrasPublishError, ResultsJsonIOError) as exc:
                raise PullArtifactLocationError(str(exc)) from exc

        return location
