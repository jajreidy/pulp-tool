"""Update Konflux release snapshot JSON after transfer (ORAS publish / oras cp)."""

from __future__ import annotations

import logging
from pathlib import Path

from ..models.konflux_snapshot import (
    SNAPSHOT_COMPONENT_CONTAINER_IMAGE_KEY,
    SNAPSHOT_PULP_RESULTS_OCI_MANIFEST_KEY,
    KonfluxSnapshotDocument,
)


def update_snapshot_pulp_results_manifest(snapshot_path: str | Path, oci_manifest_ref: str) -> None:
    """
    Record the published ``pulp_results.json`` OCI reference on the release snapshot.

    Release pipelines that use trusted artifacts (``use-trusted-artifact`` / ``create-trusted-artifact``)
    should run ``pulp-tool`` against a workspace snapshot file, then push the workspace with
    ``create-trusted-artifact`` so downstream tasks see the updated digest — same pattern as
    ``upload-src-rpm-sbom-attestation`` updating snapshot paths before ``create-trusted-artifact``.
    """
    path, document = KonfluxSnapshotDocument.load(snapshot_path)
    document.set_pulp_results_manifest(oci_manifest_ref)
    document.save_atomic(path)
    logging.info(
        "Updated snapshot %s with %s=%s",
        path,
        SNAPSHOT_PULP_RESULTS_OCI_MANIFEST_KEY,
        oci_manifest_ref.strip(),
    )


def update_snapshot_component_container_images(
    snapshot_path: str | Path,
    container_image_ref: str,
    *,
    match_source_ref: str | None = None,
) -> int:
    """
    Set ``components[].containerImage`` on matching snapshot components.

    When ``match_source_ref`` is set (digest-pinned), only components whose current
    ``containerImage`` shares the same ``sha256:`` digest are updated — same selective
    update model as ``upload_src_rpm_sbom_attestation`` per component.
    """
    path, document = KonfluxSnapshotDocument.load(snapshot_path)
    updated = document.update_container_images(
        container_image_ref,
        match_source_ref=match_source_ref,
    )
    if updated:
        document.save_atomic(path)
    return updated


__all__ = [
    "SNAPSHOT_COMPONENT_CONTAINER_IMAGE_KEY",
    "SNAPSHOT_PULP_RESULTS_OCI_MANIFEST_KEY",
    "update_snapshot_component_container_images",
    "update_snapshot_pulp_results_manifest",
]
