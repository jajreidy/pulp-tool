"""Konflux release snapshot JSON (workspace file mutated before trusted-artifact push)."""

from __future__ import annotations

import json
import logging
import os
import tempfile
from pathlib import Path
from typing import Any

from pydantic import Field

from ..utils.oci_pull import normalize_oci_artifact_reference
from .base import KonfluxBaseModel

logger = logging.getLogger(__name__)

SNAPSHOT_PULP_RESULTS_OCI_MANIFEST_KEY = "pulpResultsOciManifest"
SNAPSHOT_COMPONENT_CONTAINER_IMAGE_KEY = "containerImage"


def _digest_from_oci_ref(ref: str) -> str:
    normalized = normalize_oci_artifact_reference(ref.strip())
    if not normalized or "@" not in normalized:
        return ""
    digest = normalized.rsplit("@", 1)[-1].strip()
    if digest and not digest.startswith("sha256:"):
        digest = f"sha256:{digest}"
    return digest


class KonfluxSnapshotDocument(KonfluxBaseModel):
    """Root object for Konflux release snapshot JSON files on disk."""

    components: list[Any] = Field(default_factory=list)
    extra_fields: dict[str, Any] = Field(default_factory=dict)

    @classmethod
    def load(cls, snapshot_path: str | Path) -> tuple[Path, KonfluxSnapshotDocument]:
        path = Path(snapshot_path).expanduser().resolve()
        if not path.is_file():
            raise FileNotFoundError(f"Snapshot file not found: {path}")
        try:
            raw: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise ValueError(f"Snapshot file is not valid JSON: {path}") from exc
        if not isinstance(raw, dict):
            raise ValueError(f"Snapshot root must be a JSON object: {path}")
        components = raw.get("components")
        if components is None:
            components = []
        if not isinstance(components, list):
            raise ValueError(f"Snapshot field 'components' must be an array: {path}")
        extra = {k: v for k, v in raw.items() if k != "components"}
        return path, cls(components=list(components), extra_fields=extra)

    def to_document_dict(self) -> dict[str, Any]:
        document = dict(self.extra_fields)
        document["components"] = list(self.components)
        return document

    def save_atomic(self, path: Path) -> None:
        directory = path.parent
        directory.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=directory,
            delete=False,
            suffix=".tmp",
        ) as tmp:
            json.dump(self.to_document_dict(), tmp, indent=2)
            tmp.write("\n")
            tmp_path = tmp.name
        os.replace(tmp_path, path)

    def set_pulp_results_manifest(self, oci_manifest_ref: str) -> None:
        ref = oci_manifest_ref.strip()
        if not ref:
            raise ValueError("oci_manifest_ref is empty")
        self.extra_fields[SNAPSHOT_PULP_RESULTS_OCI_MANIFEST_KEY] = ref

    def update_container_images(
        self,
        container_image_ref: str,
        *,
        match_source_ref: str | None = None,
    ) -> int:
        new_ref = normalize_oci_artifact_reference(container_image_ref.strip())
        if not new_ref:
            raise ValueError("container_image_ref is empty")
        match_digest = _digest_from_oci_ref(match_source_ref or "")
        updated = 0
        for component in self.components:
            if not isinstance(component, dict):
                raise TypeError("Each snapshot component must be an object")
            current = str(component.get(SNAPSHOT_COMPONENT_CONTAINER_IMAGE_KEY) or "").strip()
            if not current:
                continue
            if match_digest and _digest_from_oci_ref(current) != match_digest:
                continue
            component[SNAPSHOT_COMPONENT_CONTAINER_IMAGE_KEY] = new_ref
            updated += 1
            name = str(component.get("name") or "")
            logger.info(
                "Updated snapshot component %r containerImage -> %s",
                name or updated,
                new_ref,
            )
        return updated
