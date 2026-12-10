"""Tests for KonfluxSnapshotDocument."""

from pathlib import Path

from pulp_tool.models.konflux_snapshot import KonfluxSnapshotDocument


def test_konflux_snapshot_update_container_images(tmp_path: Path) -> None:
    snap = tmp_path / "snap.json"
    snap.write_text(
        '{"components":[{"name":"c","containerImage":"quay.io/src@sha256:abc"}]}\n',
        encoding="utf-8",
    )
    path, doc = KonfluxSnapshotDocument.load(snap)
    updated = doc.update_container_images(
        "quay.io/dst@sha256:new",
        match_source_ref="quay.io/src@sha256:abc",
    )
    assert updated == 1
    doc.save_atomic(path)
    reloaded_path, reloaded = KonfluxSnapshotDocument.load(path)
    assert reloaded_path == path
    assert reloaded.components[0]["containerImage"] == "quay.io/dst@sha256:new"
