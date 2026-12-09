"""Tests for PullContext OCI copy helpers and validation."""

from pulp_tool.models.context import PullContext


def test_oci_post_copy_helpers() -> None:
    ctx = PullContext(
        operation_label="transfer",
        oras_cp_target=" quay.io/t:tag ",
        snapshot_path="/snap.json",
    )
    assert ctx.oras_cp_target_enabled()
    assert not ctx.pulp_oras_cp_target_enabled()
    assert ctx.oci_post_copy_enabled()


def test_effective_oras_cp_source_prefers_explicit() -> None:
    ctx = PullContext(
        operation_label="transfer",
        oras_cp_source="quay.io/ns/src@sha256:aaa",
        artifact_location="quay.io/other@sha256:bbb",
        snapshot_path="/snap.json",
        oras_cp_target="quay.io/dst:tag",
    )
    assert ctx.effective_oras_cp_source_ref() == "quay.io/ns/src@sha256:aaa"
