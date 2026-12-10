"""Tests for results JSON path resolution."""

from pathlib import Path
from unittest.mock import patch

import pytest

from pulp_tool.utils.results_json_io import (
    ResultsJsonIOError,
    load_pull_results_document_from_location,
    load_results_document,
    require_digest_pinned_oci_ref,
    resolve_results_json_path,
)

_SAMPLE_SHA256 = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"


def test_load_pull_results_local_validates_for_pull(tmp_path: Path) -> None:
    f = tmp_path / "pulp_results.json"
    f.write_text(
        f'{{"artifacts": {{"a.rpm": {{"url": "https://example.com/a.rpm", '
        f'"sha256": "{_SAMPLE_SHA256}", "pulp_labels": {{}}}}}}}}',
        encoding="utf-8",
    )
    doc = load_pull_results_document_from_location(str(f), None)
    assert "a.rpm" in doc.artifacts


def test_load_pull_results_rejects_empty_location() -> None:
    with pytest.raises(ResultsJsonIOError, match="empty"):
        load_pull_results_document_from_location("  ", None)


def test_load_pull_results_http_requires_client() -> None:
    with pytest.raises(ResultsJsonIOError, match="DistributionClient"):
        load_pull_results_document_from_location("https://example.com/pulp_results.json", None)


def test_load_pull_results_http_wraps_pull_errors() -> None:
    from unittest.mock import MagicMock

    client = MagicMock()
    client.pull_artifact.side_effect = OSError("connection reset")
    with pytest.raises(ResultsJsonIOError, match="Failed to load pull results"):
        load_pull_results_document_from_location("https://example.com/pulp_results.json", client)


def test_load_pull_results_http_loads_json() -> None:
    from unittest.mock import MagicMock

    client = MagicMock()
    client.pull_artifact.return_value.json.return_value = {
        "artifacts": {
            "a.rpm": {
                "url": "https://example.com/a.rpm",
                "sha256": _SAMPLE_SHA256,
                "pulp_labels": {},
            },
        },
    }
    doc = load_pull_results_document_from_location("https://example.com/pulp_results.json", client)
    assert "a.rpm" in doc.artifacts


def test_load_pull_results_missing_file(tmp_path: Path) -> None:
    with pytest.raises(ResultsJsonIOError, match="not found"):
        load_pull_results_document_from_location(str(tmp_path / "missing.json"), None)


def test_load_pull_results_invalid_validation(tmp_path: Path) -> None:
    f = tmp_path / "pulp_results.json"
    f.write_text('{"artifacts": {"a.rpm": {"pulp_labels": {}}}}', encoding="utf-8")
    with pytest.raises(ResultsJsonIOError, match="expected model"):
        load_pull_results_document_from_location(str(f), None)


def test_load_pull_results_non_object_root(tmp_path: Path) -> None:
    f = tmp_path / "pulp_results.json"
    f.write_text("[]", encoding="utf-8")
    with pytest.raises(ResultsJsonIOError, match="must be an object"):
        load_pull_results_document_from_location(str(f), None)


def test_load_pull_results_bad_json(tmp_path: Path) -> None:
    f = tmp_path / "pulp_results.json"
    f.write_text("{", encoding="utf-8")
    with pytest.raises(ResultsJsonIOError, match="Failed to read"):
        load_pull_results_document_from_location(str(f), None)


def test_require_digest_pinned_rejects_bare_repo() -> None:
    with pytest.raises(ResultsJsonIOError, match="digest-pinned"):
        require_digest_pinned_oci_ref("quay.io/ns/repo:latest")


def test_require_digest_pinned_strips_oci_prefix() -> None:
    with pytest.raises(ResultsJsonIOError, match="digest-pinned"):
        require_digest_pinned_oci_ref("oci:quay.io/ns/repo:tag")


def test_require_digest_pinned_rejects_non_sha256_digest() -> None:
    with pytest.raises(ResultsJsonIOError, match="sha256 digest"):
        require_digest_pinned_oci_ref("quay.io/ns/repo@deadbeef")


def test_resolve_rejects_empty_location(tmp_path: Path) -> None:
    with pytest.raises(ResultsJsonIOError, match="empty"):
        resolve_results_json_path("   ", tmp_path)


def test_resolve_local_path(tmp_path: Path) -> None:
    f = tmp_path / "pulp_results.json"
    f.write_text('{"version": 1}', encoding="utf-8")
    assert resolve_results_json_path(str(f), tmp_path) == f.resolve()


def test_load_results_document_local(tmp_path: Path) -> None:
    f = tmp_path / "pulp_results.json"
    f.write_text('{"version": 2, "artifacts": {}}', encoding="utf-8")
    doc = load_results_document(str(f), dest_dir=tmp_path / "oci")
    assert doc.version == "2"


def test_load_results_document_invalid_json(tmp_path: Path) -> None:
    bad = tmp_path / "pulp_results.json"
    bad.write_text("{", encoding="utf-8")
    with pytest.raises(ResultsJsonIOError, match="Failed to read"):
        load_results_document(str(bad), dest_dir=tmp_path)


def test_load_results_document_non_object_root(tmp_path: Path) -> None:
    bad = tmp_path / "pulp_results.json"
    bad.write_text("[]", encoding="utf-8")
    with pytest.raises(ResultsJsonIOError, match="must be an object"):
        load_results_document(str(bad), dest_dir=tmp_path)


def test_load_results_document_oci_does_not_embed_manifest(tmp_path: Path) -> None:
    pulled = tmp_path / "pulp_results.json"
    pulled.write_text('{"version": 2, "artifacts": {}}', encoding="utf-8")
    ref = "quay.io/ns/repo@sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
    with patch(
        "pulp_tool.utils.results_json_io.pull_pulp_results_json",
        return_value=pulled,
    ):
        doc = load_results_document(ref, dest_dir=tmp_path / "oci")
    assert "oci_manifest" not in doc._mutable_dict()
    assert "oci_manifest_history" not in doc._mutable_dict()
    assert doc.version == "2"


def test_resolve_oci_pulls(tmp_path: Path) -> None:
    pulled = tmp_path / "pulled.json"
    pulled.write_text("{}", encoding="utf-8")
    with patch(
        "pulp_tool.utils.results_json_io.pull_pulp_results_json",
        return_value=pulled,
    ):
        out = resolve_results_json_path("quay.io/ns/r@sha256:abc", tmp_path)
    assert out == pulled
