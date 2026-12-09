"""Tests for scoped ORAS registry auth caching."""

from unittest.mock import patch

from pulp_tool.utils.oras_publish import (
    oras_registry_auth_cache_scope,
    registry_config_for_oras_target,
    release_ephemeral_registry_config,
)


def test_registry_auth_cache_reuses_select_oci_auth(tmp_path) -> None:
    cfg_a = tmp_path / "a.json"
    cfg_b = tmp_path / "b.json"
    cfg_a.write_text('{"auths":{}}', encoding="utf-8")
    cfg_b.write_text('{"auths":{}}', encoding="utf-8")

    def fake_select(target: str) -> str:
        return str(cfg_a if "quay.io" in target else cfg_b)

    with patch(
        "pulp_tool.utils.oras_publish.select_oci_auth_registry_config_path",
        side_effect=fake_select,
    ):
        with oras_registry_auth_cache_scope():
            first = registry_config_for_oras_target("quay.io/ns/repo@sha256:abc")
            second = registry_config_for_oras_target("quay.io/other@sha256:def")
            assert first == second == str(cfg_a)
        cached_outside = registry_config_for_oras_target("quay.io/ns/repo@sha256:abc")
    assert cached_outside == str(cfg_a)
    release_ephemeral_registry_config(cached_outside)


def test_registry_config_without_cache_merges_extra(tmp_path) -> None:
    base = tmp_path / "base.json"
    extra = tmp_path / "extra.json"
    merged = tmp_path / "merged.json"
    base.write_text('{"auths":{"quay.io":{}}}', encoding="utf-8")

    def fake_select(_target: str) -> str:
        return str(base)

    def fake_merge(*paths: str) -> str:
        assert paths == (str(base), str(extra))
        merged.write_text('{"auths":{}}', encoding="utf-8")
        return str(merged)

    with (
        patch(
            "pulp_tool.utils.oras_publish.select_oci_auth_registry_config_path",
            side_effect=fake_select,
        ),
        patch("pulp_tool.utils.oras_publish._write_merged_registry_config", side_effect=fake_merge),
    ):
        path = registry_config_for_oras_target("quay.io/ns/repo@sha256:abc", extra_registry_config_path=str(extra))
    assert path == str(merged)
    assert not base.exists()


def test_release_ephemeral_skips_when_cache_holds(tmp_path) -> None:
    cfg = tmp_path / "cfg.json"
    cfg.write_text('{"auths":{}}', encoding="utf-8")
    with patch(
        "pulp_tool.utils.oras_publish.select_oci_auth_registry_config_path",
        return_value=str(cfg),
    ):
        with oras_registry_auth_cache_scope():
            path = registry_config_for_oras_target("quay.io/ns/repo@sha256:abc")
            release_ephemeral_registry_config(path)
            assert cfg.exists()
    release_ephemeral_registry_config(None)


def test_cache_merges_extra_registry_file(tmp_path) -> None:
    base = tmp_path / "select.json"
    extra = tmp_path / "pulp.json"
    base.write_text('{"auths":{"quay.io":{}}}', encoding="utf-8")
    extra.write_text('{"auths":{"packages.redhat.com":{}}}', encoding="utf-8")

    with patch(
        "pulp_tool.utils.oras_publish.select_oci_auth_registry_config_path",
        return_value=str(base),
    ):
        with oras_registry_auth_cache_scope():
            path = registry_config_for_oras_target(
                "quay.io/ns/repo@sha256:abc",
                extra_registry_config_path=str(extra),
            )
            again = registry_config_for_oras_target(
                "quay.io/ns/repo@sha256:abc",
                extra_registry_config_path=str(extra),
            )
    assert path == again
    assert path != str(base)
    assert not base.exists()


def test_oci_registry_config_context_uses_active_cache(tmp_path) -> None:
    from pulp_tool.utils.oras_publish import _oci_registry_config

    cfg = tmp_path / "cfg.json"
    cfg.write_text('{"auths":{}}', encoding="utf-8")
    with patch(
        "pulp_tool.utils.oras_publish.select_oci_auth_registry_config_path",
        return_value=str(cfg),
    ):
        with oras_registry_auth_cache_scope():
            with _oci_registry_config("quay.io/ns/repo@sha256:abc") as path:
                assert path == str(cfg)
            assert cfg.exists()
