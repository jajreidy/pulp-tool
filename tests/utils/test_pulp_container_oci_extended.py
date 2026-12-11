"""Extended coverage for Pulp container-push OCI helpers."""

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import httpx
import pytest

from pulp_tool.exceptions import PulpToolHTTPError
from pulp_tool.utils.oras_publish import OrasPublishError
from pulp_tool.utils.pulp_container_oci import (
    PulpContainerOciError,
    _create_container_distribution,
    _delete_pulp_href,
    _first_result,
    _registry_host_from_cli_config,
    _write_empty_auths_registry_config,
    build_pulp_destination_registry_config,
    build_pulp_destination_resolve_registry_config,
    destroy_container_push_oci_storage,
    ensure_container_push_oci_storage,
    oras_copy_target_for_base_path,
    pulp_container_oci_object_name,
    pulp_registry_oras_destination_flags,
    write_pulp_registry_auth_config,
)
from tests.support.container_push_repository import (
    create_container_push_repository,
    ensure_container_push_repository_best_effort,
)


def test_pulp_container_oci_object_name_invalid_build_id() -> None:
    with pytest.raises(PulpContainerOciError, match="Invalid build_id"):
        pulp_container_oci_object_name("ns", "invalid build id")


def test_registry_host_from_container_registry_url() -> None:
    host = _registry_host_from_cli_config({"container_registry": "https://registry.example.com/v2"})
    assert host == "registry.example.com"


def test_registry_host_missing_config_raises() -> None:
    with pytest.raises(PulpContainerOciError, match="base_url"):
        _registry_host_from_cli_config({})


def test_oras_copy_target_empty_base_path() -> None:
    with pytest.raises(PulpContainerOciError, match="base_path"):
        oras_copy_target_for_base_path({"base_url": "https://x.com"}, "  ")


def test_write_pulp_registry_auth_basic(tmp_path) -> None:
    client = MagicMock()
    client.config = {"username": "u", "password": "p"}
    path = write_pulp_registry_auth_config(client, "registry.example.com")
    data = json.loads(open(path, encoding="utf-8").read())
    assert "registry.example.com" in data["auths"]
    assert "registry.example.com:443" in data["auths"]


def test_write_pulp_registry_auth_cert_only() -> None:
    client = MagicMock()
    client.config = {"cert": "/c.pem"}
    path = _write_empty_auths_registry_config("registry.example.com")
    data = json.loads(open(path, encoding="utf-8").read())
    assert data["auths"]["registry.example.com"] == {}


def test_write_pulp_registry_auth_missing_credentials() -> None:
    client = MagicMock()
    client.config = {}
    client.config_path = None
    with pytest.raises(PulpContainerOciError, match="username"):
        write_pulp_registry_auth_config(client, "host")


def test_build_pulp_destination_resolve_registry_config_fills_auths() -> None:
    client = MagicMock()
    client.config = {"username": "u", "password": "p"}
    client.config_path = None
    dest = "packages.redhat.com/ns/oci/build:latest"
    with (
        patch(
            "pulp_tool.utils.pulp_container_oci.uses_pulp_container_registry",
            return_value=True,
        ),
        patch(
            "pulp_tool.utils.oras_publish.select_oci_auth_registry_config_path",
            side_effect=OrasPublishError("no docker auth"),
        ),
    ):
        path = build_pulp_destination_resolve_registry_config(client, dest)
    assert path
    data = json.loads(open(path, encoding="utf-8").read())
    auth = data["auths"]["packages.redhat.com"]["auth"]
    import base64

    assert base64.b64decode(auth).decode() == "u:p"


def test_build_pulp_destination_resolve_registry_config_skips_non_pulp_ref() -> None:
    client = MagicMock()
    with patch(
        "pulp_tool.utils.pulp_container_oci.uses_pulp_container_registry",
        return_value=False,
    ):
        assert build_pulp_destination_resolve_registry_config(client, "quay.io/ns/repo:latest") is None


def test_build_pulp_destination_resolve_registry_config_cert_only_empty_auths() -> None:
    client = MagicMock()
    client.config = {"cert": "/tls/client.pem"}
    client.config_path = None
    dest = "packages.redhat.com/ns/oci/build:latest"
    with (
        patch(
            "pulp_tool.utils.pulp_container_oci.uses_pulp_container_registry",
            return_value=True,
        ),
        patch(
            "pulp_tool.utils.pulp_container_oci._pulp_registry_credentials_for_destination",
            return_value=None,
        ),
    ):
        path = build_pulp_destination_resolve_registry_config(client, dest)
    assert path
    data = json.loads(open(path, encoding="utf-8").read())
    assert data["auths"]["packages.redhat.com"] == {}


def test_build_pulp_destination_resolve_registry_config_no_auth_returns_none() -> None:
    client = MagicMock()
    client.config = {}
    client.config_path = None
    with (
        patch(
            "pulp_tool.utils.pulp_container_oci.uses_pulp_container_registry",
            return_value=True,
        ),
        patch(
            "pulp_tool.utils.pulp_container_oci._pulp_registry_credentials_for_destination",
            return_value=None,
        ),
    ):
        assert build_pulp_destination_resolve_registry_config(client, "packages.redhat.com/ns/oci/b:latest") is None


def test_build_pulp_destination_registry_config_basic_auth() -> None:
    client = MagicMock()
    client.config = {"username": "u", "password": "p"}
    client.config_path = None
    dest = "registry.example.com/ns/oci/build:latest"
    with (
        patch(
            "pulp_tool.utils.oras_publish.select_oci_auth_registry_config_path",
            side_effect=OrasPublishError("no docker auth"),
        ),
        patch("pulp_tool.utils.pulp_container_oci.logger") as mock_log,
    ):
        path, flags = build_pulp_destination_registry_config(client, dest)
    mock_log.info.assert_called()
    data = json.loads(open(path, encoding="utf-8").read())
    assert data["auths"]["registry.example.com"] == {}
    assert flags == ["--to-username", "u", "--to-password", "p"]


def test_build_pulp_destination_registry_config_select_oci_auth_only(tmp_path) -> None:
    client = MagicMock()
    client.config = {"client_id": "id", "client_secret": "secret"}
    client.config_path = None
    dest = "packages.redhat.com/ns/oci/build:latest"
    oci_cfg = tmp_path / "oci.json"
    oci_cfg.write_text('{"auths":{"packages.redhat.com":{"auth":"d"}}}', encoding="utf-8")
    with patch(
        "pulp_tool.utils.oras_publish.select_oci_auth_registry_config_path",
        return_value=str(oci_cfg),
    ):
        path, flags = build_pulp_destination_registry_config(client, dest)
    assert path == str(oci_cfg)
    assert flags == []


def test_build_pulp_destination_registry_config_uses_destination_toml_not_source(tmp_path) -> None:
    client = MagicMock()
    client.config = {}
    dest_toml = tmp_path / "dest.toml"
    dest_toml.write_text('[cli]\nusername = "du"\npassword = "dp"\n', encoding="utf-8")
    client.config_path = dest_toml
    dest = "registry.example.com/ns/oci/build:latest"
    source_toml = tmp_path / "source.toml"
    source_toml.write_text('[cli]\nusername = "su"\npassword = "sp"\n', encoding="utf-8")
    with patch(
        "pulp_tool.utils.oras_publish.select_oci_auth_registry_config_path",
    ) as mock_select:
        path, flags = build_pulp_destination_registry_config(client, dest, extra_config_paths=[str(source_toml)])
    mock_select.assert_not_called()
    assert flags == ["--to-username", "du", "--to-password", "dp"]
    data = json.loads(open(path, encoding="utf-8").read())
    assert data["auths"]["registry.example.com"] == {}


def test_build_pulp_destination_registry_config_raises_without_any_auth() -> None:
    client = MagicMock()
    client.config = {"client_id": "id", "client_secret": "secret"}
    client.config_path = None
    dest = "registry.example.com/ns/oci/build:latest"
    with (
        patch(
            "pulp_tool.utils.oras_publish.select_oci_auth_registry_config_path",
            side_effect=OrasPublishError("missing"),
        ),
        pytest.raises(PulpContainerOciError, match="select-oci-auth"),
    ):
        build_pulp_destination_registry_config(client, dest)


def test_pulp_registry_credentials_secret_dir_missing_files(tmp_path) -> None:
    from pulp_tool.utils.pulp_container_oci import _pulp_registry_credentials

    config_dir = tmp_path / "pulp-access"
    config_dir.mkdir()
    toml = config_dir / "cli.toml"
    toml.write_text("[cli]\n", encoding="utf-8")
    client = MagicMock()
    client.config = {}
    client.config_path = toml
    assert _pulp_registry_credentials(client) is None


def test_pulp_registry_credentials_secret_dir_empty_password(tmp_path) -> None:
    from pulp_tool.utils.pulp_container_oci import _pulp_registry_credentials

    config_dir = tmp_path / "pulp-access"
    config_dir.mkdir()
    toml = config_dir / "cli.toml"
    toml.write_text("[cli]\n", encoding="utf-8")
    (config_dir / "username").write_text("u", encoding="utf-8")
    (config_dir / "password").write_text("   \n", encoding="utf-8")
    client = MagicMock()
    client.config = {}
    client.config_path = toml
    assert _pulp_registry_credentials(client) is None


def test_credential_search_dirs_skips_unresolvable_path() -> None:
    from pulp_tool.utils.pulp_container_oci import _credential_search_dirs

    client = MagicMock()
    client.config = {}
    client.config_path = Path("/tmp/cli.toml")
    with patch.object(Path, "resolve", side_effect=OSError(2, "missing")):
        assert _credential_search_dirs(client) == []


def test_pulp_registry_credentials_from_konflux_mount_dir(tmp_path, monkeypatch) -> None:
    from pulp_tool.utils import pulp_container_oci as oci_mod
    from pulp_tool.utils.pulp_container_oci import _pulp_registry_credentials

    mount = tmp_path / "etc-pulp-access"
    mount.mkdir()
    (mount / "username").write_text("mount-user", encoding="utf-8")
    (mount / "password").write_text("mount-pass", encoding="utf-8")
    monkeypatch.setattr(oci_mod, "_KONFLUX_PULP_ACCESS_MOUNT_DIRS", (mount,))
    client = MagicMock()
    client.config = {}
    client.config_path = None
    assert _pulp_registry_credentials(client) == ("mount-user", "mount-pass")


def test_pulp_registry_credentials_from_tls_cert_dir(tmp_path) -> None:
    from pulp_tool.utils.pulp_container_oci import _pulp_registry_credentials

    cert_dir = tmp_path / "pulp-access"
    cert_dir.mkdir()
    cert_file = cert_dir / "tls.crt"
    cert_file.write_text("cert", encoding="utf-8")
    (cert_dir / "username").write_text("cert-user", encoding="utf-8")
    (cert_dir / "password").write_text("cert-pass", encoding="utf-8")
    client = MagicMock()
    client.config = {"cert": "./tls.crt"}
    client.config_path = None
    client.cert = (str(cert_file), str(cert_dir / "tls.key"))
    assert _pulp_registry_credentials(client) == ("cert-user", "cert-pass")


def test_oci_ref_registry_host_strips_oci_prefix_and_bare_host() -> None:
    from pulp_tool.utils.pulp_container_oci import oci_ref_registry_host

    assert oci_ref_registry_host("oci:packages.redhat.com/ns/oci/b@sha256:d") == "packages.redhat.com"
    assert oci_ref_registry_host("localhost") == "localhost"


def test_uses_pulp_container_registry_invalid_cli_registry_host() -> None:
    from pulp_tool.utils.pulp_container_oci import uses_pulp_container_registry

    client = MagicMock()
    client.config = {"base_url": "https://packages.redhat.com"}
    with patch(
        "pulp_tool.utils.pulp_container_oci._registry_host_from_cli_config",
        side_effect=PulpContainerOciError("bad"),
    ):
        assert not uses_pulp_container_registry("other.example.com/repo:latest", client)


def test_uses_pulp_container_registry_packages_redhat() -> None:
    from pulp_tool.utils.pulp_container_oci import uses_pulp_container_registry

    client = MagicMock()
    client.config = {"base_url": "https://quay.io"}
    assert uses_pulp_container_registry("packages.redhat.com/ns/oci/b:latest", client)
    assert not uses_pulp_container_registry("quay.io/ns/repo:latest", client)

    pulp_client = MagicMock()
    pulp_client.config = {
        "base_url": "https://packages.redhat.com",
        "container_registry": "registry.example.com",
    }
    assert uses_pulp_container_registry("registry.example.com/ns/oci/b:latest", pulp_client)


def test_pulp_registry_oras_auth_skips_non_pulp_registry() -> None:
    from pulp_tool.utils.pulp_container_oci import pulp_registry_oras_auth

    client = MagicMock()
    client.config = {"base_url": "https://quay.io"}
    with pulp_registry_oras_auth(client, "quay.io/ns/repo:latest") as (path, tls):
        assert path is None
        assert tls is None


def test_basic_auth_from_pulp_cli_toml_paths() -> None:
    from pulp_tool.utils.pulp_container_oci import (
        _basic_auth_from_cli_mapping,
        _basic_auth_from_pulp_cli_toml,
    )

    assert _basic_auth_from_pulp_cli_toml("/no/such/file.toml") is None
    assert _basic_auth_from_cli_mapping({"username": "u"}) is None
    assert _basic_auth_from_cli_mapping({"username": " ", "password": "p"}) is None


def test_basic_auth_from_pulp_cli_toml_invalid_toml(tmp_path) -> None:
    from pulp_tool.utils.pulp_container_oci import _basic_auth_from_pulp_cli_toml

    bad = tmp_path / "bad.toml"
    bad.write_text("not = [valid\n", encoding="utf-8")
    assert _basic_auth_from_pulp_cli_toml(str(bad)) is None


def test_basic_auth_from_pulp_cli_toml_missing_cli_section(tmp_path) -> None:
    from pulp_tool.utils.pulp_container_oci import _basic_auth_from_pulp_cli_toml

    cfg = tmp_path / "cfg.toml"
    cfg.write_text("foo = 1\n", encoding="utf-8")
    assert _basic_auth_from_pulp_cli_toml(str(cfg)) is None


def test_pulp_registry_credentials_from_dest_config_path_file(tmp_path) -> None:
    from pulp_tool.utils.pulp_container_oci import _pulp_registry_credentials

    cfg = tmp_path / "cli.toml"
    cfg.write_text('[cli]\nusername = "file-user"\npassword = "file-pass"\n', encoding="utf-8")
    client = MagicMock()
    client.config = {}
    client.config_path = cfg
    assert _pulp_registry_credentials(client) == ("file-user", "file-pass")


def test_pulp_registry_credentials_prefers_secret_files_over_cli_mapping(tmp_path) -> None:
    from pulp_tool.utils.pulp_container_oci import _pulp_registry_credentials

    config_dir = tmp_path / "transfer"
    config_dir.mkdir()
    (config_dir / "username").write_text("registry-user", encoding="utf-8")
    (config_dir / "password").write_text("registry-pass", encoding="utf-8")
    toml = config_dir / "transfer-cli.toml"
    toml.write_text("[cli]\n", encoding="utf-8")
    client = MagicMock()
    client.config = {"username": "api-user", "password": "api-pass"}
    client.config_path = toml
    assert _pulp_registry_credentials(client) == ("registry-user", "registry-pass")


def test_pulp_registry_credentials_from_source_config_mount(tmp_path) -> None:
    from pulp_tool.utils.pulp_container_oci import _pulp_registry_credentials

    mount = tmp_path / "pulp-access"
    mount.mkdir()
    (mount / "username").write_text("mount-user", encoding="utf-8")
    (mount / "password").write_text("mount-pass", encoding="utf-8")
    source_toml = mount / "cli.toml"
    source_toml.write_text("[cli]\n", encoding="utf-8")

    workdir = tmp_path / "work"
    workdir.mkdir()
    dest_toml = workdir / "transfer-cli.toml"
    dest_toml.write_text("[cli]\n", encoding="utf-8")
    client = MagicMock()
    client.config = {}
    client.config_path = dest_toml
    assert _pulp_registry_credentials(client, extra_config_paths=[str(source_toml)]) == (
        "mount-user",
        "mount-pass",
    )


def test_pulp_registry_oras_client_tls_skips_api_cert_when_basic_auth() -> None:
    from pulp_tool.utils.pulp_container_oci import pulp_registry_oras_client_tls

    client = MagicMock()
    client.config = {"username": "u", "password": "p", "cert": "/api.pem"}
    client.cert = ("/api.pem", "/api-key.pem")
    assert pulp_registry_oras_client_tls(client) is None


def test_pulp_registry_oras_client_tls_uses_api_cert_without_registry_basic() -> None:
    from pulp_tool.utils.pulp_container_oci import pulp_registry_oras_client_tls

    client = MagicMock()
    client.config = {"cert": "/api.pem"}
    client.config_path = None
    client.cert = ("/api.pem", "/api-key.pem")
    assert pulp_registry_oras_client_tls(client) == ("/api.pem", "/api-key.pem")


def test_pulp_registry_credentials_from_secret_dir_files(tmp_path) -> None:
    from pulp_tool.utils.pulp_container_oci import _pulp_registry_credentials

    config_dir = tmp_path / "pulp-access"
    config_dir.mkdir()
    toml = config_dir / "cli.toml"
    toml.write_text('[cli]\ncert = "./tls.crt"\n', encoding="utf-8")
    (config_dir / "username").write_text("123|svc-account\n", encoding="utf-8")
    (config_dir / "password").write_text("registry-token\n", encoding="utf-8")
    client = MagicMock()
    client.config = {"cert": "tls.crt"}
    client.config_path = toml
    assert _pulp_registry_credentials(client) == ("123|svc-account", "registry-token")


def test_build_pulp_destination_registry_config_uses_secret_dir_files(tmp_path) -> None:
    config_dir = tmp_path / "pulp-access"
    config_dir.mkdir()
    toml = config_dir / "cli.toml"
    toml.write_text('[cli]\ncert = "./tls.crt"\n', encoding="utf-8")
    (config_dir / "username").write_text("u", encoding="utf-8")
    (config_dir / "password").write_text("p", encoding="utf-8")
    client = MagicMock()
    client.config = {"cert": "tls.crt"}
    client.config_path = toml
    dest = "packages.redhat.com/ns/oci/build:latest"
    quay_only = tmp_path / "quay.json"
    quay_only.write_text('{"auths":{"quay.io":{"auth":"q"}}}', encoding="utf-8")
    with patch(
        "pulp_tool.utils.oras_publish.select_oci_auth_registry_config_path",
        return_value=str(quay_only),
    ):
        path, flags = build_pulp_destination_registry_config(client, dest)
    data = json.loads(open(path, encoding="utf-8").read())
    assert data["auths"]["packages.redhat.com"] == {}
    assert flags == ["--to-username", "u", "--to-password", "p"]


def test_build_pulp_destination_registry_config_ignores_select_without_dest_host(tmp_path) -> None:
    client = MagicMock()
    client.config = {"cert": "/tls.crt"}
    client.config_path = None
    dest = "packages.redhat.com/ns/oci/build:latest"
    quay_only = tmp_path / "quay.json"
    quay_only.write_text('{"auths":{"quay.io":{"auth":"q"}}}', encoding="utf-8")
    with patch(
        "pulp_tool.utils.oras_publish.select_oci_auth_registry_config_path",
        return_value=str(quay_only),
    ):
        path, flags = build_pulp_destination_registry_config(client, dest)
    data = json.loads(open(path, encoding="utf-8").read())
    assert data["auths"]["packages.redhat.com"] == {}
    assert flags == []


def test_build_pulp_destination_registry_config_cert_only_when_select_fails() -> None:
    client = MagicMock()
    client.config = {"cert": "/tls.crt", "client_id": "id", "client_secret": "secret"}
    client.config_path = None
    dest = "registry.example.com/ns/oci/build:latest"
    with (
        patch(
            "pulp_tool.utils.oras_publish.select_oci_auth_registry_config_path",
            side_effect=OrasPublishError("missing"),
        ),
        patch("pulp_tool.utils.pulp_container_oci.logger") as mock_log,
    ):
        path, flags = build_pulp_destination_registry_config(client, dest)
    mock_log.warning.assert_called()
    data = json.loads(open(path, encoding="utf-8").read())
    assert data["auths"]["registry.example.com"] == {}
    assert flags == []


def test_build_pulp_cp_registry_config_for_ref_from_side() -> None:
    from pulp_tool.utils.pulp_container_oci import build_pulp_cp_registry_config_for_ref

    client = MagicMock()
    client.config = {"base_url": "https://packages.redhat.com", "username": "u", "password": "p"}
    client.config_path = None
    client.cert = None
    source = "packages.redhat.com/ns/oci/b@sha256:abc"
    path, flags = build_pulp_cp_registry_config_for_ref(client, source, side="from")
    assert path
    assert flags == []
    Path(path).unlink(missing_ok=True)


def test_pulp_registry_oras_source_flags_with_creds() -> None:
    from pulp_tool.utils.pulp_container_oci import pulp_registry_oras_source_flags

    client = MagicMock()
    client.config = {"username": "u", "password": "p"}
    assert pulp_registry_oras_source_flags(client) == [
        "--from-username",
        "u",
        "--from-password",
        "p",
    ]


def test_pulp_registry_oras_source_flags_empty_without_password_creds() -> None:
    from pulp_tool.utils.pulp_container_oci import pulp_registry_oras_source_flags

    client = MagicMock()
    client.config = {"cert": "/tls.crt"}
    client.config_path = None
    assert pulp_registry_oras_source_flags(client) == []


def test_build_pulp_cp_registry_config_to_side_uses_tag_ref() -> None:
    from pulp_tool.utils.pulp_container_oci import build_pulp_cp_registry_config_for_ref

    client = MagicMock()
    client.config = {"base_url": "https://packages.redhat.com", "username": "u", "password": "p"}
    client.config_path = None
    client.cert = None
    path, flags = build_pulp_cp_registry_config_for_ref(
        client,
        "packages.redhat.com/ns/oci/bid:latest",
        side="to",
    )
    assert path
    assert flags == ["--to-username", "u", "--to-password", "p"]
    Path(path).unlink(missing_ok=True)


def test_pulp_registry_credentials_skip_inline_basic_when_oauth_configured() -> None:
    from pulp_tool.utils.pulp_container_oci import _pulp_registry_credentials

    client = MagicMock()
    client.config = {
        "client_id": "api-id",
        "client_secret": "api-secret",
        "username": "content-user",
        "password": "content-pass",
    }
    client.config_path = None
    assert _pulp_registry_credentials(client) is None


def test_pulp_registry_credential_source_secret_files(tmp_path) -> None:
    from pulp_tool.utils.pulp_container_oci import pulp_registry_credential_source

    config_dir = tmp_path / "pulp-access"
    config_dir.mkdir()
    toml = config_dir / "cli.toml"
    toml.write_text("[cli]\nclient_id = 'x'\nclient_secret = 'y'\n", encoding="utf-8")
    (config_dir / "username").write_text("terms-user", encoding="utf-8")
    (config_dir / "password").write_text("terms-pass", encoding="utf-8")
    client = MagicMock()
    client.config = {"client_id": "x", "client_secret": "y"}
    client.config_path = toml
    assert pulp_registry_credential_source(client) == "secret_files"


def test_pulp_registry_credential_source_variants(tmp_path) -> None:
    from pulp_tool.utils.pulp_container_oci import pulp_registry_credential_source

    oauth_client = MagicMock()
    oauth_client.config = {"client_id": "a", "client_secret": "b"}
    oauth_client.config_path = None
    assert pulp_registry_credential_source(oauth_client) == "none"

    source_toml = tmp_path / "source.toml"
    source_toml.write_text('[cli]\nusername = "su"\npassword = "sp"\n', encoding="utf-8")
    inline_client = MagicMock()
    inline_client.config = {"username": "iu", "password": "ip"}
    inline_client.config_path = None
    assert pulp_registry_credential_source(inline_client, extra_config_paths=[str(source_toml)]) == "source_config_toml"

    dest_toml = tmp_path / "dest.toml"
    dest_toml.write_text('[cli]\nusername = "du"\npassword = "dp"\n', encoding="utf-8")
    dest_client = MagicMock()
    dest_client.config = {}
    dest_client.config_path = dest_toml
    assert pulp_registry_credential_source(dest_client) == "dest_toml"
    assert pulp_registry_credential_source(inline_client) == "inline_cli"


def test_pulp_registry_credentials_from_secret_files_delegate(tmp_path) -> None:
    from pulp_tool.utils.pulp_container_oci import pulp_registry_credentials_from_secret_files

    config_dir = tmp_path / "access"
    config_dir.mkdir()
    (config_dir / "username").write_text("u", encoding="utf-8")
    (config_dir / "password").write_text("p", encoding="utf-8")
    client = MagicMock()
    client.config_path = config_dir / "cli.toml"
    assert pulp_registry_credentials_from_secret_files(client) == ("u", "p")


def test_destination_registry_credentials_use_config_parent_only(tmp_path, monkeypatch) -> None:
    from pulp_tool.utils import pulp_container_oci as oci
    from pulp_tool.utils.pulp_container_oci import (
        _pulp_registry_credentials,
        _pulp_registry_credentials_for_destination,
    )

    mount = tmp_path / "mount"
    copied = tmp_path / "copied"
    mount.mkdir()
    copied.mkdir()
    (mount / "username").write_text("mount-user", encoding="utf-8")
    (mount / "password").write_text("mount-pass", encoding="utf-8")
    (copied / "username").write_text("dest-user", encoding="utf-8")
    (copied / "password").write_text("dest-pass", encoding="utf-8")
    monkeypatch.setattr(oci, "_KONFLUX_PULP_ACCESS_MOUNT_DIRS", (mount,))
    client = MagicMock()
    client.config = {}
    client.config_path = copied / "cli.toml"
    assert _pulp_registry_credentials_for_destination(client) == ("dest-user", "dest-pass")
    assert _pulp_registry_credentials(client) == ("dest-user", "dest-pass")


def test_log_pulp_registry_oras_auth_diagnostics_includes_secret_dir(tmp_path, caplog) -> None:
    import logging

    from pulp_tool.utils.pulp_container_oci import log_pulp_registry_oras_auth_diagnostics

    caplog.set_level(logging.WARNING)
    config_dir = tmp_path / "access"
    config_dir.mkdir()
    (config_dir / "username").write_text("terms-user-long", encoding="utf-8")
    (config_dir / "password").write_text("terms-pass", encoding="utf-8")
    client = MagicMock()
    client.config = {}
    client.config_path = config_dir / "cli.toml"
    log_pulp_registry_oras_auth_diagnostics(client, operation="unit-test")
    assert any("registry_credential_dir=" in rec.message for rec in caplog.records)
    assert any("registry_username_hint=terms-us" in rec.message for rec in caplog.records)


def test_registry_config_auth_hosts_present_both(tmp_path) -> None:
    import base64
    import json

    from pulp_tool.utils.pulp_container_oci import _registry_config_auth_hosts_present

    token = base64.b64encode(b"u:p").decode()
    body = {
        "auths": {
            "packages.redhat.com": {"auth": token},
            "packages.redhat.com:443": {"auth": token},
        }
    }
    path = tmp_path / "reg.json"
    path.write_text(json.dumps(body), encoding="utf-8")
    assert _registry_config_auth_hosts_present(str(path), "packages.redhat.com") == "both"
    assert _registry_config_auth_hosts_present(str(path), "") == "unknown"
    assert _registry_config_auth_hosts_present(str(path), "packages.redhat.com:443") == "host_only"
    host_only = {"auths": {"packages.redhat.com": {"auth": token}}}
    path.write_text(json.dumps(host_only), encoding="utf-8")
    assert _registry_config_auth_hosts_present(str(path), "packages.redhat.com") == "host_only"
    port_only = {"auths": {"packages.redhat.com:443": {"auth": token}}}
    path.write_text(json.dumps(port_only), encoding="utf-8")
    assert _registry_config_auth_hosts_present(str(path), "packages.redhat.com") == "host_443_only"
    assert _registry_config_auth_hosts_present(str(path), "other.example.com") == "none"


def test_pulp_registry_credential_secret_dir_returns_path(tmp_path) -> None:
    from pulp_tool.utils.pulp_container_oci import pulp_registry_credential_secret_dir

    config_dir = tmp_path / "access"
    config_dir.mkdir()
    (config_dir / "username").write_text("u", encoding="utf-8")
    (config_dir / "password").write_text("p", encoding="utf-8")
    client = MagicMock()
    client.config_path = config_dir / "cli.toml"
    assert pulp_registry_credential_secret_dir(client) == config_dir.resolve()
    assert pulp_registry_credential_secret_dir(MagicMock(config_path=None)) is None


def test_log_pulp_registry_push_authorization_hint(caplog) -> None:
    import logging

    from pulp_tool.utils.pulp_container_oci import log_pulp_registry_push_authorization_hint

    caplog.set_level(logging.ERROR)
    client = MagicMock()
    client.config_path = None
    log_pulp_registry_push_authorization_hint(
        client,
        "packages.redhat.com/ns/oci/bid:latest",
    )
    assert any("pulp-access-controller" in rec.message for rec in caplog.records)


def test_ensure_container_push_repository_skips_when_exists() -> None:
    client = MagicMock()
    with patch(
        "tests.support.container_push_repository._get_container_resource",
        return_value={"pulp_href": "/repo/"},
    ):
        ensure_container_push_repository_best_effort(client, "ns/oci/bid")
    client._create_repository.assert_not_called()


def test_ensure_container_push_repository_logs_on_api_failure() -> None:
    client = MagicMock()
    with (
        patch("tests.support.container_push_repository._get_container_resource", return_value=None),
        patch(
            "tests.support.container_push_repository.create_container_push_repository",
            side_effect=PulpContainerOciError("disallowed"),
        ),
    ):
        ensure_container_push_repository_best_effort(client, "ns/oci/bid")


def test_log_diagnostics_destination_only_oauth_reports_none(caplog) -> None:
    import logging

    from pulp_tool.utils.pulp_container_oci import log_pulp_registry_oras_auth_diagnostics

    caplog.set_level(logging.WARNING)
    client = MagicMock()
    client.config = {"client_id": "a", "client_secret": "b"}
    client.config_path = None
    log_pulp_registry_oras_auth_diagnostics(client, operation="dest", destination_only=True)
    assert any("credential_source=none" in rec.message for rec in caplog.records)


def test_pulp_registry_credentials_uses_extra_config_toml(tmp_path) -> None:
    from pulp_tool.utils.pulp_container_oci import _pulp_registry_credentials

    source_toml = tmp_path / "source.toml"
    source_toml.write_text('[cli]\nusername = "su"\npassword = "sp"\n', encoding="utf-8")
    client = MagicMock()
    client.config = {}
    client.config_path = None
    assert _pulp_registry_credentials(client, extra_config_paths=[str(source_toml)]) == ("su", "sp")


def test_log_diagnostics_includes_auth_hosts_from_registry_config(tmp_path, caplog) -> None:
    import base64
    import json
    import logging

    from pulp_tool.utils.pulp_container_oci import log_pulp_registry_oras_auth_diagnostics

    caplog.set_level(logging.WARNING)
    token = base64.b64encode(b"u:p").decode()
    reg_path = tmp_path / "reg.json"
    reg_path.write_text(
        json.dumps({"auths": {"packages.redhat.com": {"auth": token}}}),
        encoding="utf-8",
    )
    client = MagicMock()
    client.config = {}
    client.config_path = None
    log_pulp_registry_oras_auth_diagnostics(
        client,
        operation="with-config",
        registry_config_path=str(reg_path),
        destination_registry_host="packages.redhat.com",
    )
    assert any("registry_auth_hosts_present=host_only" in rec.message for rec in caplog.records)


def test_build_pulp_cp_registry_config_without_creds_or_cert() -> None:
    from pulp_tool.utils.pulp_container_oci import build_pulp_cp_registry_config_for_ref

    client = MagicMock()
    client.config = {"base_url": "https://packages.redhat.com"}
    client.config_path = None
    client.cert = None
    path, flags = build_pulp_cp_registry_config_for_ref(
        client,
        "packages.redhat.com/ns/oci/bid:latest",
        side="to",
    )
    assert path is None and flags == []


def test_build_pulp_cp_registry_config_cert_only_without_basic_auth() -> None:
    from pulp_tool.utils.pulp_container_oci import build_pulp_cp_registry_config_for_ref

    client = MagicMock()
    client.config = {"base_url": "https://packages.redhat.com", "cert": "/tls.crt"}
    client.config_path = None
    path, flags = build_pulp_cp_registry_config_for_ref(
        client,
        "packages.redhat.com/ns/oci/bid:latest",
        side="to",
    )
    assert path
    assert flags == []
    Path(path).unlink(missing_ok=True)


def test_build_pulp_cp_registry_config_skips_non_pulp_host() -> None:
    from pulp_tool.utils.pulp_container_oci import build_pulp_cp_registry_config_for_ref

    client = MagicMock()
    client.config = {"base_url": "https://example.com", "username": "u", "password": "p"}
    path, flags = build_pulp_cp_registry_config_for_ref(client, "quay.io/ns/r@sha256:x", side="to")
    assert path is None and flags == []


def test_pulp_registry_oras_destination_flags_basic() -> None:
    client = MagicMock()
    client.config = {"username": "u", "password": "p"}
    assert pulp_registry_oras_destination_flags(client) == ["--to-username", "u", "--to-password", "p"]


def test_pulp_registry_oras_destination_flags_empty_without_password_creds() -> None:
    client = MagicMock()
    client.config = {"cert": "/tls.crt"}
    client.config_path = None
    assert pulp_registry_oras_destination_flags(client) == []


def test_get_container_resource_delegates_to_pulp_api() -> None:
    from pulp_tool.utils.pulp_container_oci import _get_container_resource

    client = MagicMock()
    response = httpx.Response(200, json={"results": [{"pulp_href": "/repo/x/"}]})
    with patch(
        "pulp_tool.api.pulp_client.repository.get_single_resource_by_name",
        return_value=response,
    ) as mock_get:
        row = _get_container_resource(client, "api/v3/repositories/container/container-push/", "ns+bid")
    mock_get.assert_called_once_with(client, "api/v3/repositories/container/container-push/", "ns+bid")
    assert row and row["pulp_href"] == "/repo/x/"


def test_first_result_handles_shapes() -> None:
    assert _first_result(httpx.Response(404)) is None
    assert _first_result(httpx.Response(200, content=b"not json")) is None
    assert _first_result(httpx.Response(200, json={"results": []})) is None
    row = _first_result(httpx.Response(200, json={"results": [{"pulp_href": "/x/"}]}))
    assert row and row["pulp_href"] == "/x/"


def test_create_repository_uses_existing_on_uniqueness_error() -> None:
    client = MagicMock()
    response = httpx.Response(400, text="name uniqueness")
    http_err = PulpToolHTTPError("fail", response=response)
    client._create_repository.side_effect = http_err
    with patch(
        "tests.support.container_push_repository._is_distribution_uniqueness_error",
        return_value=True,
    ):
        with patch(
            "tests.support.container_push_repository._get_container_resource",
            return_value={"pulp_href": "/repo/1/"},
        ):
            href = create_container_push_repository(client, "ns+bid")
    assert href == "/repo/1/"


def test_create_repository_http_error_wrapped() -> None:
    client = MagicMock()
    response = httpx.Response(500, text="boom")
    client._create_repository.side_effect = PulpToolHTTPError("fail", response=response)
    with pytest.raises(PulpContainerOciError, match="Failed to create"):
        create_container_push_repository(client, "ns+bid")


def test_create_repository_returns_immediate_href() -> None:
    client = MagicMock()
    client._create_repository.return_value = httpx.Response(
        201,
        json={"pulp_href": "/pulp/api/v3/repositories/container/container-push/abc/"},
    )
    href = create_container_push_repository(client, "ns+bid")
    assert href == "/pulp/api/v3/repositories/container/container-push/abc/"


def test_create_repository_via_task() -> None:
    client = MagicMock()
    client._create_repository.return_value = httpx.Response(202, json={"task": "/tasks/1/"})
    client.wait_for_finished_task.return_value = MagicMock(
        created_resources=["/pulp/api/v3/repositories/container/container-push/abc/"]
    )
    href = create_container_push_repository(client, "ns+bid")
    assert "container-push" in href


def test_create_repository_unexpected_response() -> None:
    client = MagicMock()
    client._create_repository.return_value = httpx.Response(200, json={})
    with pytest.raises(PulpContainerOciError, match="Unexpected create"):
        create_container_push_repository(client, "ns+bid")


def test_create_distribution_existing_on_uniqueness() -> None:
    client = MagicMock()
    response = httpx.Response(400, text="name uniqueness")
    client._create_distribution.side_effect = PulpToolHTTPError("fail", response=response)
    with patch(
        "pulp_tool.utils.pulp_container_oci._is_distribution_uniqueness_error",
        return_value=True,
    ):
        with patch(
            "pulp_tool.utils.pulp_container_oci._get_container_resource",
            return_value={"pulp_href": "/dist/"},
        ):
            _create_container_distribution(client, "n", "n")


def test_create_distribution_waits_for_task() -> None:
    client = MagicMock()
    client._create_distribution.return_value = httpx.Response(202, json={"task": "/tasks/2/"})
    with patch("pulp_tool.utils.pulp_container_oci.wait_for_successful_task") as mock_wait:
        _create_container_distribution(client, "n", "n")
    mock_wait.assert_called_once()


def test_get_container_distribution_uses_api_name_only() -> None:
    from pulp_tool.utils.pulp_container_oci import _get_container_distribution

    client = MagicMock()
    distro = {"pulp_href": "/dist/", "base_path": "ns/bid"}
    with (
        patch(
            "pulp_tool.utils.pulp_container_oci._get_container_resource",
            return_value=distro,
        ) as mock_get,
        patch(
            "pulp_tool.utils.pulp_container_oci._get_container_resource_by_query",
        ) as mock_query,
    ):
        row = _get_container_distribution(client, "ns/bid")
    mock_get.assert_called_once_with(
        client,
        "api/v3/distributions/container/container/",
        "ns__bid",
    )
    mock_query.assert_not_called()
    assert row == distro


def test_ensure_distribution_missing_after_create() -> None:
    client = MagicMock()
    client.config = {"base_url": "https://example.com"}
    with (
        patch(
            "pulp_tool.utils.pulp_container_oci._get_container_distribution",
            side_effect=[None, None],
        ),
        patch("pulp_tool.utils.pulp_container_oci._create_container_distribution"),
        pytest.raises(PulpContainerOciError, match="not found after create"),
    ):
        ensure_container_push_oci_storage(client, "ns/bid")


def test_delete_pulp_href_checks_response() -> None:
    from pulp_tool.exceptions import PulpToolHTTPError

    client = MagicMock()
    client.config = {"base_url": "https://example.com"}
    bad_response = httpx.Response(500, text="err")
    client.session.delete.return_value = bad_response
    client.timeout = 30
    client.request_params = {}
    client._check_response.side_effect = PulpToolHTTPError("delete Pulp resource", response=bad_response)
    with pytest.raises(PulpToolHTTPError):
        _delete_pulp_href(client, "/pulp/api/v3/foo/")


def test_registry_host_unparseable_base_url() -> None:
    with pytest.raises(PulpContainerOciError, match="Could not derive"):
        _registry_host_from_cli_config({"base_url": "https://"})


def test_write_pulp_registry_auth_uses_cert_without_password() -> None:
    client = MagicMock()
    client.config = {"cert": "/tls.crt"}
    client.config_path = None
    path = write_pulp_registry_auth_config(client, "registry.example.com")
    data = json.loads(open(path, encoding="utf-8").read())
    assert data["auths"]["registry.example.com"] == {}


def test_create_repository_task_without_created_resource() -> None:
    client = MagicMock()
    client._create_repository.return_value = httpx.Response(202, json={"task": "/tasks/1/"})
    client.wait_for_finished_task.return_value = MagicMock(created_resources=[])
    with pytest.raises(PulpContainerOciError, match="did not create a repository"):
        create_container_push_repository(client, "ns+bid")


def test_create_distribution_http_error_wrapped() -> None:
    client = MagicMock()
    response = httpx.Response(500, text="boom")
    client._create_distribution.side_effect = PulpToolHTTPError("fail", response=response)
    with pytest.raises(PulpContainerOciError, match="Failed to create container distribution"):
        _create_container_distribution(client, "n", "n")


def test_delete_pulp_href_noop_on_empty() -> None:
    client = MagicMock()
    _delete_pulp_href(client, "")
    client.session.delete.assert_not_called()


def test_container_resource_name_for_cleanup() -> None:
    from pulp_tool.utils.pulp_container_oci import container_resource_name_for_cleanup

    assert container_resource_name_for_cleanup("ns", "bid") == "ns/oci/bid"


def test_get_container_push_repository_tries_api_name() -> None:
    from pulp_tool.utils.pulp_container_oci import _get_container_push_repository

    client = MagicMock()
    path = "my-ns/oci/build-1"
    with patch(
        "pulp_tool.utils.pulp_container_oci._get_container_resource",
        side_effect=[None, {"pulp_href": "/repo/"}],
    ) as mock_get:
        row = _get_container_push_repository(client, path)
    assert row and row["pulp_href"] == "/repo/"
    assert mock_get.call_count == 2


def test_get_container_push_repository_returns_none_when_names_miss() -> None:
    from pulp_tool.utils.pulp_container_oci import _get_container_push_repository

    client = MagicMock()
    path = "my-ns/oci/build-1"
    with (
        patch(
            "pulp_tool.utils.pulp_container_oci._get_container_resource",
            side_effect=[None, None],
        ),
        patch(
            "pulp_tool.utils.pulp_container_oci._get_container_resource_by_query",
        ) as mock_query,
    ):
        row = _get_container_push_repository(client, path)
    assert row is None
    mock_query.assert_not_called()


def test_unsupported_container_filter_response_only_for_invalid_filter_400() -> None:
    from pulp_tool.utils.pulp_container_oci import _unsupported_container_filter_response

    assert not _unsupported_container_filter_response(httpx.Response(404))
    assert _unsupported_container_filter_response(
        httpx.Response(400, json={"errors": ["Invalid Filter: 'base_path'"]}),
    )
    assert not _unsupported_container_filter_response(httpx.Response(400, text="bad request"))


def test_get_container_resource_by_query_ignores_unsupported_filter() -> None:
    from pulp_tool.utils.pulp_container_oci import _get_container_resource_by_query

    client = MagicMock()
    client._url.return_value = "https://example.com/api/v3/foo/"
    client.timeout = 30
    client.request_params = {}
    client.session.get.return_value = httpx.Response(
        400,
        json={"errors": ["Invalid Filter: 'base_path'"]},
    )
    assert _get_container_resource_by_query(client, "api/v3/foo/", "base_path", "ns/oci/bid") is None
    client._check_response.assert_not_called()


def test_destroy_container_push_oci_storage() -> None:
    client = MagicMock()
    client.config = {"base_url": "https://example.com"}
    client.session.delete.return_value = httpx.Response(202)
    client.timeout = 30
    client.request_params = {}
    registry_path = "ns/bid"
    with (
        patch(
            "pulp_tool.utils.pulp_container_oci._get_container_distribution",
            return_value={"pulp_href": "/dist/1/"},
        ),
        patch(
            "pulp_tool.utils.pulp_container_oci._get_container_push_repository",
            return_value={"pulp_href": "/repo/1/"},
        ),
    ):
        destroy_container_push_oci_storage(client, registry_path)
    assert client.session.delete.call_count == 2
