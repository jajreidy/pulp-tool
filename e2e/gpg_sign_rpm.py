"""Create a test GPG keyring and sign RPMs for ``pull --verify-rpm-gpg`` e2e."""

from __future__ import annotations

import os
import shutil
import subprocess
import textwrap
from pathlib import Path

GPG_KEY_REAL_NAME = "pulp-tool e2e"
GPG_KEY_EMAIL = "pulp-tool-e2e@example.invalid"

# RPM 6 parametric macro (overrides UBI rpm 4.x legacy ``%__gpg_sign_cmd %{__gpg} gpg ...``).
_RPM6_GPG_SIGN_CMD_MACRO = (
    "%__gpg_sign_cmd() %{shescape:%{__gpg}} "
    "--no-verbose --no-armor --no-secmem-warning "
    "%{?_gpg_path:--homedir %{shescape:%{_gpg_path}}} "
    "%{?_gpg_digest_algo:--digest-algo=%{_gpg_digest_algo}} "
    "%{?_gpg_sign_cmd_extra_args} "
    "%{?_openpgp_sign_id:-u %{shescape:%{_openpgp_sign_id}}} "
    "-sbo %{shescape:%{2}} -- %{shescape:%{1}}"
)


def rpmsign_e2e_config_defines() -> list[str]:
    """Extra defines when the e2e image bundles Fedora RPM 6 config under ``/opt/rpmsign/rpm``."""
    if Path("/opt/rpmsign/rpm/macros").is_file():
        return ["--define", "_rpmconfigdir /opt/rpmsign/rpm"]
    return []


def rpmsign_openpgp_defines(*, gnupg_home: Path, openpgp_sign_id: str) -> list[str]:
    """``rpmsign --addsign`` RPM macro defines for non-interactive OpenPGP signing (RPM 6)."""
    return [
        *rpmsign_e2e_config_defines(),
        "--define",
        "_signature gpg",
        "--define",
        "_openpgp_sign gpg",
        "--define",
        f"_openpgp_sign_id {openpgp_sign_id}",
        "--define",
        f"_gpg_path {gnupg_home.resolve()}",
        "--define",
        "_gpg_sign_cmd_extra_args --batch --pinentry-mode loopback",
        "--define",
        _RPM6_GPG_SIGN_CMD_MACRO,
    ]


def gpg_user_id() -> str:
    """User-id string for ``rpm --define _gpg_name`` (must match ``gpg --list-keys``)."""
    return f"{GPG_KEY_REAL_NAME} <{GPG_KEY_EMAIL}>"


def openpgp_sign_id_from_colons(stdout: str) -> str | None:
    """First ``fpr:`` fingerprint from ``gpg --list-*-keys --with-colons`` output."""
    for line in stdout.splitlines():
        if not line.startswith("fpr:"):
            continue
        parts = line.split(":")
        if len(parts) > 9 and parts[9]:
            return parts[9]
    return None


def gpg_openpgp_sign_id(gnupg_home: Path) -> str:
    """OpenPGP key fingerprint for RPM 6 ``%_openpgp_sign_id`` / ``rpmsign --addsign``."""
    result = subprocess.run(
        [
            "gpg",
            "--homedir",
            str(gnupg_home),
            "--list-secret-keys",
            "--with-colons",
            GPG_KEY_EMAIL,
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    fingerprint = openpgp_sign_id_from_colons(result.stdout)
    if fingerprint:
        return fingerprint
    detail = (result.stderr or result.stdout or "").strip()
    raise RuntimeError(
        f"GPG fingerprint for {GPG_KEY_EMAIL} not found under {gnupg_home}"
        + (f": {detail}" if detail else "")
    )


def _gpg_has_secret_key(gnupg_home: Path) -> bool:
    if not gnupg_home.is_dir():
        return False
    result = subprocess.run(
        [
            "gpg",
            "--homedir",
            str(gnupg_home),
            "--list-secret-keys",
            "--with-colons",
            GPG_KEY_EMAIL,
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    return any(line.startswith("sec:") for line in result.stdout.splitlines())


def _secure_gnupg_home(gnupg_home: Path) -> None:
    """GnuPG refuses to use secret keys when the homedir is group/world accessible."""
    gnupg_home.mkdir(parents=True, exist_ok=True)
    os.chmod(gnupg_home, 0o700)


def ensure_gpg_keyring(gnupg_home: Path) -> None:
    """Create a passwordless test key under ``gnupg_home`` if one is not already present."""
    _secure_gnupg_home(gnupg_home)
    if _gpg_has_secret_key(gnupg_home):
        return

    batch = textwrap.dedent(
        f"""
        Key-Type: RSA
        Key-Length: 2048
        Subkey-Type: RSA
        Subkey-Length: 2048
        Name-Real: {GPG_KEY_REAL_NAME}
        Name-Email: {GPG_KEY_EMAIL}
        Expire-Date: 0
        %no-protection
        %commit
        """
    ).strip()
    subprocess.run(
        ["gpg", "--batch", "--homedir", str(gnupg_home), "--gen-key"],
        input=f"{batch}\n",
        text=True,
        check=True,
        capture_output=True,
    )
    if not _gpg_has_secret_key(gnupg_home):
        raise RuntimeError(f"GPG key generation failed under {gnupg_home}")


def sign_rpm(rpm_path: Path, gnupg_home: Path) -> None:
    """Sign ``rpm_path`` in place using the e2e test key in ``gnupg_home``."""
    rpm_path = rpm_path.resolve()
    if not rpm_path.is_file():
        raise FileNotFoundError(f"RPM not found for signing: {rpm_path}")

    ensure_gpg_keyring(gnupg_home)
    _secure_gnupg_home(gnupg_home)
    env = os.environ.copy()
    env["GNUPGHOME"] = str(gnupg_home.resolve())
    env.pop("GPG_TTY", None)
    openpgp_sign_id = gpg_openpgp_sign_id(gnupg_home)
    defines = rpmsign_openpgp_defines(gnupg_home=gnupg_home, openpgp_sign_id=openpgp_sign_id)
    rpmsign = shutil.which("rpmsign")
    if rpmsign:
        cmd = [rpmsign, "--addsign", *defines, str(rpm_path)]
    else:
        cmd = ["rpm", "--addsign", *defines, str(rpm_path)]
    result = subprocess.run(cmd, env=env, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        raise RuntimeError(f"RPM signing failed ({' '.join(cmd[:2])}): {detail or 'non-zero exit'}")
