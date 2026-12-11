"""Unit tests for e2e GPG signing helpers."""

from __future__ import annotations

import sys
from pathlib import Path

E2E_DIR = Path(__file__).resolve().parents[2] / "e2e"
sys.path.insert(0, str(E2E_DIR))

from gpg_sign_rpm import (  # noqa: E402
    GPG_KEY_EMAIL,
    GPG_KEY_REAL_NAME,
    gpg_user_id,
    openpgp_sign_id_from_colons,
    rpmsign_openpgp_defines,
)


def test_gpg_user_id_format() -> None:
    assert gpg_user_id() == f"{GPG_KEY_REAL_NAME} <{GPG_KEY_EMAIL}>"


def test_openpgp_sign_id_from_colons_parses_fpr() -> None:
    sample = "\n".join(
        [
            "sec:-:2048:1:ABC:u:::scESC:::+:::23:::0:",
            "fpr:::::::::ABCDEF0123456789ABCDEF0123456789ABCDEF01:",
            "uid:-:::::::::pulp-tool e2e <pulp-tool-e2e@example.invalid>:::",
        ]
    )
    assert openpgp_sign_id_from_colons(sample) == "ABCDEF0123456789ABCDEF0123456789ABCDEF01"


def test_openpgp_sign_id_from_colons_missing() -> None:
    assert openpgp_sign_id_from_colons("uid:-::::\n") is None


def test_rpmsign_openpgp_defines_use_rpm6_sign_cmd(tmp_path: Path) -> None:
    home = tmp_path / "gpg-home"
    home.mkdir()
    defines = rpmsign_openpgp_defines(gnupg_home=home, openpgp_sign_id="AB" * 20)
    flat = " ".join(defines)
    assert "__gpg_sign_cmd()" in flat
    assert "_openpgp_sign_id" in flat
    assert "_gpg_path" in flat
    assert "_gpgbin" not in flat
    assert "_gpg_name" not in flat
