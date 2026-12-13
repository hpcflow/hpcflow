"""Pinned UV bootstrap; never runs an installer script or changes shell profiles."""

from __future__ import annotations

from contextlib import contextmanager
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import platform
import subprocess
import tarfile
import tempfile
from typing import Iterator
from zipfile import ZipFile

import requests

UV_VERSION = "0.13.14"


def target_platform() -> str:
    system = {
        "Windows": "pc-windows-msvc",
        "Linux": "unknown-linux-gnu",
        "Darwin": "apple-darwin",
    }.get(platform.system())
    machine = {
        "AMD64": "x86_64",
        "x86_64": "x86_64",
        "aarch64": "aarch64",
        "arm64": "aarch64",
        "ARM64": "aarch64",
    }.get(platform.machine())
    if system is None or machine is None:
        raise ValueError(
            "Vendored UV does not support this platform; specify --uv-executable."
        )
    return f"{machine}-{system}"


@contextmanager
def exclusive_lock(path: Path) -> Iterator[None]:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        raise RuntimeError(
            f"Provisioning is already locked: {path}. Check for a running setup before removing a stale lock."
        ) from None
    try:
        os.write(descriptor, str(os.getpid()).encode())
        yield
    finally:
        os.close(descriptor)
        path.unlink()


def ensure_uv(root: Path, executable: str | Path | None = None) -> Path:
    """Use an explicit executable, or install the pinned official binary privately."""
    if executable is not None:
        import shutil

        found = shutil.which(str(executable))
        if found is None:
            raise ValueError(f"UV executable not found: {executable}")
        selected = Path(found).resolve()
    else:
        target = target_platform()
        directory = root / "tools" / "uv" / UV_VERSION / target
        selected = directory / ("uv.exe" if os.name == "nt" else "uv")
        with exclusive_lock(directory.with_suffix(".lock")):
            if not selected.is_file():
                metadata = json.loads(
                    (Path(__file__).parent.parent / "data/uv_releases.json").read_text(
                        encoding="utf-8"
                    )
                )
                suffix = ".zip" if "windows" in target else ".tar.gz"
                asset = f"uv-{target}{suffix}"
                response = requests.get(
                    f"https://github.com/astral-sh/uv/releases/download/{UV_VERSION}/{asset}",
                    timeout=(15, 120),
                )
                response.raise_for_status()
                payload = response.content
                if hashlib.sha256(payload).hexdigest() != metadata["sha256"][asset]:
                    raise RuntimeError("UV archive checksum mismatch; nothing installed.")
                if suffix == ".zip":
                    with ZipFile(BytesIO(payload)) as archive:
                        matches = [
                            name
                            for name in archive.namelist()
                            if Path(name).name == selected.name
                        ]
                        if len(matches) != 1:
                            raise RuntimeError(
                                "UV archive does not contain exactly one executable."
                            )
                        binary = archive.read(matches[0])
                else:
                    with tarfile.open(fileobj=BytesIO(payload), mode="r:gz") as archive:
                        members = [
                            member
                            for member in archive.getmembers()
                            if member.isfile() and Path(member.name).name == selected.name
                        ]
                        if len(members) != 1:
                            raise RuntimeError(
                                "UV archive does not contain exactly one executable."
                            )
                        stream = archive.extractfile(members[0])
                        if stream is None:
                            raise RuntimeError("Cannot read UV executable.")
                        binary = stream.read()
                directory.mkdir(parents=True, exist_ok=True)
                with tempfile.NamedTemporaryFile(
                    dir=directory, delete=False
                ) as temporary:
                    temporary.write(binary)
                    temporary_path = Path(temporary.name)
                try:
                    temporary_path.chmod(0o755)
                    os.replace(temporary_path, selected)
                finally:
                    temporary_path.unlink(missing_ok=True)
    version = subprocess.run(
        [str(selected), "--version"],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    ).stdout.split()
    if version[:2] != ["uv", UV_VERSION]:
        raise RuntimeError(
            f"Expected UV {UV_VERSION}; got {' '.join(version)}. Select a matching executable or use the vendored default."
        )
    return selected
