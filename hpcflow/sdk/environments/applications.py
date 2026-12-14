"""Bind application versions separately from the locked scientific dependencies."""

from __future__ import annotations

from dataclasses import dataclass
from email.parser import BytesParser
import hashlib
import os
from pathlib import Path
import re
import tempfile
from typing import TYPE_CHECKING, Any, Mapping, Sequence
from zipfile import ZipFile

import requests

from hpcflow._version import __version__ as engine_version

if TYPE_CHECKING:
    from hpcflow.sdk.app import BaseApp
    from .editable import EditableSource


def canonical_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def file_hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def wheel_metadata(path: Path) -> tuple[str, str]:
    with ZipFile(path) as archive:
        metadata_files = [
            name for name in archive.namelist() if name.endswith(".dist-info/METADATA")
        ]
        if len(metadata_files) != 1:
            raise ValueError(f"Expected one distribution in wheel {path}")
        metadata = BytesParser().parsebytes(archive.read(metadata_files[0]))
    name, version = metadata.get("Name"), metadata.get("Version")
    if not name or not version:
        raise ValueError(f"Missing distribution name/version in wheel {path}")
    return canonical_name(name), version


@dataclass(frozen=True)
class ApplicationPackage:
    package: str
    version: str
    wheel: Path | None = None
    sha256: str | None = None

    def identity(self) -> dict[str, Any]:
        return {
            "package": self.package,
            "version": self.version,
            "source": "wheel" if self.wheel else "pypi",
            **({"sha256": self.sha256} if self.wheel else {}),
        }


def select_packages(
    app: BaseApp,
    editable: Sequence[EditableSource],
    wheels: Sequence[str | Path],
) -> tuple[ApplicationPackage, ...]:
    expected = {"hpcflow": engine_version, canonical_name(app.package_name): app.version}
    overrides = {source.package for source in editable}
    candidates: dict[str, ApplicationPackage] = {}
    for wheel in wheels:
        path = Path(wheel).expanduser().resolve(strict=True)
        if not path.name.endswith("-none-any.whl"):
            raise ValueError(
                "Application wheels must be platform-independent Python wheels."
            )
        name, version = wheel_metadata(path)
        if name not in expected or version != expected[name]:
            raise ValueError(
                f"Wheel {path.name} does not match the submitting application/SDK: "
                f"expected {expected}, found {name}=={version}."
            )
        if name in overrides:
            raise ValueError(f"Choose either --wheel or --editable for {name}.")
        candidate = ApplicationPackage(name, version, path, file_hash(path))
        if name in candidates and candidates[name].sha256 != candidate.sha256:
            raise ValueError(f"Conflicting application wheels for {name}.")
        candidates[name] = candidate
    return tuple(
        candidates.get(name, ApplicationPackage(name, version))
        for name, version in sorted(expected.items())
        if name not in overrides
    )


def materialise(package: ApplicationPackage, root: Path) -> tuple[Path, dict[str, Any]]:
    """Check a supplied wheel, or fetch one exact published universal wheel."""
    if package.wheel is not None:
        if file_hash(package.wheel) != package.sha256:
            raise RuntimeError(
                f"Application wheel changed after planning: {package.wheel}"
            )
        path = package.wheel
        source = path.as_uri()
    else:
        response = requests.get(
            f"https://pypi.org/pypi/{package.package}/{package.version}/json",
            timeout=(15, 60),
        )
        response.raise_for_status()
        wheels = [
            item
            for item in response.json()["urls"]
            if item["packagetype"] == "bdist_wheel"
            and item["filename"].endswith("-none-any.whl")
            and not item.get("yanked", False)
        ]
        if len(wheels) != 1:
            raise RuntimeError(
                f"Expected one published universal wheel for {package.package}=={package.version}; "
                "supply --wheel for an unpublished release candidate."
            )
        wheel = wheels[0]
        filename, digest, source = (
            wheel["filename"],
            wheel["digests"]["sha256"],
            wheel["url"],
        )
        if (
            Path(filename).name != filename
            or not re.fullmatch(r"[a-f0-9]{64}", digest)
            or not source.startswith("https://")
        ):
            raise RuntimeError("Invalid application wheel metadata from PyPI.")
        path = root / "artifacts" / digest / filename
        if not path.exists():
            response = requests.get(source, timeout=(15, 120))
            response.raise_for_status()
            payload = response.content
            if hashlib.sha256(payload).hexdigest() != digest:
                raise RuntimeError("Application wheel checksum mismatch.")
            path.parent.mkdir(parents=True, exist_ok=True)
            with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as temporary:
                temporary.write(payload)
                temporary_path = Path(temporary.name)
            try:
                os.replace(temporary_path, path)
            finally:
                temporary_path.unlink(missing_ok=True)
        if file_hash(path) != digest:
            raise RuntimeError(f"Application wheel checksum mismatch: {path}")
    if wheel_metadata(path) != (package.package, package.version):
        raise RuntimeError(f"Application wheel identity mismatch: {path}")
    return path, {
        "package": package.package,
        "version": package.version,
        "filename": path.name,
        "sha256": file_hash(path),
        "source": source,
    }


def validate_records(
    packages: Sequence[ApplicationPackage], records: Sequence[Mapping[str, Any]]
) -> None:
    expected = {(package.package, package.version) for package in packages}
    actual = {(record.get("package"), record.get("version")) for record in records}
    if len(records) != len(expected) or actual != expected:
        raise RuntimeError(
            "Application package records do not match the managed installation."
        )
    for record in records:
        if not isinstance(record.get("sha256"), str) or not re.fullmatch(
            r"[a-f0-9]{64}", record["sha256"]
        ):
            raise RuntimeError(
                "Missing or invalid application wheel checksum in installation record."
            )
    for package in packages:
        if package.sha256 and not any(
            record.get("sha256") == package.sha256
            and record.get("package") == package.package
            for record in records
        ):
            raise RuntimeError(
                "Candidate wheel record does not match the requested wheel."
            )
