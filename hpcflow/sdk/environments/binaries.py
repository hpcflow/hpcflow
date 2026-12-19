"""Checksum-pinned binary distributions shared by application provisioners."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import tarfile
import tempfile
from typing import Any, Mapping
from urllib.parse import urlparse
from zipfile import ZipFile, is_zipfile

import requests

from .provisioners.base import ProvisioningError


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def contained_path(root: Path, reference: str) -> Path:
    """Resolve an archive-relative path without accepting cross-platform escapes."""
    path = PurePosixPath(reference.replace("\\", "/"))
    if path.is_absolute() or ".." in path.parts or ":" in str(path):
        raise ProvisioningError(
            f"Binary paths must stay inside the installation: {reference!r}"
        )
    resolved = root.joinpath(*path.parts)
    if not resolved.resolve().is_relative_to(root.resolve()):
        raise ProvisioningError("Binary path escapes the installation.")
    return resolved


def tree_sha256(root: Path) -> str:
    """Hash names, contents, executable bits and contained symbolic-link targets."""
    entries: list[tuple[str | int, ...]] = []
    for directory, dirs, files in os.walk(root, followlinks=False):
        for name in sorted([*dirs, *files]):
            path = Path(directory) / name
            if not path.resolve().is_relative_to(root.resolve()):
                raise ProvisioningError("Binary distribution contains an external link.")
            relative = path.relative_to(root).as_posix()
            if path.is_symlink():
                if not path.resolve().is_relative_to(root.resolve()):
                    raise ProvisioningError(
                        "Binary distribution contains an external symlink."
                    )
                entries.append((relative, "link", os.readlink(path)))
            elif path.is_file():
                entries.append(
                    (relative, "file", file_sha256(path), path.stat().st_mode & 0o111)
                )
            elif path.is_dir():
                entries.append((relative, "directory"))
            else:
                raise ProvisioningError(
                    "Binary distributions must contain ordinary files and directories."
                )
    return hashlib.sha256(json.dumps(sorted(entries)).encode()).hexdigest()


def prepare_binary(definition: Mapping[str, Any], catalogue: str) -> dict[str, Any]:
    """Pin a local folder/archive now, or require a checksum for a download URL."""
    result = dict(definition)
    if result.keys() - {"source", "sha256", "kind", "subdir"}:
        raise ValueError("Unknown binary distribution settings.")
    source = result.get("source")
    if not isinstance(source, str) or not source:
        raise ValueError(
            "Provide the binary distribution source path or HTTPS download URL."
        )
    if "://" in source:
        if urlparse(source).scheme != "https":
            raise ValueError("Binary downloads require HTTPS.")
        actual = None
        kind = "archive"
    else:
        path = Path(source).expanduser()
        if not path.is_absolute():
            if "://" in catalogue:
                raise ValueError(
                    "A remote catalogue needs an absolute local path or HTTPS URL."
                )
            path = Path(catalogue).resolve().parent / path
        if path.is_symlink():
            raise ValueError(
                "Provide an ordinary source directory or archive, not a symlink."
            )
        path = path.resolve()
        if not path.exists():
            raise ValueError(f"Binary source does not exist: {path}")
        source = str(path)
        kind = "directory" if path.is_dir() else "archive"
        actual = tree_sha256(path) if path.is_dir() else file_sha256(path)
    if result.get("kind", kind) != kind:
        raise ValueError("Binary source kind does not match its definition.")
    expected = result.get("sha256") or actual
    if not isinstance(expected, str) or not re.fullmatch(r"[0-9a-f]{64}", expected):
        raise ValueError(
            "HTTPS binary downloads require a pinned sha256; local sources are hashed automatically."
        )
    if actual is not None and actual != expected:
        raise ValueError("Binary source SHA-256 does not match the pinned checksum.")
    subdir = result.get("subdir", ".")
    if not isinstance(subdir, str):
        raise ValueError("Binary subdir must be a relative path.")
    contained_path(Path(tempfile.gettempdir()), subdir)
    return {"source": source, "sha256": expected, "kind": kind, "subdir": subdir}


def _archive_file(definition: Mapping[str, Any], root: Path) -> Path:
    source = definition["source"]
    if not source.startswith("https://"):
        path = Path(source)
        if file_sha256(path) != definition["sha256"]:
            raise ProvisioningError("Binary archive changed after planning.")
        return path
    cache = root / "artifacts" / "binaries"
    cache.mkdir(parents=True, exist_ok=True)
    path = cache / definition["sha256"]
    if path.exists():
        if path.is_symlink() or file_sha256(path) != definition["sha256"]:
            raise ProvisioningError("Cached binary archive checksum mismatch.")
        return path
    with tempfile.TemporaryDirectory(dir=cache, prefix="download-") as temporary:
        staged = Path(temporary) / "archive"
        with requests.get(source, stream=True, timeout=(15, 120)) as response:
            response.raise_for_status()
            with staged.open("wb") as output:
                for chunk in response.iter_content(chunk_size=1024 * 1024):
                    output.write(chunk)
        if file_sha256(staged) != definition["sha256"]:
            raise ProvisioningError("Downloaded binary archive checksum mismatch.")
        staged.replace(path)
    return path


def _extract(archive: Path, destination: Path) -> None:
    if is_zipfile(archive):
        with ZipFile(archive) as bundle:
            for member in bundle.infolist():
                contained_path(destination, member.filename)
                if (member.external_attr >> 16) & 0o170000 == 0o120000:
                    raise ProvisioningError(
                        "Symbolic links in ZIP distributions are unsupported."
                    )
            bundle.extractall(destination)
    else:
        if not hasattr(tarfile, "data_filter"):
            raise ProvisioningError(
                "Safe TAR extraction requires an updated Python installation."
            )
        with tarfile.open(archive) as bundle:
            bundle.extractall(destination, filter="data")


def verify_binary(prefix: Path, definition: Mapping[str, Any]) -> dict[str, Any]:
    """Verify the managed copy without accessing the original source or network."""
    marker = prefix / ".hpcflow-binary.json"
    if prefix.is_symlink() or marker.is_symlink():
        raise ProvisioningError("Managed binary installations must not be symlinks.")
    try:
        record = json.loads(marker.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ProvisioningError(
            "Incomplete or unrecognised binary installation."
        ) from exc
    if (
        not isinstance(record, dict)
        or record.get("source_sha256") != definition["sha256"]
    ):
        raise ProvisioningError("Binary installation does not match the pinned source.")
    if (
        (prefix / "payload").is_symlink()
        or not (prefix / "payload").is_dir()
        or tree_sha256(prefix / "payload") != record.get("tree_sha256")
    ):
        raise ProvisioningError(
            "Binary installation is missing or its contents have changed."
        )
    return record


def install_binary(
    prefix: Path, definition: Mapping[str, Any], root: Path
) -> tuple[str, dict[str, Any]]:
    if prefix.exists() or prefix.is_symlink():
        return "reused", verify_binary(prefix, definition)
    prefix.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=prefix.parent, prefix=".binary-") as temporary:
        staged = Path(temporary)
        payload = staged / "payload"
        if definition["kind"] == "directory":
            shutil.copytree(definition["source"], payload, symlinks=True)
            if tree_sha256(payload) != definition["sha256"]:
                raise ProvisioningError("Binary source directory changed after planning.")
        else:
            payload.mkdir()
            _extract(_archive_file(definition, root), payload)
        contained_path(payload, definition["subdir"])
        record = {
            "source_sha256": definition["sha256"],
            "tree_sha256": tree_sha256(payload),
        }
        (staged / ".hpcflow-binary.json").write_text(
            json.dumps(record), encoding="utf-8", newline="\n"
        )
        staged.rename(prefix)
    return "created", record
