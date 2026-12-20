"""Pinned local container artifacts; planning never contacts a runtime."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
import tarfile
from typing import Any, Mapping

from ..binaries import file_sha256
from .base import ProvisioningError


def resolve_local_file(source: Any, catalogue: str) -> Path:
    """Resolve a local artifact path from a catalogue without reading the file."""
    if not isinstance(source, str) or not source or "://" in source:
        raise ValueError("Container artifact source must be a local file path.")
    path = Path(source).expanduser()
    if not path.is_absolute():
        if catalogue.startswith("builtin://"):
            # Packaged catalogues take local paths from variables, so resolve them
            # as command-line paths.
            path = Path.cwd() / path
        elif "://" in catalogue:
            raise ValueError("A remote catalogue needs absolute local container paths.")
        else:
            path = Path(catalogue).resolve().parent / path
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"Container source must be an ordinary file: {path}")
    return path.resolve()


def pin_local_file(
    value: Any, catalogue: str, *, extra: tuple[str, ...] = ()
) -> dict[str, Any]:
    if not isinstance(value, dict) or value.keys() - {"source", "sha256", *extra}:
        raise ValueError(
            "Local container sources need source and optional sha256 fields."
        )
    path = resolve_local_file(value.get("source"), catalogue)
    actual = file_sha256(path)
    expected = value.get("sha256") or actual
    if not isinstance(expected, str) or not re.fullmatch(r"[0-9a-f]{64}", expected):
        raise ValueError("Container source sha256 must be a lowercase SHA-256.")
    if actual != expected:
        raise ValueError("Container source SHA-256 does not match the pinned checksum.")
    return {**value, "source": str(path), "sha256": actual}


def verify_local_file(value: Mapping[str, Any]) -> Path:
    path = Path(value["source"])
    if path.is_symlink() or not path.is_file() or file_sha256(path) != value["sha256"]:
        raise ProvisioningError("Container source is missing or changed after planning.")
    return path


def pin_docker_archive(
    value: Any, catalogue: str, *, single_image: bool = False
) -> dict[str, Any]:
    result = pin_local_file(value, catalogue, extra=("image", "image_id"))
    selector = result.get("image")
    if selector is not None and (not isinstance(selector, str) or not selector):
        raise ValueError("Archive image must be a nonempty tag or image ID.")
    try:
        with tarfile.open(result["source"], "r:*") as archive:

            def read_member(name: str) -> bytes:
                member = archive.getmember(name)
                if not member.isfile() or member.size > 16 * 1024 * 1024:
                    raise ValueError("Invalid Docker archive metadata member.")
                stream = archive.extractfile(member)
                if stream is None:
                    raise ValueError("Missing Docker archive metadata.")
                with stream:
                    return stream.read()

            manifest = json.loads(read_member("manifest.json"))
            if not isinstance(manifest, list) or not manifest:
                raise ValueError("Docker archive manifest must list at least one image.")
            images = []
            for item in manifest:
                if not isinstance(item, dict) or not isinstance(item.get("Config"), str):
                    raise ValueError("Invalid Docker archive manifest entry.")
                image_id = (
                    "sha256:" + hashlib.sha256(read_member(item["Config"])).hexdigest()
                )
                tags = item.get("RepoTags") or []
                if not isinstance(tags, list) or any(
                    not isinstance(tag, str) for tag in tags
                ):
                    raise ValueError("Invalid Docker archive image tags.")
                images.append((image_id, tags))
            if single_image and len({image_id for image_id, _ in images}) != 1:
                raise ValueError(
                    "SIF builds require a Docker archive containing one image."
                )
            selected = {
                image_id
                for image_id, tags in images
                if selector is None or selector == image_id or selector in tags
            }
            if len(selected) != 1:
                raise ValueError(
                    "Select exactly one Docker archive image using archive.image."
                )
            result["image_id"] = selected.pop()
    except (tarfile.TarError, KeyError, OSError, json.JSONDecodeError) as error:
        raise ValueError(f"Cannot read Docker save archive: {error}") from error
    return result
