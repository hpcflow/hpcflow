"""Pinned native distributions: local imports, downloads and extraction boundaries."""

from io import BytesIO
from pathlib import Path
import tarfile
from unittest.mock import Mock
from zipfile import ZipFile

import pytest

from hpcflow.sdk.environments import binaries
from hpcflow.sdk.environments.provisioners import ProvisioningError


@pytest.fixture
def source(tmp_path):
    folder = tmp_path / "vendor"
    folder.mkdir()
    (folder / "runner").write_bytes(b"runner")
    (folder / "plugin").write_bytes(b"plugin")
    return folder


def test_directory_is_pinned_copied_and_reused_without_source(source, tmp_path):
    definition = binaries.prepare_binary({"source": str(source)}, "unused.yaml")
    prefix = tmp_path / "managed"
    status, report = binaries.install_binary(prefix, definition, tmp_path)
    assert status == "created"
    assert report["source_sha256"] == report["tree_sha256"]
    assert (prefix / "payload/runner").read_bytes() == b"runner"
    (source / "runner").unlink()
    assert binaries.install_binary(prefix, definition, tmp_path)[0] == "reused"
    (prefix / "payload/plugin").write_bytes(b"changed")
    with pytest.raises(ProvisioningError, match="contents have changed"):
        binaries.verify_binary(prefix, definition)


def test_source_changes_after_planning_leave_no_partial_installation(source, tmp_path):
    definition = binaries.prepare_binary({"source": str(source)}, "unused.yaml")
    (source / "runner").write_bytes(b"changed")
    with pytest.raises(ProvisioningError, match="changed after planning"):
        binaries.install_binary(tmp_path / "managed", definition, tmp_path)
    assert not (tmp_path / "managed").exists()
    assert not list(tmp_path.glob(".binary-*"))


@pytest.mark.parametrize("kind", ["zip", "tar"])
def test_archive_extracts_to_managed_copy(tmp_path, kind):
    archive = tmp_path / f"vendor.{kind}"
    if kind == "zip":
        with ZipFile(archive, "w") as bundle:
            bundle.writestr("vendor/runner", b"binary")
    else:
        with tarfile.open(archive, "w") as bundle:
            entry = tarfile.TarInfo("vendor/runner")
            entry.size = 6
            entry.mode = 0o755
            bundle.addfile(entry, BytesIO(b"binary"))
    definition = binaries.prepare_binary(
        {"source": str(archive), "subdir": "vendor"}, "unused.yaml"
    )
    prefix = tmp_path / "managed"
    assert binaries.install_binary(prefix, definition, tmp_path)[0] == "created"
    assert (
        binaries.contained_path(prefix / "payload", "vendor/runner").read_bytes()
        == b"binary"
    )


@pytest.mark.parametrize(
    "name", ["../outside", "/outside", "C:\\outside", "sub/../../outside"]
)
def test_zip_paths_cannot_escape_installation(tmp_path, name):
    archive = tmp_path / "bad.zip"
    with ZipFile(archive, "w") as bundle:
        bundle.writestr(name, b"bad")
    definition = binaries.prepare_binary({"source": str(archive)}, "unused.yaml")
    with pytest.raises(ProvisioningError):
        binaries.install_binary(tmp_path / "managed", definition, tmp_path)
    assert not (tmp_path / "managed").exists()


def test_tar_paths_cannot_escape_installation(tmp_path):
    archive = tmp_path / "bad.tar"
    with tarfile.open(archive, "w") as bundle:
        entry = tarfile.TarInfo("../outside")
        entry.size = 3
        bundle.addfile(entry, BytesIO(b"bad"))
    definition = binaries.prepare_binary({"source": str(archive)}, "unused.yaml")
    with pytest.raises(tarfile.FilterError):
        binaries.install_binary(tmp_path / "managed", definition, tmp_path)
    assert not (tmp_path / "managed").exists()


def test_download_is_hashed_before_extraction_and_then_cached(tmp_path, monkeypatch):
    archive = tmp_path / "vendor.zip"
    with ZipFile(archive, "w") as bundle:
        bundle.writestr("runner", b"binary")
    definition = binaries.prepare_binary(
        {
            "source": "https://vendor.example/download",
            "sha256": binaries.file_sha256(archive),
        },
        "unused.yaml",
    )
    response = Mock()
    response.__enter__ = Mock(return_value=response)
    response.__exit__ = Mock(return_value=False)
    response.iter_content.return_value = [archive.read_bytes()]
    download = Mock(return_value=response)
    monkeypatch.setattr(binaries.requests, "get", download)
    binaries.install_binary(tmp_path / "first", definition, tmp_path)
    binaries.install_binary(tmp_path / "second", definition, tmp_path)
    download.assert_called_once()


def test_bad_download_is_not_published(tmp_path, monkeypatch):
    definition = binaries.prepare_binary(
        {"source": "https://vendor.example/download", "sha256": "a" * 64}, "unused.yaml"
    )
    response = Mock()
    response.__enter__ = Mock(return_value=response)
    response.__exit__ = Mock(return_value=False)
    response.iter_content.return_value = [b"wrong"]
    monkeypatch.setattr(binaries.requests, "get", Mock(return_value=response))
    with pytest.raises(ProvisioningError, match="checksum mismatch"):
        binaries.install_binary(tmp_path / "managed", definition, tmp_path)
    assert not (tmp_path / "managed").exists()


def test_download_needs_pinned_checksum():
    with pytest.raises(ValueError, match="pinned sha256"):
        binaries.prepare_binary(
            {"source": "https://vendor.example/download"}, "unused.yaml"
        )
