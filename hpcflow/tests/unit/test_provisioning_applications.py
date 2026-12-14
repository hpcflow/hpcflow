"""Application wheels are exact, verified artifacts outside scientific locks."""

from io import BytesIO
import hashlib
from unittest.mock import Mock
from zipfile import ZipFile

import pytest

from hpcflow.app import app as hf
from hpcflow.sdk.environments import applications


def wheel_bytes(name: str, version: str) -> bytes:
    stream = BytesIO()
    with ZipFile(stream, "w") as archive:
        archive.writestr(
            f"{name}-{version}.dist-info/METADATA",
            f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n",
        )
    return stream.getvalue()


@pytest.fixture
def candidate(tmp_path):
    path = tmp_path / f"hpcflow-{hf.version}-py3-none-any.whl"
    path.write_bytes(wheel_bytes("hpcflow", hf.version))
    return path


def test_candidate_identity_is_content_based_and_pinned(candidate, tmp_path):
    first = applications.select_packages(hf, (), [candidate])[0]
    copied = tmp_path / "copy" / candidate.name
    copied.parent.mkdir()
    copied.write_bytes(candidate.read_bytes())
    second = applications.select_packages(hf, (), [copied])[0]
    assert first.identity() == second.identity()
    path, record = applications.materialise(first, tmp_path)
    assert path == candidate
    assert record["sha256"] == hashlib.sha256(candidate.read_bytes()).hexdigest()
    assert record["version"] == hf.version
    applications.validate_records([first], [record])


def test_candidate_cannot_change_between_planning_and_install(candidate, tmp_path):
    selected = applications.select_packages(hf, (), [candidate])[0]
    candidate.write_bytes(wheel_bytes("hpcflow", "another-version"))
    with pytest.raises(RuntimeError, match="changed after planning"):
        applications.materialise(selected, tmp_path)


def test_wrong_candidate_version_is_rejected(tmp_path):
    path = tmp_path / "hpcflow-99-py3-none-any.whl"
    path.write_bytes(wheel_bytes("hpcflow", "99"))
    with pytest.raises(ValueError, match="does not match"):
        applications.select_packages(hf, (), [path])


def test_wheel_and_editable_override_conflict(candidate):
    from hpcflow.sdk.environments.editable import EditableSource

    with pytest.raises(ValueError, match="either --wheel or --editable"):
        applications.select_packages(
            hf, [EditableSource("hpcflow", candidate.parent)], [candidate]
        )


def test_published_wheel_is_exact_and_checksum_verified(tmp_path, monkeypatch):
    payload = wheel_bytes("hpcflow", hf.version)
    digest = hashlib.sha256(payload).hexdigest()
    url = "https://files.pythonhosted.org/hpcflow.whl"
    metadata = Mock()
    metadata.json.return_value = {
        "urls": [
            {
                "packagetype": "bdist_wheel",
                "filename": f"hpcflow-{hf.version}-py3-none-any.whl",
                "url": url,
                "digests": {"sha256": digest},
            }
        ]
    }
    download = Mock(content=payload)
    get = Mock(side_effect=[metadata, download, metadata])
    monkeypatch.setattr(applications.requests, "get", get)
    package = applications.ApplicationPackage("hpcflow", hf.version)
    path, record = applications.materialise(package, tmp_path)
    assert path.read_bytes() == payload and record["sha256"] == digest
    applications.materialise(package, tmp_path)
    assert get.call_count == 3  # The cached wheel is not downloaded again.
    assert get.call_args_list[0].args[0].endswith(f"/hpcflow/{hf.version}/json")


def test_corrupted_download_is_never_installed(tmp_path, monkeypatch):
    metadata = Mock()
    metadata.json.return_value = {
        "urls": [
            {
                "packagetype": "bdist_wheel",
                "filename": "hpcflow-1-py3-none-any.whl",
                "url": "https://files.pythonhosted.org/hpcflow.whl",
                "digests": {"sha256": "a" * 64},
            }
        ]
    }
    monkeypatch.setattr(
        applications.requests,
        "get",
        Mock(side_effect=[metadata, Mock(content=b"corrupt")]),
    )
    with pytest.raises(RuntimeError, match="checksum mismatch"):
        applications.materialise(
            applications.ApplicationPackage("hpcflow", "1"), tmp_path
        )
    assert not (tmp_path / "artifacts").exists()


def test_reuse_requires_the_correct_application_records():
    with pytest.raises(RuntimeError, match="do not match"):
        applications.validate_records(
            [applications.ApplicationPackage("hpcflow", "new")],
            [{"package": "hpcflow", "version": "old", "sha256": "a" * 64}],
        )


def test_reuse_rejects_missing_wheel_checksums():
    with pytest.raises(RuntimeError, match="checksum"):
        applications.validate_records(
            [applications.ApplicationPackage("hpcflow", "1")],
            [{"package": "hpcflow", "version": "1"}],
        )
