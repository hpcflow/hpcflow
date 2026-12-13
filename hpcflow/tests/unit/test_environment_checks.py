import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import Mock

from click.testing import CliRunner
import pytest

from hpcflow.app import app as hf
from hpcflow.sdk.cli import _make_env_CLI
from hpcflow.sdk.environment_checks import (
    PythonEnvironmentCheckError,
    _quote,
)
from hpcflow.sdk.submission.shells import DEFAULT_SHELL_NAMES

requires_python_installation = pytest.mark.skipif(
    hf.run_time_info.is_frozen,
    reason="Requires an installed Python SDK, which the frozen executable does not provide",
)


@pytest.fixture
def check_environment(monkeypatch, modifiable_config):
    shell = DEFAULT_SHELL_NAMES[os.name]
    executable = _quote(sys.executable, shell)
    if shell == "powershell":
        executable = "& " + executable
    environment = hf.Environment(
        name="python_env",
        executables=[
            hf.Executable(
                label="python_script",
                instances=[
                    hf.ExecutableInstance(
                        parallel_mode=None,
                        num_cores=1,
                        command=executable + ' "<<script_path>>" <<args>>',
                    )
                ],
            )
        ],
    )
    monkeypatch.setattr(hf, "_environments", hf.EnvironmentsList([environment]))
    return environment


@requires_python_installation
def test_python_check_runs_configured_executable_and_imports(check_environment):
    before = hf.config.config_file_contents
    result = hf.check_python_env(modules=["json", "math"])
    assert Path(result.python_executable).resolve() == Path(sys.executable).resolve()
    assert result.application_version == hf.version
    assert result.imports == ("json", "math")
    assert hf.config.config_file_contents == before


@requires_python_installation
def test_python_check_executes_setup_in_selected_shell(check_environment, tmp_path):
    marker = tmp_path / "setup ran.txt"
    shell = hf.config.default_shell
    if shell == "powershell":
        check_environment.setup = (
            f"Set-Content -LiteralPath {_quote(str(marker), shell)} -Value ok",
        )
    else:
        check_environment.setup = (f"printf ok > {_quote(str(marker), shell)}",)
    hf.check_python_env()
    assert marker.read_text(encoding="utf-8").strip() == "ok"


@requires_python_installation
def test_missing_optional_import_fails(check_environment):
    with pytest.raises(PythonEnvironmentCheckError, match="ModuleNotFoundError"):
        hf.check_python_env(modules=["hpcflow_check_nonexistent_module"])


@requires_python_installation
def test_application_version_mismatch_fails(check_environment, monkeypatch):
    monkeypatch.setattr(hf, "version", "impossible-version")
    with pytest.raises(PythonEnvironmentCheckError, match="Application version mismatch"):
        hf.check_python_env()


def test_failing_setup_stops_before_probe(check_environment):
    check_environment.setup = ("exit 17",)
    with pytest.raises(PythonEnvironmentCheckError, match="before the probe completed"):
        hf.check_python_env()


def test_missing_python_command_has_actionable_error(check_environment):
    check_environment.executables[0].instances[
        0
    ].command = 'hpcflow_missing_python "<<script_path>>"'
    with pytest.raises(PythonEnvironmentCheckError, match="env show"):
        hf.check_python_env()


def test_timeout_terminates_probe(check_environment):
    shell = hf.config.default_shell
    check_environment.setup = (
        "Start-Sleep -Seconds 60" if shell == "powershell" else "sleep 60",
    )
    with pytest.raises(PythonEnvironmentCheckError, match="timed out"):
        hf.check_python_env(timeout=0.5)


@requires_python_installation
def test_probe_and_launcher_paths_can_contain_spaces(
    check_environment, monkeypatch, tmp_path
):
    import hpcflow.sdk.environment_checks as checks

    parent = tmp_path / "path with spaces and 'quote'"
    parent.mkdir()
    temporary_directory = checks.tempfile.TemporaryDirectory
    monkeypatch.setattr(
        checks.tempfile,
        "TemporaryDirectory",
        lambda **kwargs: temporary_directory(dir=parent, **kwargs),
    )
    assert hf.check_python_env().application_version == hf.version


@pytest.mark.parametrize("timeout", [0, -1, float("inf"), float("nan")])
def test_invalid_timeout_is_rejected_before_execution(timeout):
    with pytest.raises(ValueError, match="positive finite"):
        hf.check_python_env(timeout=timeout)


def test_invalid_import_is_rejected_before_execution():
    with pytest.raises(ValueError, match="Invalid Python module"):
        hf.check_python_env(modules=["os; exit()"])


def test_ambiguous_executable_fails_before_execution(check_environment):
    executable = check_environment.executables[0]
    executable.instances.append(executable.instances[0])
    with pytest.raises(PythonEnvironmentCheckError, match="exactly one"):
        hf.check_python_env()


def test_missing_python_executable_suggests_setup(check_environment):
    check_environment.executables[0].label = "other"
    with pytest.raises(PythonEnvironmentCheckError, match="env setup python"):
        hf.check_python_env()


def test_shell_errors_redact_configured_secrets(check_environment, monkeypatch):
    check_environment.secrets = ["CHECK_TOKEN"]
    monkeypatch.setattr(hf, "get_secret", lambda name: "private-test-value")
    monkeypatch.setattr(
        "hpcflow.sdk.environment_checks._run",
        lambda *args: (1, "activation printed private-test-value"),
    )
    with pytest.raises(PythonEnvironmentCheckError) as error:
        hf.check_python_env()
    assert "private-test-value" not in str(error.value)
    assert "[redacted]" in str(error.value)


def test_shell_configuration_is_used(check_environment, monkeypatch):
    import hpcflow.sdk.environment_checks as checks

    shell_name = hf.config.default_shell
    hf.config.set(f"shells.{shell_name}.defaults", {"executable": "custom-shell"})
    shell_factory = Mock(wraps=checks.get_shell)
    monkeypatch.setattr(checks, "get_shell", shell_factory)
    monkeypatch.setattr(checks, "_run", lambda *args: (1, "test stop"))
    with pytest.raises(PythonEnvironmentCheckError):
        hf.check_python_env()
    shell_factory.assert_called_once_with(shell_name, executable="custom-shell")


def test_python_check_cli_json_and_options(monkeypatch):
    checker = Mock(return_value=SimpleNamespace())
    from hpcflow.sdk.environment_checks import PythonEnvironmentCheck

    checker.return_value = PythonEnvironmentCheck(
        "custom",
        None,
        "bash",
        "/bin/python",
        "3.13",
        hf.version,
        "/app/hpcflow/__init__.py",
        hf.version,
        ("numpy",),
    )
    monkeypatch.setattr(hf, "check_python_env", checker)
    cli, _ = _make_env_CLI(hf)
    result = CliRunner().invoke(
        cli,
        [
            "check",
            "python",
            "--name",
            "custom",
            "--specifier",
            "version",
            "3.13",
            "--shell",
            "bash",
            "--import",
            "numpy",
            "--timeout",
            "5",
            "--json",
        ],
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.output)["environment"] == "custom"
    checker.assert_called_once_with(
        "custom",
        specifiers={"version": "3.13"},
        shell="bash",
        modules=("numpy",),
        timeout=5,
    )


def test_python_check_cli_failure_has_nonzero_exit(monkeypatch):
    monkeypatch.setattr(
        hf,
        "check_python_env",
        Mock(side_effect=PythonEnvironmentCheckError("Missing application")),
    )
    cli, _ = _make_env_CLI(hf)
    result = CliRunner().invoke(cli, ["check", "python"])
    assert result.exit_code == 1
    assert "Missing application" in result.output


@requires_python_installation
def test_python_check_accepts_unregistered_candidate(check_environment, monkeypatch):
    from hpcflow.sdk.environment_checks import check_python_environment

    check_environment.name = "unregistered_candidate"
    monkeypatch.setattr(
        hf, "_environments", hf.EnvironmentsList([hf.Environment(name="other")])
    )
    before = hf.config.config_file_contents
    result = check_python_environment(hf, environment=check_environment, modules=["json"])
    assert result.source is None
    assert result.application_version == hf.version
    assert all(env.name != "unregistered_candidate" for env in hf.envs)
    assert hf.config.config_file_contents == before


@requires_python_installation
def test_generic_python_check_does_not_require_application(
    check_environment, monkeypatch
):
    from hpcflow.sdk.environment_checks import check_python_environment

    monkeypatch.setattr(hf, "package_name", "hpcflow_nonexistent_application")
    result = check_python_environment(
        hf, environment=check_environment, modules=["json"], require_application=False
    )
    assert result.application_version is None
    assert result.application_path is None
    assert result.hpcflow_version is None
    assert result.imports == ("json",)


@requires_python_installation
def test_generic_python_check_still_checks_imports(check_environment):
    from hpcflow.sdk.environment_checks import check_python_environment

    with pytest.raises(PythonEnvironmentCheckError, match="ModuleNotFoundError"):
        check_python_environment(
            hf,
            environment=check_environment,
            modules=["hpcflow_nonexistent_module"],
            require_application=False,
        )


@pytest.fixture
def editable_probe_site(tmp_path, monkeypatch):
    name = "editable_probe_demo"
    root = tmp_path / "project with spaces"
    site = root / "src"
    site.mkdir(parents=True)
    (site / (name + ".py")).write_text('__version__ = "1.0"\n', encoding="utf-8")
    metadata = site / (name + "-1.0.dist-info")
    metadata.mkdir()
    (metadata / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: editable-probe-demo\nVersion: 1.0\n",
        encoding="utf-8",
    )
    (metadata / "direct_url.json").write_text(
        json.dumps({"url": root.as_uri(), "dir_info": {"editable": True}}),
        encoding="utf-8",
    )
    monkeypatch.setenv("PYTHONPATH", str(site))
    monkeypatch.setattr(hf, "package_name", name)
    monkeypatch.setattr(hf, "version", "1.0")
    return name, root, site, metadata


@requires_python_installation
def test_editable_probe_checks_installed_and_imported_source(
    check_environment, editable_probe_site
):
    from hpcflow.sdk.environment_checks import check_python_environment

    name, root, _, _ = editable_probe_site
    result = check_python_environment(
        hf,
        environment=check_environment,
        require_application=False,
        expected_editable_sources={name: str(root)},
    )
    assert result.python_executable


@requires_python_installation
@pytest.mark.parametrize("failure", ["metadata", "shadow", "version"])
def test_editable_probe_rejects_wrong_source_or_version(
    check_environment, editable_probe_site, tmp_path, monkeypatch, failure
):
    from hpcflow.sdk.environment_checks import check_python_environment

    name, root, site, metadata = editable_probe_site
    if failure == "metadata":
        (metadata / "direct_url.json").write_text(
            json.dumps({"url": root.as_uri(), "dir_info": {"editable": False}}),
            encoding="utf-8",
        )
        message = "not installed editable"
    elif failure == "shadow":
        shadow = tmp_path / "shadow"
        shadow.mkdir()
        (shadow / (name + ".py")).write_text('__version__ = "1.0"\n', encoding="utf-8")
        monkeypatch.setenv("PYTHONPATH", str(shadow) + os.pathsep + str(site))
        message = "outside"
    else:
        (site / (name + ".py")).write_text('__version__ = "2.0"\n', encoding="utf-8")
        message = "version mismatch"
    with pytest.raises(PythonEnvironmentCheckError, match=message):
        check_python_environment(
            hf,
            environment=check_environment,
            require_application=False,
            expected_editable_sources={name: str(root)},
        )


@requires_python_installation
def test_generic_editable_distribution_with_different_import_name(
    check_environment, editable_probe_site, monkeypatch
):
    from hpcflow.sdk.environment_checks import check_python_environment

    name, root, site, metadata = editable_probe_site
    (metadata / "top_level.txt").write_text(name + "\n", encoding="utf-8")
    # No module __version__ and no relationship to the submitting application.
    (site / (name + ".py")).write_text("value = 42\n", encoding="utf-8")
    monkeypatch.setattr(hf, "package_name", "different_application")
    result = check_python_environment(
        hf,
        environment=check_environment,
        require_application=False,
        expected_editable_sources={"editable-probe-demo": str(root)},
    )
    assert result.python_executable
