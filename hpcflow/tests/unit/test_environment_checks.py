import json
import os
from pathlib import Path
import shutil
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


def _find_probe_python():
    # A frozen application's sys.executable is its CLI bootloader, not Python.
    # These tests exercise a configured external interpreter, as real workflows do.
    if not hf.run_time_info.is_frozen:
        return sys.executable
    # The release builds with Poetry, but launches the binary outside `poetry run`.
    # PATH can therefore refer to the system Python rather than the build's SDK.
    relative = "Scripts/python.exe" if os.name == "nt" else "bin/python"
    prefixes = [Path(hf.run_time_info.working_dir) / ".venv"]
    prefixes.extend(
        Path(os.environ[key])
        for key in ("VIRTUAL_ENV", "CONDA_PREFIX")
        if os.environ.get(key)
    )
    for prefix in prefixes:
        executable = prefix / relative
        if (
            executable.is_file()
            and executable.resolve() != Path(sys.executable).resolve()
        ):
            return str(executable)
    for name in ("python", "python3"):
        executable = shutil.which(name)
        if executable and Path(executable).resolve() != Path(sys.executable).resolve():
            return executable
    pytest.skip(
        "Python environment execution tests require an external Python interpreter"
    )


@pytest.fixture
def probe_python():
    return _find_probe_python()


def test_frozen_probe_prefers_build_environment_over_path(tmp_path, monkeypatch):
    monkeypatch.setattr(hf.run_time_info, "is_frozen", True)
    monkeypatch.setattr(hf.run_time_info, "working_dir", str(tmp_path))
    relative = "Scripts/python.exe" if os.name == "nt" else "bin/python"
    python = tmp_path / ".venv" / relative
    python.parent.mkdir(parents=True)
    python.touch()
    system_python = Mock(return_value="/system/python-without-hpcflow")
    monkeypatch.setattr(shutil, "which", system_python)
    assert _find_probe_python() == str(python)
    system_python.assert_not_called()


def test_frozen_probe_accepts_active_environment(tmp_path, monkeypatch):
    monkeypatch.setattr(hf.run_time_info, "is_frozen", True)
    monkeypatch.setattr(hf.run_time_info, "working_dir", str(tmp_path))
    monkeypatch.setenv("VIRTUAL_ENV", str(tmp_path / "active"))
    relative = "Scripts/python.exe" if os.name == "nt" else "bin/python"
    python = tmp_path / "active" / relative
    python.parent.mkdir(parents=True)
    python.touch()
    assert _find_probe_python() == str(python)


def test_source_probe_uses_current_interpreter(monkeypatch):
    monkeypatch.setattr(hf.run_time_info, "is_frozen", False)
    assert _find_probe_python() == sys.executable


@pytest.fixture
def check_environment(monkeypatch, modifiable_config, probe_python):
    shell = DEFAULT_SHELL_NAMES[os.name]
    executable = _quote(probe_python, shell)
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


def test_python_check_runs_configured_executable_and_imports(
    check_environment, probe_python
):
    before = hf.config.config_file_contents
    result = hf.check_python_env(modules=["json", "math"])
    assert Path(result.python_executable).resolve() == Path(probe_python).resolve()
    assert result.application_version == hf.version
    assert result.imports == ("json", "math")
    assert hf.config.config_file_contents == before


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


def test_missing_optional_import_fails(check_environment):
    with pytest.raises(PythonEnvironmentCheckError, match="ModuleNotFoundError"):
        hf.check_python_env(modules=["hpcflow_check_nonexistent_module"])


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
