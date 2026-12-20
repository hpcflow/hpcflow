"""Application-scoped environment implementation contract and common launch helpers."""

from __future__ import annotations

from abc import ABC, abstractmethod
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from contextvars import ContextVar
import copy
import locale
import os
from dataclasses import dataclass, field
from pathlib import Path
import shlex
import subprocess
import tempfile
import threading
from typing import TYPE_CHECKING, Any, ClassVar, Mapping, Sequence, cast
import warnings

from hpcflow.sdk.submission.shells import get_shell
from hpcflow.sdk.utils.envs import environment_shell_script, run_environment_probe

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator
    from typing import IO

    from hpcflow.sdk.app import BaseApp
    from hpcflow.sdk.core.environment import Environment
    from .. import ProvisionPlan


def validate_check_commands(
    app: BaseApp, commands: Any
) -> list[list[str] | dict[str, Any]]:
    """Validate argument-vector and named-validator environment checks."""
    if not isinstance(commands, list):
        raise ValueError("check_commands must be a list.")
    normalized: list[list[str] | dict[str, Any]] = []
    for command in commands:
        if isinstance(command, list):
            if not command or any(
                not isinstance(arg, str) or not arg.strip() or "\0" in arg
                for arg in command
            ):
                raise ValueError(
                    "check_commands entries must be nonempty argument lists."
                )
            normalized.append(command)
            continue
        if (
            not isinstance(command, dict)
            or set(command) != {"argv", "validator"}
            or not isinstance(command["argv"], list)
            or not command["argv"]
            or any(
                not isinstance(arg, str) or not arg.strip() or "\0" in arg
                for arg in command["argv"]
            )
            or not isinstance(command["validator"], str)
            or command["validator"] not in app.env_check_validators
        ):
            raise ValueError(
                "check_commands must contain nonempty argument lists or validated "
                "argv entries with a registered validator."
            )
        normalized.append(command)
    return normalized


def run_validated_check_command(
    app: BaseApp,
    environment: Environment,
    command: Mapping[str, Any],
    timeout: float,
) -> dict[str, Any]:
    """Run a declared command and validate its captured stdout with the app callback."""
    return _run_check_command(
        app, environment, command["argv"], timeout, command["validator"]
    )


def run_check_command(
    app: BaseApp,
    environment: Environment,
    argv: list[str],
    timeout: float,
) -> dict[str, Any]:
    """Run a declared command and require only a successful exit status."""
    return _run_check_command(app, environment, argv, timeout, None)


def _run_check_command(
    app: BaseApp,
    environment: Environment,
    argv: list[str],
    timeout: float,
    validator_name: str | None,
) -> dict[str, Any]:
    shell_name = app.config.default_shell
    if shell_name not in {"bash", "powershell"}:
        raise ProvisioningError("Command checks support Bash or PowerShell.")
    shell_settings = app.config.shells.get(shell_name)
    settings = shell_settings["defaults"] if shell_settings is not None else {}
    interface = get_shell(shell_name, **settings)
    if shell_name == "bash":
        invocation = shlex.join(argv)
    else:
        invocation = "& " + " ".join(
            "'" + argument.replace("'", "''") + "'" for argument in argv
        )
    process_environment = os.environ.copy()
    for key in environment.secrets:
        process_environment[key] = str(app.get_secret(key))
    with tempfile.TemporaryDirectory(prefix="hpcflow-check-") as temporary:
        launcher = Path(temporary) / ("check" + interface.JS_EXT)
        launcher.write_text(
            environment_shell_script(
                shell_name, environment.setup or (), invocation
            ),
            encoding="utf-8",
            newline="\n",
        )
        try:
            returncode, stdout, stderr = run_environment_probe(
                interface.get_command_file_launch_command(str(launcher)),
                temporary,
                process_environment,
                timeout,
                capture_stdout=validator_name is not None,
            )
        except subprocess.TimeoutExpired:
            raise ProvisioningError(
                f"Check command {argv!r} timed out after {timeout:g} seconds."
            ) from None
        except OSError as error:
            raise ProvisioningError(
                f"Could not start check command {argv!r}: {error}"
            ) from error
    if returncode:
        for key in environment.secrets:
            if value := process_environment[key]:
                stderr = stderr.replace(value, "[redacted]")
        raise ProvisioningError(
            f"Check command {argv!r} failed (exit code {returncode})."
            + (f"\n{stderr}" if stderr else "")
        )
    if validator_name is None:
        return {"command": argv, "status": "passed"}
    return validate_check_output(
        app,
        argv,
        validator_name,
        stdout,
        environment.specifiers,
        environment_name=environment.name,
    )


_validation_warning_names: ContextVar[frozenset[str]] = ContextVar(
    "_validation_warning_names", default=frozenset()
)
_validation_warnings: ContextVar[list[str] | None] = ContextVar(
    "_validation_warnings", default=None
)


@contextmanager
def validation_failures_as_warnings(names: Iterable[str]) -> Iterator[list[str]]:
    """Report check-output validator failures of the named environments as warnings.

    Failed commands and other check errors still raise. The yielded list collects the
    warning messages issued within the context.
    """
    collected: list[str] = []
    names_token = _validation_warning_names.set(
        _validation_warning_names.get() | frozenset(names)
    )
    warnings_token = _validation_warnings.set(collected)
    try:
        yield collected
    finally:
        _validation_warnings.reset(warnings_token)
        _validation_warning_names.reset(names_token)


def validate_check_output(
    app: BaseApp,
    argv: list[str],
    validator_name: str,
    stdout: str,
    specifiers: Mapping[str, str],
    *,
    environment_name: str | None = None,
) -> dict[str, Any]:
    """Validate successful command output with an application-registered checker."""
    validator: Callable[[str, Mapping[str, str]], Mapping[str, Any]] = (
        app.env_check_validators[validator_name]
    )
    try:
        result = validator(stdout, specifiers)
    except Exception as error:
        message = f"Check command {argv!r} failed validation ({validator_name}): {error}"
        accepted = {
            app.canonical_environment_name(name)
            for name in _validation_warning_names.get()
        }
        if (
            environment_name is None
            or app.canonical_environment_name(environment_name) not in accepted
        ):
            raise ProvisioningError(message) from error
        message = f"Environment {environment_name!r}: {message}"
        warnings.warn(message, ProvisioningWarning, stacklevel=2)
        if (collected := _validation_warnings.get()) is not None:
            collected.append(message)
        return {
            "command": argv,
            "validator": validator_name,
            "status": "warning",
            "warning": message,
        }
    return {
        "command": argv,
        "validator": validator_name,
        "result": dict(result),
    }


_provisioning_log: ContextVar[IO[str] | None] = ContextVar(
    "_provisioning_log", default=None
)


class _EchoLog:
    """Write provisioning output to its log and echo it immediately.

    The wrapped streams are owned, and closed, by the caller.
    """

    def __init__(self, log: IO[str], echo: IO[str]) -> None:
        self._log = log
        self._echo = echo
        self._lock = threading.Lock()

    def isatty(self) -> bool:
        return False

    def writable(self) -> bool:
        return True

    def write(self, text: str) -> int:
        with self._lock:
            self._log.write(text)
            self._echo.write(text)
            self._echo.flush()
        return len(text)

    def flush(self) -> None:
        with self._lock:
            self._log.flush()
            self._echo.flush()


@contextmanager
def capture_provisioning_output(
    log: IO[str], echo: IO[str] | None = None
) -> Iterator[None]:
    """Capture CLI and installer diagnostics for one provisioning invocation.

    When `echo` is given, the output is also written there as it is produced.
    """
    target = log if echo is None else cast("IO[str]", _EchoLog(log, echo))
    token = _provisioning_log.set(target)
    try:
        with redirect_stdout(target), redirect_stderr(target):
            yield
    finally:
        _provisioning_log.reset(token)


def _decode_output_line(line: bytes) -> str:
    try:
        return line.decode("utf-8")
    except UnicodeDecodeError:
        return line.decode(locale.getpreferredencoding(False), errors="replace")


def _run_echoed(
    arguments: list[str], log: IO[str], env: Mapping[str, str], timeout: float
) -> None:
    """Run a command, copying its combined output to `log` line by line."""
    with subprocess.Popen(
        arguments, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT
    ) as process:
        assert process.stdout is not None
        stdout = process.stdout

        def copy() -> None:
            for line in stdout:
                log.write(_decode_output_line(line))

        reader = threading.Thread(target=copy, daemon=True)
        reader.start()
        try:
            process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            reader.join()
            raise
        reader.join()
    if process.returncode:
        raise subprocess.CalledProcessError(process.returncode, arguments)


def log_provisioning_output(*messages: str) -> None:
    """Log output from commands whose streams are already captured."""
    if (log := _provisioning_log.get()) is not None:
        for message in messages:
            if message:
                log.write(message if message.endswith("\n") else message + "\n")


class ProvisioningError(RuntimeError):
    """An implementation cannot be planned, installed, verified or registered."""


class ProvisioningWarning(UserWarning):
    """An environment check failure was accepted as a warning."""


@dataclass
class InstallResult:
    status: str
    verified: bool
    verification: Any = None
    application_packages: list[dict[str, Any]] = field(default_factory=list)


class EnvironmentProvisioner(ABC):
    """Provisioning and executable-definition policy for one selected environment.

    Register subclasses on BaseApp, never by importing a Python path from YAML.
    Bump implementation_version when changing a subclass's installation policy.
    """

    method: ClassVar[str]
    implementation_version: ClassVar[str] = "1"
    supports_editables: ClassVar[bool] = False
    #: True when an installation consists only of a locked Python stack, so it can be
    #: shared with compatible environments or installed into the active environment.
    python_only: ClassVar[bool] = False
    tool_version: ClassVar[str | None] = None
    #: False when the implementation uses existing software in place instead of an
    #: installation it controls and can check for changes.
    managed: ClassVar[bool] = True
    #: True when ``--in-place`` can use an existing source without copying it.
    supports_in_place: ClassVar[bool] = False
    file_name: ClassVar[str] = "provisioned_envs.yaml"
    settings: ClassVar[frozenset[str]] = frozenset({"type", "platforms", "setup"})

    def __init__(
        self,
        app: BaseApp,
        name: str,
        specifiers: Mapping[str, str],
        definition: Mapping[str, Any],
    ):
        self.app = app
        self.name = name
        self.specifiers = dict(specifiers)
        self.definition = copy.deepcopy(dict(definition))

    @property
    def verify_application(self) -> bool:
        return False

    @property
    def is_managed(self) -> bool:
        """Whether this configured implementation controls its installation."""
        return self.managed

    def accepts_editable_sources(self) -> bool:
        """Whether this configured implementation installs development sources."""
        return self.supports_editables

    def identity(self) -> dict[str, str]:
        cls = type(self)
        return {
            "class": f"{cls.__module__}.{cls.__qualname__}",
            "version": self.implementation_version,
        }

    def identity_definition(self) -> dict[str, Any]:
        return {
            key: value for key, value in self.definition.items() if key != "platforms"
        }

    def prepare(self, source: str, variables: Mapping[str, str]) -> bytes | None:
        unknown = self.definition.keys() - self.settings
        if unknown:
            raise ValueError(
                f"Unknown {self.method} implementation settings: {sorted(unknown)}"
            )
        setup = self.definition.get("setup", [])
        if not isinstance(setup, list) or any(
            not isinstance(item, str) for item in setup
        ):
            raise ValueError("Implementation setup must be a list of strings.")
        return None

    def installation_prefix(self, root: Path, fingerprint: str) -> Path | None:
        return None

    def check(self, environment: Environment) -> dict[str, Any] | None:
        """Check an existing environment without installing or registering anything.

        Return None when this implementation has no runtime check. Applications can
        override this method alongside their executable-definition policy.
        """
        return None

    def run(self, command: list[str], root: Path) -> None:
        run_command(self.app, command, self.definition.get("setup", []), root)

    @abstractmethod
    def get_environment(self, prefix: Path | None = None) -> Environment:
        """Describe the actual executable interface before installing anything."""

    @abstractmethod
    def install(
        self,
        plan: ProvisionPlan,
        environment: Environment,
        *,
        reuse_definition: bool,
        uv_executable: str | Path | None = None,
    ) -> InstallResult:
        """Install/reuse and verify. Registration is handled by the coordinator."""


def run_command(
    app: BaseApp, command: list[str], setup: Sequence[str], root: Path
) -> None:
    """Run checked argument vectors, using the selected site shell when setup is needed."""
    process_environment = {
        **os.environ,
        "UV_CACHE_DIR": str(root / "cache"),
        "UV_PYTHON_INSTALL_DIR": str(root / "python"),
    }

    def run(arguments: list[str]) -> None:
        log = _provisioning_log.get()
        if isinstance(log, _EchoLog):
            _run_echoed(arguments, log, process_environment, timeout=1800)
            return
        subprocess.run(
            arguments,
            check=True,
            timeout=1800,
            env=process_environment,
            stdout=log,
            stderr=subprocess.STDOUT if log is not None else None,
        )

    if not setup:
        run(command)
        return
    shell = app.config.default_shell
    if shell not in ("bash", "powershell"):
        raise ProvisioningError("Provisioning setup supports Bash or PowerShell.")
    quoted = " ".join(
        shlex.quote(arg) if shell == "bash" else "'" + arg.replace("'", "''") + "'"
        for arg in command
    )
    command_line = quoted if shell == "bash" else "& " + quoted
    contents = environment_shell_script(shell, setup, command_line)
    shell_settings = app.config.shells.get(shell)
    settings = shell_settings["defaults"] if shell_settings is not None else {}
    with tempfile.TemporaryDirectory(dir=root, prefix="launch-") as temporary:
        path = Path(temporary) / ("install.sh" if shell == "bash" else "install.ps1")
        path.write_text(contents, encoding="utf-8", newline="\n")
        run(get_shell(shell, **settings).get_command_file_launch_command(str(path)))
