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

from hpcflow.sdk.submission.shells import get_shell
from hpcflow.sdk.utils.envs import environment_shell_script

if TYPE_CHECKING:
    from collections.abc import Iterator
    from typing import IO

    from hpcflow.sdk.app import BaseApp
    from hpcflow.sdk.core.environment import Environment
    from .. import ProvisionPlan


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
