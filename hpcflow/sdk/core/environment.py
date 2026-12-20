"""
Model of an execution environment.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING
from typing_extensions import override
from pathlib import Path
import copy
import warnings

from hpcflow.sdk.typing import hydrate
from hpcflow.sdk.core.errors import DuplicateExecutableError
from hpcflow.sdk.core.json_like import ChildObjectSpec, JSONLike
from hpcflow.sdk.core.object_list import ExecutablesList
from hpcflow.sdk.core.utils import check_valid_py_identifier, get_duplicate_items
from hpcflow.sdk.utils.hashing import get_hash
from hpcflow.sdk.utils.strings import looks_like_secret
from hpcflow.sdk.core.warnings import warn_secrets_in_env

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from typing import Any, ClassVar, Literal
    from typing_extensions import Self


@dataclass
class NumCores(JSONLike):
    """
    A range of cores supported by an executable instance.

    Parameters
    ----------
    start:
        The minimum number of cores supported.
    stop:
        The maximum number of cores supported, or None for no upper limit.
    step: int
        The step in the number of cores supported. Defaults to 1.
    """

    #: The minimum number of cores supported.
    start: int
    #: The maximum number of cores supported, or None for no upper limit.
    stop: int | None
    #: The step in the number of cores supported. Normally 1.
    step: int = 1

    def __contains__(self, x: int) -> bool:
        if self.stop is None:
            return x >= self.start and (x - self.start) % self.step == 0
        return x in range(self.start, self.stop + 1, self.step)


@dataclass
@hydrate
class ExecutableInstance(JSONLike):
    """
    A particular instance of an executable that can support some mode of operation.

    Parameters
    ----------
    parallel_mode:
        What parallel mode is supported by this executable instance.
    num_cores: NumCores | int | dict[str, int | None]
        The number of cores supported by this executable instance.
    command:
        The actual command to use for this executable instance.
    """

    #: What parallel mode is supported by this executable instance.
    parallel_mode: str | None
    #: The number of cores supported by this executable instance.
    num_cores: NumCores
    #: The actual command to use for this executable instance.
    command: str

    def __init__(
        self, parallel_mode: str | None, num_cores: NumCores | int | dict, command: str
    ):
        self.parallel_mode = parallel_mode
        self.command = command
        if isinstance(num_cores, NumCores):
            self.num_cores = num_cores
        elif isinstance(num_cores, int):
            self.num_cores = NumCores(num_cores, num_cores)
        else:
            self.num_cores = NumCores(**num_cores)

    @classmethod
    def from_spec(cls, spec: dict[str, Any]) -> ExecutableInstance:
        """
        Construct an instance from a specification dictionary.
        """
        return cls(**spec)


class Executable(JSONLike):
    """
    A program managed by the environment.

    Parameters
    ----------
    label:
        The abstract name of the program.
    instances: list[ExecutableInstance]
        The concrete instances of the application that may be present.
    """

    _child_objects: ClassVar[tuple[ChildObjectSpec, ...]] = (
        ChildObjectSpec(
            name="instances",
            class_name="ExecutableInstance",
            is_multiple=True,
        ),
    )

    def __init__(self, label: str, instances: list[ExecutableInstance]):
        #: The abstract name of the program.
        self.label = check_valid_py_identifier(label)
        #: The concrete instances of the application that may be present.
        self.instances = instances

        self._executables_list: ExecutablesList | None = None  # assigned by parent

    def __repr__(self):
        return (
            f"{self.__class__.__name__}("
            f"label={self.label}, "
            f"instances={self.instances!r}"
            f")"
        )

    def __eq__(self, other: Any) -> bool:
        if (
            not isinstance(other, self.__class__)
            or self.label != other.label
            or self.instances != other.instances
        ):
            return False
        environment = self.environment
        other_environment = other.environment
        if environment is None or other_environment is None:
            return environment is other_environment
        canonical_name = self._app.canonical_environment_name
        return canonical_name(environment.name) == canonical_name(other_environment.name)

    @property
    def environment(self) -> Environment | None:
        """
        The environment that the executable is going to run in.
        """
        return None if (el := self._executables_list) is None else el.environment

    def filter_instances(
        self, parallel_mode: str | None = None, num_cores: int | None = None
    ) -> list[ExecutableInstance]:
        """
        Select the instances of the executable that are compatible with the given
        requirements.

        Parameters
        ----------
        parallel_mode: str
            If given, the parallel mode to require.
        num_cores:  int
            If given, the number of cores desired.

        Returns
        -------
        list[ExecutableInstance]:
            The known executable instances that match the requirements.
        """
        return [
            inst
            for inst in self.instances
            if (parallel_mode is None or inst.parallel_mode == parallel_mode)
            and (num_cores is None or num_cores in inst.num_cores)
        ]


class Environment(JSONLike):
    """
    An execution environment that contains a number of executables.

    Parameters
    ----------
    name: str
        The name of the environment.
    setup: list[str]
        Commands to run to enter the environment.
    specifiers: dict[str, str]
        Dictionary of attributes that may be used to supply additional key/value pairs to
        look up an environment by.
    executables: list[Executable]
        List of abstract executables in the environment.
    setup_label: str
        String label of the environment setup helper that generated this environment, if
        it was generated in that way.
    secrets: list[str]
        List of secret keys whose values should be exposed as shell environment variables
        for runs that use this environment.
    """

    _validation_schema: ClassVar[str] = "environments_spec_schema.yaml"
    _child_objects: ClassVar[tuple[ChildObjectSpec, ...]] = (
        ChildObjectSpec(
            name="executables",
            class_name="ExecutablesList",
            parent_ref="environment",
        ),
    )

    #: string used in an Environment's `source_file` if it is builtin.
    BUILTIN_ENV_SOURCE: ClassVar[Literal["<builtin>"]] = "<builtin>"
    #: default file name within the config directory in which to store configured
    #: environment definitions.
    DEFAULT_CONFIGURED_ENVS_FILE: ClassVar[str] = "configured_envs.yaml"

    def __init__(
        self,
        name: str,
        setup: Sequence[str] | None = None,
        specifiers: Mapping[str, str] | None = None,
        executables: ExecutablesList | Sequence[Executable] | None = None,
        doc: str = "",
        setup_label: str | None = None,
        secrets: Sequence[str] | None = None,
        _hash_value: str | None = None,
        provisioning: Mapping[str, Any] | None = None,
        site: str | None = None,
    ):
        #: The name of the environment.
        self.name = name
        #: Cluster associated with this definition, not an environment selector.
        self.site = site
        #: Documentation for the environment.
        self.doc = doc
        #: Dictionary of attributes that may be used to supply additional key/value pairs
        #: to look up an environment by.
        self.specifiers: Mapping[str, Any] = specifiers or {}
        #: List of abstract executables in the environment.
        self.executables = (
            executables
            if isinstance(executables, ExecutablesList)
            else self._app.ExecutablesList(executables or ())
        )
        self._hash_value = _hash_value
        #: Provisioning recipe and installation provenance, copied into submissions.
        self.provisioning = (
            copy.deepcopy(dict(provisioning)) if provisioning is not None else None
        )
        #: Commands to run to enter the environment.
        self.setup: tuple[str, ...] | None
        if not setup:
            self.setup = None
        elif isinstance(setup, str):
            self.setup = tuple(cmd.strip() for cmd in setup.strip().split("\n"))
        else:
            self.setup = tuple(setup)

        #: A label that identifies the env setup command that was used to define the
        #: environment.
        self.setup_label = setup_label

        #: The file in which this environment is defined, if it originated from a file.
        self._source_file: Literal["<builtin>"] | Path | None = None

        #: List of secret keys whose values should be exposed as shell environment
        #: variables for runs that use this environment.
        self.secrets = secrets or []

        self._set_parent_refs()
        self._validate()
        self._check_secrets()

    def __eq__(self, other: Any) -> bool:
        return (
            isinstance(other, self.__class__)
            and self.setup == other.setup
            and self.executables == other.executables
            and self.specifiers == other.specifiers
        )

    def __lt__(self, other):
        if not isinstance(other, self.__class__):
            return NotImplemented
        return self._sort_key() < other._sort_key()

    def _sort_key(self) -> tuple[str, list[tuple[str, Any]], str]:
        # group equivalent spellings (e.g. `damask` and `damask_env`) together:
        return (
            self._app.canonical_environment_name(self.name),
            sorted(self.specifiers.items()),
            self.name,
        )

    def __repr__(self):
        return f"{self.__class__.__name__}({self.name!r})"

    @property
    def provisioning_fingerprint(self) -> str | None:
        """The fingerprint of the provisioned installation, if any."""
        return self._installation_value("fingerprint")

    @property
    def provisioning_method(self) -> str | None:
        """The method (e.g. `uv` or `import`) used to provision this environment, if any."""
        return self._installation_value("method")

    @property
    def provisioning_managed(self) -> bool:
        """Whether provisioning controls this environment's installation.

        False for hand-written definitions and for provisioned environments that use
        existing software in place, such as imported definitions.
        """
        installation = (self.provisioning or {}).get("installation")
        if not isinstance(installation, dict):
            return False
        if isinstance(installation.get("managed"), bool):
            return installation["managed"]
        # Records written before the managed flag was saved.
        return installation.get("method") != "import" and not installation.get(
            "current_environment"
        )

    def _installation_value(self, key: str) -> str | None:
        installation = (self.provisioning or {}).get("installation")
        if isinstance(installation, dict):
            value = installation.get(key)
            if isinstance(value, str):
                return value
        return None

    def _validate(self):
        if dup_labels := get_duplicate_items(exe.label for exe in self.executables):
            raise DuplicateExecutableError(dup_labels)

    def _check_secrets(self):
        """Try to check secrets are not set in the environment definition."""
        if self.setup:
            if looks_like_secret("\n".join(self.setup)):
                warnings.warn(
                    warn_secrets_in_env(
                        app=self._app,
                        location=f"the setup block of the environment {self.name!r}",
                    )
                )
        for exec_i in self.executables:
            for inst_j in exec_i.instances:
                if looks_like_secret(inst_j.command):
                    warnings.warn(
                        warn_secrets_in_env(
                            app=self._app,
                            location=(
                                f"an instance of the executable {exec_i.label!r} within "
                                f"the environment {self.name!r}"
                            ),
                        )
                    )

    @override
    def _postprocess_to_dict(self, d: dict[str, Any]) -> dict[str, Any]:
        out = super()._postprocess_to_dict(d)
        del out["_source_file"]
        if out.get("provisioning") is None:
            out.pop("provisioning", None)
        return out

    def copy(
        self,
        name: str | None = None,
        setup: Sequence[str] | None = None,
        specifiers: Mapping[str, str] | None = None,
        executables: ExecutablesList | Sequence[Executable] | None = None,
        doc: str | None = "",
    ) -> Self:
        """Return a copy of this environment, optionally with some modified attributes.

        In the special case of copying a built-in environment, the `is_built_in` specifier
        will be removed.
        """
        if specifiers:
            specs = specifiers
        else:
            # remove the `is_built_in: True` specifier, since a copy cannot be built in:
            if (specs := copy.deepcopy(self.specifiers)).get("is_built_in") == True:
                specs = {key: val for key, val in specs.items() if key != "is_built_in"}
        return self.__class__(
            name=name or self.name,
            setup=setup or copy.deepcopy(self.setup),
            specifiers=specs,
            executables=executables or copy.deepcopy(self.executables),
            doc=doc or self.doc,
        )

    @property
    def documentation(self) -> str:
        if self.doc:
            import markupsafe

            return markupsafe.Markup(self.doc)
        return repr(self)

    @staticmethod
    def get_id(name: str, specifiers: Mapping[str, str] | None) -> int:
        """Get a hash of the specified name and specifiers dict."""
        return hash((name, get_hash(specifiers or None)))

    @staticmethod
    def get_specs_fmt(specifiers: Mapping[str, str] | None):
        """Formatted specifiers string for the provided specifiers."""
        if specs := specifiers:
            return f"with specifiers {specs!r}"
        else:
            return "(with no specifiers)"

    @property
    def id(self) -> int:
        """An ID that can be used to compare if two environments are equivalent, in the
        sense that they must not be defined together."""
        return self.get_id(self.name, self.specifiers)

    @property
    def specs_fmt(self) -> str:
        """Formatted specifiers string."""
        return self.get_specs_fmt(self.specifiers)

    @property
    def source_file(self) -> Literal["<builtin>"] | Path | None:
        """If this environment was defined in a file, get the path to that file."""
        return self._source_file
