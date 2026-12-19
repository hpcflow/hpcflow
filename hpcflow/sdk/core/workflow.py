"""
Main workflow model.
"""

from __future__ import annotations
from collections import defaultdict
from collections.abc import Callable
import codecs
from contextlib import closing, contextmanager, ExitStack, nullcontext
import copy
from dataclasses import dataclass, field, fields
import errno
from io import BytesIO
import json

from datetime import datetime, timezone
from functools import wraps
import os
from pathlib import Path
import random
import shutil
import string
import sys
from tempfile import TemporaryDirectory
from threading import Thread
import time
from typing import ParamSpec, SupportsIndex, TypeVar, overload, cast, TYPE_CHECKING
from typing_extensions import Concatenate

from uuid import uuid4
from warnings import warn
from fsspec.implementations.local import LocalFileSystem  # type: ignore
from fsspec.implementations.zip import ZipFileSystem  # type: ignore
from hpcflow.sdk.core.values import ensure_seed
import numpy as np
import zstandard as zstd
from fsspec.core import url_to_fs  # type: ignore
from rich import print as rich_print
import rich.console
import rich.panel
import rich.table
import rich.text
import rich.box


from hpcflow.sdk import app
from hpcflow.sdk.typing import WorkflowTemplateFromFileCommonArgs, hydrate
from hpcflow.sdk.config.errors import (
    ConfigNonConfigurableError,
    UnknownMetaTaskConstitutiveSchema,
)
from hpcflow.sdk.core import (
    ALL_TEMPLATE_FORMATS,
    ABORT_EXIT_CODE,
    NO_PROGRAM_EXIT_CODE,
    RUN_DIR_ARR_FILL,
    SKIPPED_EXIT_CODE,
    NO_COMMANDS_EXIT_CODE,
)
from hpcflow.sdk.core.app_aware import AppAware
from hpcflow.sdk.core.enums import EARStatus, InputSourceType
from hpcflow.sdk.core.skip_reason import SkipReason
from hpcflow.sdk.core.cache import ObjectCache
from hpcflow.sdk.core.loop_cache import LoopCache, LoopIndex
from hpcflow.sdk.core.actions import ElementActionRun
from hpcflow.sdk.core.task_schema import split_save_files_policy
from hpcflow.sdk.core.template_expressions import resolve_workflow_input_references
from hpcflow.sdk.log import TimeIt
from hpcflow.sdk.persistence import store_cls_from_str
from hpcflow.sdk.persistence.defaults import DEFAULT_STORE_FORMAT
from hpcflow.sdk.persistence.array_outputs import (
    ChunkedArray,
    read_chunked_array_output,
    write_streamed_array_output,
)
from hpcflow.sdk.persistence.array_output_sources import (
    ArrayOutputBuffer as _ArrayOutputBuffer,
    normalize_metadata,
    open_array_output_source,
)
from hpcflow.sdk.persistence.member_array_outputs import (
    consolidate_member_array_output_archives,
    member_array_output_record_has_array,
    read_member_array_output_index,
    read_member_array_output_record,
    read_member_array_output_records,
    write_member_array_output_archive,
)
from hpcflow.sdk.persistence.base import TEMPLATE_COMP_TYPES
from hpcflow.sdk.persistence.utils import (
    ARRAY_OUTPUT_CONSOLIDATED_NAME,
    ARRAY_OUTPUT_LEGACY_CONSOLIDATED_NAME,
    ARRAY_OUTPUT_MASK_SUFFIX,
    ARRAY_OUTPUT_SUBMISSIONS_DIR,
    ask_pw_on_auth_exc,
    atomic_write,
    infer_store,
)
from hpcflow.sdk.submission.jobscript import (
    JS_BLK_EAR_ID_FILL_VALUE,
    ensure_max_array_size,
    generate_EAR_resource_map,
    group_resource_map_into_jobscripts,
    is_jobscript_array,
    merge_jobscripts_across_tasks,
    resolve_jobscript_blocks,
    resolve_jobscript_dependencies,
)
from hpcflow.sdk.submission.enums import JobscriptElementState
from hpcflow.sdk.submission.schedulers.direct import DirectScheduler
from hpcflow.sdk.submission.submission import Submission
from hpcflow.sdk.submission.run_file_resolver import get_run_multi_chunk_path
from hpcflow.sdk.core.json_like import ChildObjectSpec, JSONLike
from hpcflow.sdk.utils.strings import shorten_list_str
from hpcflow.sdk.core.utils import (
    resolve_workflow_template_path,
    read_JSON_file,
    read_JSON_string,
    read_YAML_str,
    read_YAML_file,
    redirect_std_to_file,
    replace_items,
    current_timestamp,
    normalise_timestamp,
    parse_timestamp,
    get_in_container,
    get_duplicate_items,
    set_in_container,
)
from hpcflow.sdk.core.errors import (
    InvalidInputSourceTaskReference,
    TaskTemplateMultipleInputValues,
    LoopAlreadyExistsError,
    OutputFileParserNoOutputError,
    RunNotAbortableError,
    SubmissionFailure,
    UnsetParameterDataErrorBase,
    WorkflowSubmissionFailure,
)

if TYPE_CHECKING:
    from ..monitoring.run_filters import IndexFilter
    from collections.abc import Generator, Iterable, Iterator, Mapping, Sequence
    from contextlib import AbstractContextManager
    from typing import Any, ClassVar, Literal, DefaultDict, TypeAlias
    from typing import TextIO
    from typing_extensions import Self
    from numpy.typing import NDArray
    import psutil
    from rich.status import Status
    from ..typing import DataIndex, ParamSource, PathLike, TemplateComponents
    from .actions import ElementActionRun, UnsetParamTracker
    from .command_files import FileSpec
    from .element import Element, ElementIteration
    from .loop import Loop, WorkflowLoop
    from .object_list import ObjectList, ResourceList, WorkflowLoopList, WorkflowTaskList
    from .parameters import InputSource, InputValue, ResourceSpec
    from .task import Task, WorkflowTask, InputStatus, TaskCondition
    from .imports import Import
    from .types import (
        AbstractFileSystem,
        CreationInfo,
        Pending,
        Resources,
        WorkflowTemplateTaskData,
        WorkflowTemplateElementSetData,
        BlockActionKey,
    )
    from ..submission.submission import Submission
    from ..submission.jobscript import (
        Jobscript,
        JobScriptDescriptor,
        JobScriptCreationArguments,
    )
    from ..persistence.base import (
        StoreElement,
        StoreElementIter,
        StoreTask,
        StoreParameter,
        StoreEAR,
    )
    from ..persistence.types import TemplateMeta
    from .json_like import JSONed

    #: Convenience alias
    _TemplateComponents: TypeAlias = "dict[str, ObjectList[JSONLike]]"

P = ParamSpec("P")
T = TypeVar("T")
S = TypeVar("S", bound="Workflow")


@dataclass
class _Pathway:
    id_: int
    names: LoopIndex[str, int] = field(default_factory=LoopIndex)
    iter_ids: list[int] = field(default_factory=list)
    data_idx: list[DataIndex] = field(default_factory=list)

    def as_tuple(
        self, *, ret_iter_IDs: bool = False, ret_data_idx: bool = False
    ) -> tuple:
        if ret_iter_IDs:
            if ret_data_idx:
                return (self.id_, self.names, tuple(self.iter_ids), tuple(self.data_idx))
            else:
                return (self.id_, self.names, tuple(self.iter_ids))
        else:
            if ret_data_idx:
                return (self.id_, self.names, tuple(self.data_idx))
            else:
                return (self.id_, self.names)

    def __deepcopy__(self, memo) -> Self:
        return self.__class__(
            self.id_,
            self.names,
            copy.deepcopy(self.iter_ids, memo),
            copy.deepcopy(self.data_idx, memo),
        )


@dataclass
@hydrate
class WorkflowTemplate(JSONLike):
    """Class to represent initial parametrisation of a {app_name} workflow, with limited
    validation logic.

    Parameters
    ----------
    name:
        A string name for the workflow. By default this name will be used in combination
        with a date-time stamp when generating a persistent workflow from the template.
    imports: list[~hpcflow.app.Import]
        A list of imports objects to be used in the workflow.
    tasks: list[~hpcflow.app.Task]
        A list of Task objects to include in the workflow.
    loops: list[~hpcflow.app.Loop]
        A list of Loop objects to include in the workflow.
    workflow:
        The associated concrete workflow.
    resources: dict[str, dict] | list[~hpcflow.app.ResourceSpec] | ~hpcflow.app.ResourceList
        Template-level resources to apply to all tasks as default values. This can be a
        dict that maps action scopes to resources (e.g. `{{"any": {{"num_cores": 2}}}}`)
        or a list of `ResourceSpec` objects, or a `ResourceList` object.
    environments:
        Environment specifiers, keyed by environment name.
    env_presets:
        The environment presets to use.
    source_file:
        The file this was derived from.
    store_kwargs:
        Additional arguments to pass to the persistent data store constructor.
    merge_resources:
        If True, merge template-level `resources` into element set resources. If False,
        template-level resources are ignored.
    merge_envs:
        Whether to merge the environments into task resources.
    inputs:
        Shared input values available to tasks, supplied as a list of InputValue objects
        or a parameter-to-value mapping. Local and upstream task sources take precedence.
    """

    _validation_schema: ClassVar[str] = "workflow_spec_schema.yaml"

    _child_objects: ClassVar[tuple[ChildObjectSpec, ...]] = (
        ChildObjectSpec(
            name="inputs",
            class_name="InputValue",
            is_multiple=True,
            dict_key_attr="parameter",
            dict_val_attr="value",
            parent_ref="_workflow_template",
        ),
        ChildObjectSpec(
            name="imports",
            class_name="Import",
            is_multiple=True,
            parent_ref="workflow_template",
            dict_key_attr="label",
        ),
        ChildObjectSpec(
            name="tasks",
            class_name="Task",
            is_multiple=True,
            parent_ref="workflow_template",
        ),
        ChildObjectSpec(
            name="loops",
            class_name="Loop",
            is_multiple=True,
            parent_ref="_workflow_template",
        ),
        ChildObjectSpec(
            name="resources",
            class_name="ResourceList",
            parent_ref="_workflow_template",
        ),
    )

    #: A string name for the workflow.
    name: str
    #: Documentation information.
    doc: list[str] | str | None = field(repr=False, default=None)
    #: A list of Import objects to use in the workflow.
    imports: list[Import] = field(default_factory=list)
    #: A list of Task objects to include in the workflow.
    tasks: list[Task] = field(default_factory=list)
    #: A list of Loop objects to include in the workflow.
    loops: list[Loop] = field(default_factory=list)
    #: The associated concrete workflow.
    workflow: Workflow | None = None
    #: Template-level resources to apply to all tasks as default values.
    resources: Resources = None
    config: dict = field(default_factory=lambda: {})
    #: Environment specifiers, keyed by environment name.
    environments: Mapping[str, Mapping[str, Any]] | None = None
    #: The environment presets to use.
    env_presets: str | list[str] | None = None
    #: The file this was derived from.
    source_file: str | None = field(default=None, compare=False)
    #: Additional arguments to pass to the persistent data store constructor.
    store_kwargs: dict[str, Any] = field(default_factory=dict)
    #: Whether to merge template-level `resources` into element set resources.
    merge_resources: bool = True
    #: Whether to merge the environments into task resources.
    merge_envs: bool = True
    #: Shared inputs used when no local or upstream task source is available.
    inputs: list[InputValue] | dict[str, Any] = field(default_factory=list)

    def __post_init__(self) -> None:
        #: String variables passed on creation (including defaults used); not persisted
        #: in the template itself, but recorded in the workflow creation info.
        self._creation_variables: dict[str, Any] = {}
        #: Results of `<<calc(...)>>` expressions, keyed by expression.
        self._creation_calculations: dict[str, Any] = {}

        self.inputs = self._app.InputValue.normalise(self.inputs)
        if duplicates := get_duplicate_items(
            [inp.normalised_inputs_path for inp in self.inputs]
        ):
            raise TaskTemplateMultipleInputValues(
                f"Workflow inputs have multiple value definitions: {duplicates!r}."
            )

        # TODO: in what scenario is the reindex required? are loops initialised?

        # replace metatasks with tasks
        new_tasks: list[Task] = []
        do_reindex = False
        reindex = {}
        for task_idx, i in enumerate(self.tasks):
            if isinstance(i, app.MetaTask):
                do_reindex = True
                tasks_from_meta = copy.deepcopy(i.tasks)
                reindex[task_idx] = [
                    len(new_tasks) + i for i in range(len(tasks_from_meta))
                ]
                new_tasks.extend(tasks_from_meta)
            else:
                reindex[task_idx] = [len(new_tasks)]
                new_tasks.append(i)
        if do_reindex:
            if self.loops:
                for loop_idx, loop in enumerate(cast("list[dict[str, Any]]", self.loops)):
                    loop["tasks"] = [j for i in loop["tasks"] for j in reindex[i]]
                    term_task = loop.get("termination_task")
                    if term_task is not None:
                        loop["termination_task"] = reindex[term_task][0]

        self.tasks = new_tasks

        resources = self._app.ResourceList.normalise(self.resources)
        self.resources = self._set_machine_agnostic_resource_defaults(resources)

        self._set_parent_refs()

        # merge template-level `resources` into task element set resources (this mutates
        # `tasks`, and should only happen on creation of the workflow template, not on
        # re-initialisation from a persistent workflow):
        if self.merge_resources:
            for task in self.tasks:
                for element_set in task.element_sets:
                    element_set.resources.merge_other(resources)
            self.merge_resources = False

        if self.merge_envs:
            self._merge_envs_into_task_resources()

        if self.doc and not isinstance(self.doc, list):
            self.doc = [self.doc]

        if self.config:
            # don't do a full validation (which would require loading the config file),
            # just check all specified keys are configurable:
            bad_keys = set(self.config) - set(self._app.config_options._configurable_keys)
            if bad_keys:
                raise ConfigNonConfigurableError(name=bad_keys)

    @classmethod
    def _set_machine_agnostic_resource_defaults(
        cls, resources: ResourceList
    ) -> ResourceList:
        """Set workflow-level resource defaults (to the "any" scope) that do not depend
        on the submission machine."""

        # set a random seed, if not set for the any scope:
        res_any = resources.get(scope=cls._app.ActionScope.any())
        res_defaults = cls._app.ResourceList.normalise(
            cls._app.ResourceSpec(
                random_seed=cast("int", ensure_seed(res_any.random_seed)),
            )
        )
        resources.merge_other(res_defaults)
        return resources

    def _postprocess_to_dict(self, dct: dict[str, Any]) -> dict[str, Any]:
        dct.pop("_creation_variables", None)
        dct.pop("_creation_calculations", None)
        return dct

    @property
    def script_base_dir(self) -> Path | None:
        """Base directory for relative snippets in a local template file.

        Templates created from strings or remote URLs retain their existing
        snippet lookup behavior.
        """
        if not self.source_file or "://" in self.source_file:
            return None
        return Path(self.source_file).parent

    @property
    def _inputs(self) -> dict[str, InputValue]:
        assert isinstance(self.inputs, list)
        return {inp.normalised_inputs_path: inp for inp in self.inputs}

    @property
    def _resources(self) -> ResourceList:
        res = self.resources
        assert isinstance(res, self._app.ResourceList)
        return res

    def _get_resources_copy(self) -> Iterator[ResourceSpec]:
        """
        Get a deep copy of the list of resources.
        """
        memo: dict[int, Any] = {}
        for spec in self._resources:
            yield copy.deepcopy(spec, memo)

    def _merge_envs_into_task_resources(self) -> None:
        self.merge_envs = False

        # disallow both `env_presets` and `environments` specifications:
        if self.env_presets and self.environments:
            raise ValueError(
                "Workflow template: specify at most one of `env_presets` and "
                "`environments`."
            )

        if not isinstance(self.env_presets, list):
            self.env_presets = [self.env_presets] if self.env_presets else []

        for task in self.tasks:
            # get applicable environments and environment preset names:
            try:
                schema = task.schema
            except ValueError:
                # TODO: consider multiple schemas
                raise NotImplementedError(
                    "Cannot merge environment presets into a task without multiple "
                    "schemas."
                )
            schema_presets = schema.environment_presets
            app_envs = {act.get_environment_name() for act in schema.actions}
            for es in task.element_sets:
                app_env_specs_i: Mapping[str, Mapping[str, Any]] | None = None
                if not es.environments and not es.env_preset:
                    # no task level envs/presets specified, so merge template-level:
                    if self.environments:
                        app_env_specs_i = {
                            key: self.environments[key]
                            for name in app_envs
                            if (
                                key := self._app.environment_name_key(
                                    name, self.environments
                                )
                            )
                            is not None
                        }
                        if app_env_specs_i:
                            self._app.logger.info(
                                f"(task {task.name!r}, element set {es.index}): using "
                                f"template-level requested `environment` specifiers: "
                                f"{app_env_specs_i!r}."
                            )
                            es.environments = app_env_specs_i

                    elif self.env_presets and schema_presets:
                        # take only the first applicable preset:
                        for app_preset in self.env_presets:
                            if app_preset in schema_presets:
                                es.env_preset = app_preset
                                app_env_specs_i = schema_presets[app_preset]
                                self._app.logger.info(
                                    f"(task {task.name!r}, element set {es.index}): using "
                                    f"template-level requested {app_preset!r} "
                                    f"`env_preset`: {app_env_specs_i!r}."
                                )
                                break

                    else:
                        # no env/preset applicable here (and no env/preset at task level),
                        # so apply a default preset if available:
                        if app_env_specs_i := (schema_presets or {}).get("", None):
                            self._app.logger.info(
                                f"(task {task.name!r}, element set {es.index}): setting "
                                f"to default (empty-string named) `env_preset`: "
                                f"{app_env_specs_i}."
                            )
                            es.env_preset = ""

                    if app_env_specs_i:
                        es.resources.merge_one(
                            self._app.ResourceSpec(
                                scope="any", environments=app_env_specs_i
                            )
                        )

    @classmethod
    @TimeIt.decorator
    def _from_data(
        cls,
        data: dict[str, Any],
        updates: dict[tuple[str | int, ...], Any] | None = None,
        resources: dict[str, Any] | None = None,
        config: dict[str, Any] | None = None,
        variables: dict[str, str] | Literal[False] | None = None,
        used_variables: dict[str, str] | None = None,
    ) -> WorkflowTemplate:
        """
        Generate a new workflow template from template data that has typically been
        read from a file or string.

        Parameters
        ----------
        data
            The template data.
        updates
            Any updates to apply to the template data, in the form of a dict whose keys
            are paths (as tuples of strings or ints) to the relevant datum, and whose
            values are the new values to use at those paths.
        resources
            Any updates to template-level resource items for the "any" scope. This is
            merged into `updates`.
        config
            Any updates to template-level config items. This is merged into `updates`.
        variables
            The string variables passed on creation, which are recorded in the creation
            information of any workflow generated from this template.
        used_variables
            Values substituted for string variables (including defaults used), which are
            also recorded.

        """
        updates = updates or {}
        for res_key, res_val in (resources or {}).items():
            updates[("resources", "any", res_key)] = res_val

        for conf_key, conf_val in (config or {}).items():
            updates[("config", conf_key)] = conf_val

        for upd_path, upd_val in updates.items():
            cls._app.logger.info(
                f"Updating workflow template data: {upd_path!r} to {upd_val!r}."
            )
            set_in_container(data, upd_path, upd_val, cast_indices=True, ensure_path=True)

        calculations: dict[str, Any] = {}
        data = resolve_workflow_input_references(
            data, input_value_cls=cls._app.InputValue, calculations=calculations
        )

        def _normalise_task_parametrisation(task_lst: list[WorkflowTemplateTaskData]):
            """
            For each dict in a list of task parametrisations, ensure the `schema` key is
            a list of values, and ensure `element_sets` are defined.

            This mutates `task_lst`.

            """
            # use element_sets if not already:
            task_dat: WorkflowTemplateTaskData
            for task_idx, task_dat in enumerate(task_lst):
                schema = task_dat.pop("schema")
                schema_list: list = schema if isinstance(schema, list) else [schema]
                if "element_sets" in task_dat:
                    # just update the schema to a list:
                    task_lst[task_idx]["schema"] = schema_list
                else:
                    # add a single element set, and update the schema to a list:
                    out_labels = task_dat.pop("output_labels", [])
                    condition = task_dat.pop("condition", None)
                    disable_array_outputs = task_dat.pop("disable_array_outputs", None)
                    save_files = task_dat.pop("save_files", None)
                    es_dat = cast("WorkflowTemplateElementSetData", task_dat)
                    new_task_dat: WorkflowTemplateTaskData = {
                        "schema": schema_list,
                        "element_sets": [es_dat],
                        "output_labels": out_labels,
                        "condition": condition,
                        "save_files": save_files,
                    }
                    if disable_array_outputs is not None:
                        new_task_dat["disable_array_outputs"] = disable_array_outputs
                    task_lst[task_idx] = new_task_dat
                # move sequences with `paths` (note: plural) to multi_path_sequences:
                for elem_set in task_lst[task_idx]["element_sets"]:
                    new_mps = []
                    seqs = elem_set.get("sequences", [])
                    seqs = list(seqs)  # copy
                    # loop in reverse so indices for pop are valid:
                    for seq_idx, seq_dat in zip(range(len(seqs) - 1, -1, -1), seqs[::-1]):
                        if "paths" in seq_dat:  # (note: plural)
                            # move to a multi-path sequence:
                            new_mps.append(elem_set["sequences"].pop(seq_idx))
                    elem_set.setdefault("multi_path_sequences", []).extend(new_mps[::-1])

        meta_tasks = data.pop("meta_tasks", {})
        if meta_tasks:
            for i in list(meta_tasks):
                _normalise_task_parametrisation(meta_tasks[i])
            new_task_dat: list[WorkflowTemplateTaskData] = []
            reindex = {}
            task_name_counts: DefaultDict[str, int] = defaultdict(int)
            task_uq_name_to_idx: dict[str, int] = {}
            for task_idx, task_dat in enumerate(data["tasks"]):

                task_name = task_dat["schema"]
                task_name_counts[task_name] += 1
                uq_str = ""
                if task_name_counts[task_name] > 1:
                    uq_str = f"_{task_name_counts[task_name]}"
                    if task_name_counts[task_name] == 2:
                        # include a _1 suffix in the first appearance of this task:
                        task_uq_name_to_idx[f"{task_name}_1"] = task_uq_name_to_idx.pop(
                            task_name
                        )
                task_uq_name_to_idx[f"{task_name}{uq_str}"] = task_idx

                if meta_task_dat := meta_tasks.get(task_dat["schema"]):
                    reindex[task_idx] = [
                        len(new_task_dat) + i for i in range(len(meta_task_dat))
                    ]

                    all_schema_names = [j for i in meta_task_dat for j in i["schema"]]

                    # update any parametrisation provided in the task list:
                    base_data = copy.deepcopy(meta_task_dat)

                    # any other keys in `task_dat` should be mappings whose keys are
                    # the schema name (within the meta task) optionally suffixed by
                    # a period and the element set index to which the updates should be
                    # copied (no integer suffix indicates the zeroth element set):
                    for k, v in task_dat.items():
                        if k == "schema":
                            continue

                        for elem_set_id, dat in v.items():

                            elem_set_id_split = elem_set_id.split(".")
                            try:
                                es_idx = int(elem_set_id_split[-1])
                                schema_name = ".".join(elem_set_id_split[:-1])
                            except ValueError:
                                es_idx = 0
                                schema_name = ".".join(elem_set_id_split)
                            schema_name = schema_name.strip(".")

                            # check valid schema name:
                            if schema_name not in all_schema_names:
                                raise UnknownMetaTaskConstitutiveSchema(
                                    f"Task schema with objective {schema_name!r} is not "
                                    f"part of the meta-task with objective "
                                    f"{task_dat['schema']!r}. The constitutive schemas of"
                                    f" this meta-task have objectives: "
                                    f"{all_schema_names!r}."
                                )

                            # copy `dat` to the correct schema and element set in the
                            # meta-task:
                            for s_idx, s in enumerate(base_data):
                                if s["schema"] == [schema_name]:
                                    if k == "inputs":
                                        # special case; merge inputs
                                        base_data[s_idx]["element_sets"][es_idx][
                                            k
                                        ].update(dat)
                                    elif k in (
                                        "output_labels",
                                        "condition",
                                        "disable_array_outputs",
                                    ):
                                        # task-level attributes; just overwrite
                                        base_data[s_idx][k] = dat
                                    else:
                                        # element set attributes; just overwrite
                                        base_data[s_idx]["element_sets"][es_idx][k] = dat

                    new_task_dat.extend(base_data)

                else:
                    reindex[task_idx] = [len(new_task_dat)]
                    new_task_dat.append(task_dat)

            data["tasks"] = new_task_dat

            # re-index loop task references (and convert to indices if names are used):
            if loops := data.get("loops"):
                for loop_idx, loop in enumerate(loops):
                    new_loop_tasks = []
                    for i in loop["tasks"]:
                        try:
                            new_idx = reindex[i]
                        except KeyError:
                            # loop tasks use unique task names
                            new_idx = reindex[task_uq_name_to_idx[i]]
                        for j in new_idx:
                            new_loop_tasks.append(j)

                    loops[loop_idx]["tasks"] = new_loop_tasks

                    term_task = loop.get("termination_task")
                    if term_task is not None:
                        try:
                            new_idx = reindex[term_task]
                        except KeyError:
                            # loop termination task uses a unique task name
                            new_idx = reindex[task_uq_name_to_idx[term_task]]
                        loops[loop_idx]["termination_task"] = new_idx[0]

        _normalise_task_parametrisation(data["tasks"])

        # extract out any template components:
        # TODO: TypedDict for data
        tcs: dict[str, list] = data.pop("template_components", {})

        # we almost certainly need task schemas loaded (which will ensure all other
        # template components are also loaded):
        cls._app._ensure_template_component("task_schemas")

        if params_dat := tcs.pop("parameters", []):
            parameters = cls._app.ParametersList.from_json_like(
                params_dat, shared_data=cls._app._shared_data
            )
            cls._app.parameters.add_objects(parameters, skip_duplicates=True)

        if cmd_files_dat := tcs.pop("command_files", []):
            cmd_files = cls._app.CommandFilesList.from_json_like(
                cmd_files_dat, shared_data=cls._app._shared_data
            )
            cls._app.command_files.add_objects(cmd_files, skip_duplicates=True)

        if envs_dat := tcs.pop("environments", []):
            envs = cls._app.EnvironmentsList.from_json_like(
                envs_dat, shared_data=cls._app._shared_data
            )
            cls._app.envs.add_objects(envs, skip_duplicates=True)

        if ts_dat := tcs.pop("task_schemas", []):
            task_schemas = cls._app.TaskSchemasList.from_json_like(
                ts_dat, shared_data=cls._app._shared_data
            )
            cls._app.task_schemas.add_objects(task_schemas, skip_duplicates=True)

        if mts_dat := tcs.pop("meta_task_schemas", []):
            meta_ts = [
                cls._app.MetaTaskSchema.from_json_like(
                    i, shared_data=cls._app.template_components
                )
                for i in mts_dat
            ]
            cls._app.task_schemas.add_objects(meta_ts, skip_duplicates=True)

        wkt = cls.from_json_like(data, shared_data=cls._app._shared_data)

        # print(f"WorkflowTemplate._from_data: {wkt=!r}")
        # TODO: what is this for!?
        # for idx, task in enumerate(wkt.tasks):
        #     if isinstance(task.schema, cls._app.MetaTaskSchema):
        #         print(f"{task=!r}")
        #         wkt.tasks[idx] = cls._app.MetaTask(schema=task.schema, tasks=task.tasks)
        wkt._creation_variables = {**(variables or {}), **(used_variables or {})}
        wkt._creation_calculations = calculations
        return wkt

    @classmethod
    @TimeIt.decorator
    def from_YAML_string(
        cls,
        string: str,
        variables: dict[str, str] | Literal[False] | None = None,
        updates: dict[tuple[str | int, ...], Any] | None = None,
        resources: dict[str, Any] | None = None,
        config: dict[str, Any] | None = None,
    ) -> WorkflowTemplate:
        """Load from a YAML string.

        Parameters
        ----------
        string
            The YAML string containing the workflow template parametrisation.
        variables
            String variables to substitute in `string`. Substitutions will be attempted if
            the YAML string looks to contain variable references (like "<<var:name>>"). If
            set to `False`, no substitutions will occur, which may result in an invalid
            workflow template!
        updates
            Any updates to apply to the template data, in the form of a dict whose keys
            are paths (as tuples of strings or ints) to the relevant datum, and whose
            values are the new values to use at those paths.
        resources
            Any updates to template-level resource items for the "any" scope. This is
            merged into `updates`.
        config
            Any updates to template-level config items. This is merged into `updates`.
        """
        used_variables: dict[str, str] = {}
        return cls._from_data(
            read_YAML_str(
                string,
                variables=variables,
                source="(from the inline workflow template definition)",
                used_variables=used_variables,
            ),
            updates=updates,
            resources=resources,
            config=config,
            variables=variables,
            used_variables=used_variables,
        )

    @classmethod
    def _check_name(cls, data: dict[str, Any], path: PathLike) -> None:
        """Check the workflow template data has a "name" key. If not, add a "name" key,
        using the file path stem.

        Note: this method mutates `data`.

        """
        if "name" not in data and path is not None:
            name = Path(path).stem
            cls._app.logger.info(
                f"using file name stem ({name!r}) as the workflow template name."
            )
            data["name"] = name

    @classmethod
    @TimeIt.decorator
    def from_YAML_file(
        cls,
        path: PathLike,
        variables: dict[str, str] | Literal[False] | None = None,
        updates: dict[tuple[str | int, ...], Any] | None = None,
        resources: dict[str, Any] | None = None,
        config: dict[str, Any] | None = None,
    ) -> WorkflowTemplate:
        """Load from a YAML file.

        Parameters
        ----------
        path
            The path to the YAML file containing the workflow template parametrisation.
        variables
            String variables to substitute in the file given by `path`. Substitutions will
            be attempted if the YAML file looks to contain variable references (like
            "<<var:name>>"). If set to `False`, no substitutions will occur, which may
            result in an invalid workflow template!
        updates
            Any updates to apply to the template data, in the form of a dict whose keys
            are paths (as tuples of strings or ints) to the relevant datum, and whose
            values are the new values to use at those paths.
        resources
            Any updates to template-level resource items for the "any" scope. This is
            merged into `updates`.
        config
            Any updates to template-level config items. This is merged into `updates`.

        """
        cls._app.logger.debug("parsing workflow template from a YAML file")
        path = resolve_workflow_template_path(path, "yaml")
        used_variables: dict[str, str] = {}
        data = read_YAML_file(path, variables=variables, used_variables=used_variables)
        cls._check_name(data, path)
        data["source_file"] = (
            None
            if path is None
            else (str(path) if "://" in str(path) else str(Path(path).resolve()))
        )
        return cls._from_data(
            data,
            updates=updates,
            resources=resources,
            config=config,
            variables=variables,
            used_variables=used_variables,
        )

    @classmethod
    @TimeIt.decorator
    def from_JSON_string(
        cls,
        string: str,
        variables: dict[str, str] | Literal[False] | None = None,
        updates: dict[tuple[str | int, ...], Any] | None = None,
        resources: dict[str, Any] | None = None,
        config: dict[str, Any] | None = None,
    ) -> WorkflowTemplate:
        """Load from a JSON string.

        Parameters
        ----------
        string
            The JSON string containing the workflow template parametrisation.
        variables
            String variables to substitute in `string`. Substitutions will be attempted if
            the JSON string looks to contain variable references (like "<<var:name>>"). If
            set to `False`, no substitutions will occur, which may result in an invalid
            workflow template!
        updates
            Any updates to apply to the template data, in the form of a dict whose keys
            are paths (as tuples of strings or ints) to the relevant datum, and whose
            values are the new values to use at those paths.
        resources
            Any updates to template-level resource items for the "any" scope. This is
            merged into `updates`.
        config
            Any updates to template-level config items. This is merged into `updates`.
        """
        used_variables: dict[str, str] = {}
        return cls._from_data(
            read_JSON_string(string, variables=variables, used_variables=used_variables),
            updates=updates,
            resources=resources,
            config=config,
            variables=variables,
            used_variables=used_variables,
        )

    @classmethod
    @TimeIt.decorator
    def from_JSON_file(
        cls,
        path: PathLike,
        variables: dict[str, str] | Literal[False] | None = None,
        updates: dict[tuple[str | int, ...], Any] | None = None,
        resources: dict[str, Any] | None = None,
        config: dict[str, Any] | None = None,
    ) -> WorkflowTemplate:
        """Load from a JSON file.

        Parameters
        ----------
        path
            The path to the JSON file containing the workflow template parametrisation.
        variables
            String variables to substitute in the file given by `path`. Substitutions will
            be attempted if the JSON file looks to contain variable references (like
            "<<var:name>>"). If set to `False`, no substitutions will occur, which may
            result in an invalid workflow template!
        updates
            Any updates to apply to the template data, in the form of a dict whose keys
            are paths (as tuples of strings or ints) to the relevant datum, and whose
            values are the new values to use at those paths.
        resources
            Any updates to template-level resource items for the "any" scope. This is
            merged into `updates`.
        config
            Any updates to template-level config items. This is merged into `updates`.
        """
        cls._app.logger.debug("parsing workflow template from a JSON file")
        path = resolve_workflow_template_path(path, "json")
        used_variables: dict[str, str] = {}
        data = read_JSON_file(path, variables=variables, used_variables=used_variables)
        cls._check_name(data, path)
        data["source_file"] = (
            None
            if path is None
            else (str(path) if "://" in str(path) else str(Path(path).resolve()))
        )
        return cls._from_data(
            data,
            updates=updates,
            resources=resources,
            config=config,
            variables=variables,
            used_variables=used_variables,
        )

    @classmethod
    @TimeIt.decorator
    def from_file(
        cls,
        path: PathLike,
        template_format: Literal["yaml", "json"] | None = None,
        variables: dict[str, str] | Literal[False] | None = None,
        updates: dict[tuple[str | int, ...], Any] | None = None,
        resources: dict[str, Any] | None = None,
        config: dict[str, Any] | None = None,
    ) -> WorkflowTemplate:
        """Load from either a YAML or JSON file, depending on the file extension.

        Parameters
        ----------
        path
            The path to the file containing the workflow template parametrisation.
        template_format
            The file format to expect at `path`. One of "json" or "yaml", if specified. By
            default, "yaml".
        variables
            String variables to substitute in the file given by `path`. Substitutions will
            be attempted if the file looks to contain variable references (like
            "<<var:name>>"). If set to `False`, no substitutions will occur, which may
            result in an invalid workflow template!
        updates
            Any updates to apply to the template data, in the form of a dict whose keys
            are paths (as tuples of strings or ints) to the relevant datum, and whose
            values are the new values to use at those paths.
        resources
            Any updates to template-level resource items for the "any" scope. This is
            merged into `updates`.
        config
            Any updates to template-level config items. This is merged into `updates`.
        """
        fmt = template_format.lower() if template_format else None
        path_ = Path(resolve_workflow_template_path(path, fmt) or ".")
        kwargs: WorkflowTemplateFromFileCommonArgs = {
            "path": path_,
            "variables": variables,
            "updates": updates,
            "resources": resources,
            "config": config,
        }
        if fmt == "yaml" or path_.suffix in (".yaml", ".yml"):
            return cls.from_YAML_file(**kwargs)
        elif fmt == "json" or path_.suffix in (".json", ".jsonc"):
            return cls.from_JSON_file(**kwargs)
        else:
            raise ValueError(
                f"Unknown workflow template file extension {path_.suffix!r}. Supported "
                f"template formats are {ALL_TEMPLATE_FORMATS!r}."
            )

    def _add_empty_task(self, task: Task, new_index: int, insert_ID: int) -> None:
        """Called by `Workflow._add_empty_task`."""
        assert self.workflow
        new_task_name = self.workflow._get_new_task_unique_name(task, new_index)

        task._insert_ID = insert_ID
        task._dir_name = f"task_{task.insert_ID}_{new_task_name}"
        task._element_sets = []  # element sets are added to the Task during add_elements

        task.workflow_template = self
        self.tasks.insert(new_index, task)

    def _add_empty_loop(self, loop: Loop) -> None:
        """Called by `Workflow._add_empty_loop`."""

        assert self.workflow
        if not loop.name:
            existing = {loop.name for loop in self.loops}
            new_idx = len(self.loops)
            while (name := f"loop_{new_idx}") in existing:
                new_idx += 1
            loop._name = name
        elif loop.name in self.workflow.loops.list_attrs():
            raise LoopAlreadyExistsError(loop.name, self.workflow.loops)

        loop._workflow_template = self
        self.loops.append(loop)

    def get_available_import_sources(
        self, input_statuses: Mapping[str, InputStatus]
    ) -> dict[str, list[InputSource]]:
        """Get all possible importable sources for the inputs provided."""
        importable_refs: DefaultDict[str, set[int]] = defaultdict(set)
        if not self.imports:
            return {}

        for inp_type in input_statuses:
            for import_idx, import_ in enumerate(self.imports):
                for i_param in import_.parameters:
                    if i_param.as_.typ == inp_type:
                        importable_refs[inp_type].add(import_idx)

        return {
            inp_type: [self._app.InputSource.import_(imp_ref) for imp_ref in import_refs]
            for inp_type, import_refs in importable_refs.items()
        }

    def _resolve_input_source_import_reference(self, source: InputSource):
        """Normalise the input source import reference to an integer import index."""
        if source.source_type is InputSourceType.IMPORT and isinstance(
            source.import_ref, str
        ):
            for idx, import_i in enumerate(self.imports):
                if import_i.label == source.import_ref:
                    source.import_ref = idx


def resolve_fsspec(
    path: PathLike, **kwargs
) -> tuple[AbstractFileSystem, str, str | None]:
    """
    Decide how to handle a particular virtual path.

    Parameters
    ----------
    kwargs
        This can include a `password` key, for connections via SSH.

    """

    path_s = str(path)
    fs: AbstractFileSystem
    if path_s.endswith(".zip"):
        # `url_to_fs` does not seem to work for zip combos e.g. `zip::ssh://`, so we
        # construct a `ZipFileSystem` ourselves and assume it is signified only by the
        # file extension:
        fs, pw = ask_pw_on_auth_exc(
            ZipFileSystem,
            fo=path_s,
            mode="r",
            target_options=kwargs or {},
            add_pw_to="target_options",
        )
        path_s = ""

    else:
        (fs, path_s), pw = ask_pw_on_auth_exc(url_to_fs, path_s, **kwargs)
        path_s = str(Path(path_s).as_posix())
        if isinstance(fs, LocalFileSystem):
            path_s = str(Path(path_s).resolve())

    return fs, path_s, pw


@dataclass(frozen=True)
class ArrayOutput:
    """Saved output array data and metadata in requested run-ID order.

    For a scalar run ID, ``data`` is that run's array; metadata arrays still have
    one entry. For multiple IDs, ``data`` is stacked when no shape metadata is
    present and all shapes match, otherwise it is a list. ``shape`` is omitted
    when none of the source archives has shape metadata.

    Member outputs have one row per saved member, even for a scalar run ID.
    ``member_idx`` contains the original outer member indices, or -1 for whole-value
    entries in mixed archives. It is None for ordinary non-member archives.
    """

    name: str
    data: np.ndarray | list[np.ndarray]
    task_insert_ID: np.ndarray
    task_idx: np.ndarray
    element_idx: np.ndarray
    element_ID: np.ndarray
    iteration_idx: np.ndarray
    iteration_ID: np.ndarray
    action_idx: np.ndarray
    run_idx: np.ndarray
    run_ID: np.ndarray
    shape: np.ndarray | None = None
    member_idx: np.ndarray | None = None

    @property
    def dtype(self) -> np.dtype:
        """Data dtype, or NumPy's common dtype for list-backed arrays."""
        if isinstance(self.data, np.ndarray):
            return self.data.dtype
        return np.result_type(*(array.dtype for array in self.data))

    def __repr__(self) -> str:
        attributes = []
        for field in fields(self):
            value = getattr(self, field.name)
            if field.name == "name":
                formatted = repr(self.name)
            elif field.name == "data":
                formatted = (
                    f"{self.data.shape}"
                    if isinstance(self.data, np.ndarray)
                    else f"{shorten_list_str(array.shape for array in self.data)}"
                )
            else:
                formatted = "None" if value is None else shorten_list_str(value.tolist())
            attributes.append(f"    {field.name}={formatted},")
            if field.name == "name":
                attributes.append(f"    dtype={self.dtype},")
        return f"{self.__class__.__name__}(\n" + "\n".join(attributes) + "\n)"


@dataclass(frozen=True)
class _ShapeGroupedArray:
    """Rectangular arrays grouped by shape, indexed in metadata order."""

    groups: tuple[np.ndarray, ...]
    group_idx: np.ndarray
    row_idx: np.ndarray

    @property
    def dtype(self) -> np.dtype:
        return self.groups[0].dtype

    @property
    def ndim(self) -> int:
        return self.groups[0].ndim

    def __len__(self) -> int:
        return len(self.group_idx)

    def __getitem__(self, index: SupportsIndex) -> np.ndarray:
        return self.groups[self.group_idx[index]][self.row_idx[index]]


@dataclass(frozen=True)
class _ArrayOutputArchive:
    """Array data and per-run/member metadata loaded from an NPZ archive."""

    data: np.ndarray | _ShapeGroupedArray | ChunkedArray
    task_insert_ID: np.ndarray
    task_idx: np.ndarray
    element_idx: np.ndarray
    element_ID: np.ndarray
    iteration_idx: np.ndarray
    iteration_ID: np.ndarray
    action_idx: np.ndarray
    run_idx: np.ndarray
    run_ID: np.ndarray
    shape: np.ndarray | None = None
    member_idx: np.ndarray | None = None


def _resolve_array_output_dtype(
    name: str, existing: np.dtype, new: np.dtype, *, action: str
) -> np.dtype:
    """Return the dtype to store ``name`` with, given existing and new entry dtypes.

    Dtypes must match exactly, except that fixed-width string dtypes of the same kind
    (``U`` or ``S``) may differ in width, in which case the wider one is used so
    that e.g. ``<U2`` labels and ``<U6`` labels can share an archive.
    """
    if existing == new:
        return existing
    if existing.kind == new.kind and existing.kind in "US":
        return np.result_type(existing, new)
    raise TypeError(
        f"Cannot {action} array output {name!r}: dtype {new} is incompatible with "
        f"existing dtype {existing}."
    )


@dataclass(frozen=True)
class _IterationData:
    id_: int
    idx: int


def load_workflow_config(
    func: Callable[Concatenate[S, P], T],
) -> Callable[Concatenate[S, P], T]:
    """Decorator to apply workflow-level config items during execution of a Workflow
    method."""

    @wraps(func)
    def wrapped(self: S, *args: P.args, **kwargs: P.kwargs) -> T:

        updates = self.template.config
        if updates:
            with self._app.config._with_updates(updates):
                return func(self, *args, **kwargs)
        else:
            return func(self, *args, **kwargs)

    return wrapped


class Workflow(AppAware):
    """
    A concrete workflow.

    Parameters
    ----------
    workflow_ref:
        A path to a persistent workflow, a registered workflow name, or a local
        submission ID reported by the app `show` command. Path objects and explicit
        path strings are always interpreted as paths.
        The ID ``-1`` selects the most recently submitted registered workflow.
    store_fmt:
        The format of persistent store to use. Used to select the store manager class.
    fs_kwargs:
        Additional arguments to pass when resolving a virtual workflow reference.
    kwargs:
        For compatibility during pre-stable development phase.
    """

    _default_ts_fmt: ClassVar[str] = r"%Y-%m-%d %H:%M:%S.%f"
    _default_ts_name_fmt: ClassVar[str] = r"%Y-%m-%d_%H%M%S"
    _input_files_dir_name: ClassVar[str] = "input_files"
    _exec_dir_name: ClassVar[str] = "execute"

    def __init__(
        self,
        workflow_ref: str | Path | int,
        store_fmt: str | None = None,
        fs_kwargs: dict[str, Any] | None = None,
        **kwargs,
    ):
        if isinstance(workflow_ref, int):
            path = self._app._get_workflow_path_from_local_ID(workflow_ref)
        elif isinstance(workflow_ref, str):
            path = Path(workflow_ref)
            from hpcflow.sdk.monitoring.references import (
                is_path_reference,
                resolve_records,
                resolve_workflow_path,
            )
            from hpcflow.sdk.monitoring.registry import SubmissionRegistry

            if not is_path_reference(workflow_ref):
                records = SubmissionRegistry(self._app).read().records
                if resolve_records(records, workflow_ref):
                    path = resolve_workflow_path(records, workflow_ref)
        else:
            path = workflow_ref

        self._app.logger.info(f"loading workflow from path: {path}")
        fs_path = str(path)
        fs, path_s, _ = resolve_fsspec(path, **(fs_kwargs or {}))
        store_fmt = store_fmt or infer_store(fs_path, fs)
        store_cls = store_cls_from_str(store_fmt)

        self.path = path_s

        # assigned on first access:
        self._ts_fmt: str | None = None
        self._ts_name_fmt: str | None = None
        self._creation_info: CreationInfo | None = None
        self._name: str | None = None
        self._template: WorkflowTemplate | None = None
        self._template_components: TemplateComponents | None = None
        self._tasks: WorkflowTaskList | None = None
        self._loops: WorkflowLoopList | None = None
        self._submissions: list[Submission] | None = None

        self._store = store_cls(self._app, self, self.path, fs)
        self._in_batch_mode = False  # flag to track when processing batch updates

        self._use_merged_parameters_cache = False
        self._merged_parameters_cache: dict[
            tuple[str | None, tuple[tuple[str, tuple[int, ...] | int], ...]], Any
        ] = {}

        # store indices of updates during batch update, so we can revert on failure:
        self._pending = self._get_empty_pending()

        # reassigned within `ElementActionRun.raise_on_failure_threshold` context manager:
        self._is_tracking_unset: bool = False
        self._tracked_unset: dict[str, UnsetParamTracker] | None = None

    def reload(self) -> Self:
        """Reload the workflow from disk."""
        return self.__class__(self.url)

    @property
    def name(self) -> str:
        """
        The name of the workflow.

        The workflow name may be different from the template name, as it includes the
        creation date-timestamp if generated.
        """
        if not self._name:
            self._name = self._store.get_name()
        return self._name

    @property
    def url(self) -> str:
        """An fsspec URL for this workflow."""
        if self._store.fs:
            if self._store.fs.protocol == "zip":
                return self._store.fs.of.path
            elif self._store.fs.protocol == ("file", "local"):
                return self.path
        raise NotImplementedError("Only (local) zip and local URLs provided for now.")

    @property
    def store_format(self) -> str:
        """
        The format of the workflow's persistent store.
        """
        return self._store._name

    @classmethod
    @TimeIt.decorator
    def from_template(
        cls,
        template: WorkflowTemplate,
        path: PathLike = None,
        name: str | None = None,
        name_add_timestamp: bool | None = None,
        name_use_dir: bool | None = None,
        overwrite: bool = False,
        store: str = DEFAULT_STORE_FORMAT,
        ts_fmt: str | None = None,
        ts_name_fmt: str | None = None,
        store_kwargs: dict[str, Any] | None = None,
        status: Status | None = None,
        copy_source_file: bool = True,
    ) -> Workflow:
        """Generate from a `WorkflowTemplate` object.

        Parameters
        ----------
        template:
            The WorkflowTemplate object to make persistent.
        path:
            The directory in which the workflow will be generated. If not specified, the
            config item `default_workflow_path` will be used; if that is not set, the
            current directory is used.
        name
            The name to use for the workflow. If not provided, the name will be set to
            that of the template (optionally suffixed by a date-timestamp if
            `name_add_timestamp` is True).
        name_add_timestamp
            If True, suffix the name with a date-timestamp. A default value can be set
            with the config item `workflow_name_add_timestamp`; otherwise set to `True`.
        name_use_dir
            If True, and `name_add_timestamp` is also True, the workflow directory name
            will be just the date-timestamp, and will be contained within a parent
            directory corresponding to the workflow name. A default value can be set
            with config the item `workflow_name_use_dir`; otherwise set to `False`.
        overwrite:
            If True and the workflow directory (`path` + `name`) already exists, the
            existing directory will be overwritten.
        store:
            The persistent store to use for this workflow.
        ts_fmt:
            The datetime format to use for storing datetimes. Datetimes are always stored
            in UTC (because Numpy does not store time zone info), so this should not
            include a time zone name.
        ts_name_fmt:
            The datetime format to use when generating the workflow name, where it
            includes a timestamp.
        store_kwargs:
            Keyword arguments to pass to the store's `write_empty_workflow` method.
        copy_source_file:
            Copy the original template file into the workflow's artifacts directory.
            Disable for temporary planning when only the parsed template is needed.
            The template's source path and script base directory are preserved.
        """
        if status:
            status.update("Generating empty workflow...")
        try:
            wk = cls._write_empty_workflow(
                template=template,
                path=path,
                name=name,
                name_add_timestamp=name_add_timestamp,
                name_use_dir=name_use_dir,
                overwrite=overwrite,
                store=store,
                ts_fmt=ts_fmt,
                ts_name_fmt=ts_name_fmt,
                store_kwargs=store_kwargs,
                copy_source_file=copy_source_file,
            )
            with (
                wk._store.cached_load(),
                wk.batch_update(is_workflow_creation=True),
                wk._store.cache_ctx(),
            ):
                for idx, task in enumerate(template.tasks):
                    if status:
                        status.update(
                            f"Adding task {idx + 1}/{len(template.tasks)} "
                            f"({task.name!r})..."
                        )
                    wk._add_task(task)
                if template.loops:
                    if status:
                        status.update(
                            f"Preparing to add {len(template.loops)} loops; building "
                            f"cache..."
                        )

                    for loop in template.loops:
                        loop._validate_against_workflow(wk)
                    # TODO: if loop with non-initialisable actions, will fail
                    cache = LoopCache.build(workflow=wk, loops=template.loops)
                    for idx, loop in enumerate(template.loops):
                        if status:
                            status.update(
                                f"Adding loop {idx + 1}/"
                                f"{len(template.loops)} ({loop.name!r})"
                            )
                        wk._add_loop(loop, cache=cache, status=status)
                    if status:
                        status.update(
                            f"Added {len(template.loops)} loops. "
                            f"Committing to store..."
                        )
                elif status:
                    status.update("Committing to store...")
        except (Exception, NotImplementedError):
            if status:
                status.stop()
            raise
        return wk

    @classmethod
    @TimeIt.decorator
    def from_YAML_file(
        cls,
        YAML_path: PathLike,
        path: PathLike = None,
        name: str | None = None,
        name_add_timestamp: bool | None = None,
        name_use_dir: bool | None = None,
        overwrite: bool = False,
        store: str = DEFAULT_STORE_FORMAT,
        ts_fmt: str | None = None,
        ts_name_fmt: str | None = None,
        store_kwargs: dict[str, Any] | None = None,
        variables: dict[str, str] | Literal[False] | None = None,
        updates: dict[tuple[str | int, ...], Any] | None = None,
        resources: dict[str, Any] | None = None,
        config: dict[str, Any] | None = None,
        status: Status | None = None,
    ) -> Workflow:
        """Generate from a YAML file.

        Parameters
        ----------
        YAML_path:
            The path to a workflow template in the YAML file format.
        path:
            The directory in which the workflow will be generated. If not specified, the
            config item `default_workflow_path` will be used; if that is not set, the
            current directory is used.
        name
            The name to use for the workflow. If not provided, the name will be set to
            that of the template (optionally suffixed by a date-timestamp if
            `name_add_timestamp` is True).
        name_add_timestamp
            If True, suffix the name with a date-timestamp. A default value can be set
            with the config item `workflow_name_add_timestamp`; otherwise set to `True`.
        name_use_dir
            If True, and `name_add_timestamp` is also True, the workflow directory name
            will be just the date-timestamp, and will be contained within a parent
            directory corresponding to the workflow name. A default value can be set
            with the config item `workflow_name_use_dir`; otherwise set to `False`.
        overwrite:
            If True and the workflow directory (`path` + `name`) already exists, the
            existing directory will be overwritten.
        store:
            The persistent store to use for this workflow.
        ts_fmt:
            The datetime format to use for storing datetimes. Datetimes are always stored
            in UTC (because Numpy does not store time zone info), so this should not
            include a time zone name.
        ts_name_fmt:
            The datetime format to use when generating the workflow name, where it
            includes a timestamp.
        store_kwargs:
            Keyword arguments to pass to the store's `write_empty_workflow` method.
        variables:
            String variables to substitute in the file given by `YAML_path`. Substitutions
            will be attempted if the YAML file looks to contain variable references (like
            "<<var:name>>"). If set to `False`, no substitutions will occur, which may
            result in an invalid workflow template!
        updates
            Any updates to apply to the template data, in the form of a dict whose keys
            are paths (as tuples of strings or ints) to the relevant datum, and whose
            values are the new values to use at those paths.
        resources
            Any updates to template-level resource items for the "any" scope. This is
            merged into `updates`.
        config
            Any updates to template-level config items. This is merged into `updates`.
        """
        template = cls._app.WorkflowTemplate.from_YAML_file(
            path=YAML_path,
            variables=variables,
            updates=updates,
            resources=resources,
            config=config,
        )
        return cls.from_template(
            template,
            path,
            name,
            name_add_timestamp,
            name_use_dir,
            overwrite,
            store,
            ts_fmt,
            ts_name_fmt,
            store_kwargs,
            status,
        )

    @classmethod
    def from_YAML_string(
        cls,
        YAML_str: str,
        path: PathLike = None,
        name: str | None = None,
        name_add_timestamp: bool | None = None,
        name_use_dir: bool | None = None,
        overwrite: bool = False,
        store: str = DEFAULT_STORE_FORMAT,
        ts_fmt: str | None = None,
        ts_name_fmt: str | None = None,
        store_kwargs: dict[str, Any] | None = None,
        variables: dict[str, str] | Literal[False] | None = None,
        updates: dict[tuple[str | int, ...], Any] | None = None,
        resources: dict[str, Any] | None = None,
        config: dict[str, Any] | None = None,
        status: Status | None = None,
    ) -> Workflow:
        """Generate from a YAML string.

        Parameters
        ----------
        YAML_str:
            The YAML string containing a workflow template parametrisation.
        path:
            The directory in which the workflow will be generated. If not specified, the
            config item `default_workflow_path` will be used; if that is not set, the
            current directory is used.
        name
            The name to use for the workflow. If not provided, the name will be set to
            that of the template (optionally suffixed by a date-timestamp if
            `name_add_timestamp` is True).
        name_add_timestamp
            If True, suffix the name with a date-timestamp.  A default value can be set
            with the config item `workflow_name_add_timestamp`; otherwise set to `True`.
        name_use_dir
            If True, and `name_add_timestamp` is also True, the workflow directory name
            will be just the date-timestamp, and will be contained within a parent
            directory corresponding to the workflow name. A default value can be set
            with the config item `workflow_name_use_dir`; otherwise set to `False`.
        overwrite:
            If True and the workflow directory (`path` + `name`) already exists, the
            existing directory will be overwritten.
        store:
            The persistent store to use for this workflow.
        ts_fmt:
            The datetime format to use for storing datetimes. Datetimes are always stored
            in UTC (because Numpy does not store time zone info), so this should not
            include a time zone name.
        ts_name_fmt:
            The datetime format to use when generating the workflow name, where it
            includes a timestamp.
        store_kwargs:
            Keyword arguments to pass to the store's `write_empty_workflow` method.
        variables:
            String variables to substitute in the string `YAML_str`. Substitutions will be
            attempted if the YAML string looks to contain variable references (like
            "<<var:name>>"). If set to `False`, no substitutions will occur, which may
            result in an invalid workflow template!
        updates
            Any updates to apply to the template data, in the form of a dict whose keys
            are paths (as tuples of strings or ints) to the relevant datum, and whose
            values are the new values to use at those paths.
        resources
            Any updates to template-level resource items for the "any" scope. This is
            merged into `updates`.
        config
            Any updates to template-level config items. This is merged into `updates`.
        """
        template = cls._app.WorkflowTemplate.from_YAML_string(
            string=YAML_str,
            variables=variables,
            updates=updates,
            resources=resources,
            config=config,
        )
        return cls.from_template(
            template,
            path,
            name,
            name_add_timestamp,
            name_use_dir,
            overwrite,
            store,
            ts_fmt,
            ts_name_fmt,
            store_kwargs,
            status,
        )

    @classmethod
    def from_JSON_file(
        cls,
        JSON_path: PathLike,
        path: PathLike = None,
        name: str | None = None,
        name_add_timestamp: bool | None = None,
        name_use_dir: bool | None = None,
        overwrite: bool = False,
        store: str = DEFAULT_STORE_FORMAT,
        ts_fmt: str | None = None,
        ts_name_fmt: str | None = None,
        store_kwargs: dict[str, Any] | None = None,
        variables: dict[str, str] | Literal[False] | None = None,
        updates: dict[tuple[str | int, ...], Any] | None = None,
        resources: dict[str, Any] | None = None,
        config: dict[str, Any] | None = None,
        status: Status | None = None,
    ) -> Workflow:
        """Generate from a JSON file.

        Parameters
        ----------
        JSON_path:
            The path to a workflow template in the JSON file format.
        path:
            The directory in which the workflow will be generated. If not specified, the
            config item `default_workflow_path` will be used; if that is not set, the
            current directory is used.
        name
            The name to use for the workflow. If not provided, the name will be set to
            that of the template (optionally suffixed by a date-timestamp if
            `name_add_timestamp` is True).
        name_add_timestamp
            If True, suffix the name with a date-timestamp.  A default value can be set
            with the config item `workflow_name_add_timestamp`; otherwise set to `True`.
        name_use_dir
            If True, and `name_add_timestamp` is also True, the workflow directory name
            will be just the date-timestamp, and will be contained within a parent
            directory corresponding to the workflow name. A default value can be set
            with the config item `workflow_name_use_dir`; otherwise set to `False`.
        overwrite:
            If True and the workflow directory (`path` + `name`) already exists, the
            existing directory will be overwritten.
        store:
            The persistent store to use for this workflow.
        ts_fmt:
            The datetime format to use for storing datetimes. Datetimes are always stored
            in UTC (because Numpy does not store time zone info), so this should not
            include a time zone name.
        ts_name_fmt:
            The datetime format to use when generating the workflow name, where it
            includes a timestamp.
        store_kwargs:
            Keyword arguments to pass to the store's `write_empty_workflow` method.
        variables:
            String variables to substitute in the file given by `JSON_path`. Substitutions
            will be attempted if the JSON file looks to contain variable references (like
            "<<var:name>>"). If set to `False`, no substitutions will occur, which may
            result in an invalid workflow template!
        updates
            Any updates to apply to the template data, in the form of a dict whose keys
            are paths (as tuples of strings or ints) to the relevant datum, and whose
            values are the new values to use at those paths.
        resources
            Any updates to template-level resource items for the "any" scope. This is
            merged into `updates`.
        config
            Any updates to template-level config items. This is merged into `updates`.
        """
        template = cls._app.WorkflowTemplate.from_JSON_file(
            path=JSON_path,
            variables=variables,
            updates=updates,
            resources=resources,
            config=config,
        )
        return cls.from_template(
            template,
            path,
            name,
            name_add_timestamp,
            name_use_dir,
            overwrite,
            store,
            ts_fmt,
            ts_name_fmt,
            store_kwargs,
            status,
        )

    @classmethod
    def from_JSON_string(
        cls,
        JSON_str: str,
        path: PathLike = None,
        name: str | None = None,
        name_add_timestamp: bool | None = None,
        name_use_dir: bool | None = None,
        overwrite: bool = False,
        store: str = DEFAULT_STORE_FORMAT,
        ts_fmt: str | None = None,
        ts_name_fmt: str | None = None,
        store_kwargs: dict[str, Any] | None = None,
        variables: dict[str, str] | Literal[False] | None = None,
        updates: dict[tuple[str | int, ...], Any] | None = None,
        resources: dict[str, Any] | None = None,
        config: dict[str, Any] | None = None,
        status: Status | None = None,
    ) -> Workflow:
        """Generate from a JSON string.

        Parameters
        ----------
        JSON_str:
            The JSON string containing a workflow template parametrisation.
        path:
            The directory in which the workflow will be generated. If not specified, the
            config item `default_workflow_path` will be used; if that is not set, the
            current directory is used.
        name
            The name to use for the workflow. If not provided, the name will be set to
            that of the template (optionally suffixed by a date-timestamp if
            `name_add_timestamp` is True).
        name_add_timestamp
            If True, suffix the name with a date-timestamp. A default value can be set
            with the config item `workflow_name_add_timestamp`; otherwise set to `True`.
        name_use_dir
            If True, and `name_add_timestamp` is also True, the workflow directory name
            will be just the date-timestamp, and will be contained within a parent
            directory corresponding to the workflow name. A default value can be set
            with the config item `workflow_name_use_dir`; otherwise set to `False`.
        overwrite:
            If True and the workflow directory (`path` + `name`) already exists, the
            existing directory will be overwritten.
        store:
            The persistent store to use for this workflow.
        ts_fmt:
            The datetime format to use for storing datetimes. Datetimes are always stored
            in UTC (because Numpy does not store time zone info), so this should not
            include a time zone name.
        ts_name_fmt:
            The datetime format to use when generating the workflow name, where it
            includes a timestamp.
        store_kwargs:
            Keyword arguments to pass to the store's `write_empty_workflow` method.
        variables:
            String variables to substitute in the string `JSON_str`. Substitutions will be
            attempted if the JSON string looks to contain variable references (like
            "<<var:name>>"). If set to `False`, no substitutions will occur, which may
            result in an invalid workflow template!
        updates
            Any updates to apply to the template data, in the form of a dict whose keys
            are paths (as tuples of strings or ints) to the relevant datum, and whose
            values are the new values to use at those paths.
        resources
            Any updates to template-level resource items for the "any" scope. This is
            merged into `updates`.
        config
            Any updates to template-level config items. This is merged into `updates`.
        """
        template = cls._app.WorkflowTemplate.from_JSON_string(
            string=JSON_str,
            variables=variables,
            updates=updates,
            resources=resources,
            config=config,
        )
        return cls.from_template(
            template,
            path,
            name,
            name_add_timestamp,
            name_use_dir,
            overwrite,
            store,
            ts_fmt,
            ts_name_fmt,
            store_kwargs,
            status,
        )

    @classmethod
    @TimeIt.decorator
    def from_file(
        cls,
        template_path: PathLike,
        template_format: Literal["json", "yaml"] | None = None,
        path: str | None = None,
        name: str | None = None,
        name_add_timestamp: bool | None = None,
        name_use_dir: bool | None = None,
        overwrite: bool = False,
        store: str = DEFAULT_STORE_FORMAT,
        ts_fmt: str | None = None,
        ts_name_fmt: str | None = None,
        store_kwargs: dict[str, Any] | None = None,
        variables: dict[str, str] | Literal[False] | None = None,
        updates: dict[tuple[str | int, ...], Any] | None = None,
        resources: dict[str, Any] | None = None,
        config: dict[str, Any] | None = None,
        status: Status | None = None,
    ) -> Workflow:
        """Generate from either a YAML or JSON file, depending on the file extension.

        Parameters
        ----------
        template_path:
            The path to a template file in YAML or JSON format, and with a ".yml",
            ".yaml", or ".json" extension.
        template_format:
            If specified, one of "json" or "yaml". This forces parsing from a particular
            format regardless of the file extension.
        path:
            The directory in which the workflow will be generated. If not specified, the
            config item `default_workflow_path` will be used; if that is not set, the
            current directory is used.
        name
            The name to use for the workflow. If not provided, the name will be set to
            that of the template (optionally suffixed by a date-timestamp if
            `name_add_timestamp` is True).
        name_add_timestamp
            If True, suffix the name with a date-timestamp. A default value can be set
            with the config item `workflow_name_add_timestamp`; otherwise set to `True`.
        name_use_dir
            If True, and `name_add_timestamp` is also True, the workflow directory name
            will be just the date-timestamp, and will be contained within a parent
            directory corresponding to the workflow name. A default value can be set
            with the config item `workflow_name_use_dir`; otherwise set to `False`.
        overwrite:
            If True and the workflow directory (`path` + `name`) already exists, the
            existing directory will be overwritten.
        store:
            The persistent store to use for this workflow.
        ts_fmt:
            The datetime format to use for storing datetimes. Datetimes are always stored
            in UTC (because Numpy does not store time zone info), so this should not
            include a time zone name.
        ts_name_fmt:
            The datetime format to use when generating the workflow name, where it
            includes a timestamp.
        store_kwargs:
            Keyword arguments to pass to the store's `write_empty_workflow` method.
        variables:
            String variables to substitute in the file given by `template_path`.
            Substitutions will be attempted if the file looks to contain variable
            references (like "<<var:name>>"). If set to `False`, no substitutions will
            occur, which may result in an invalid workflow template!
        updates
            Any updates to apply to the template data, in the form of a dict whose keys
            are paths (as tuples of strings or ints) to the relevant datum, and whose
            values are the new values to use at those paths.
        resources
            Any updates to template-level resource items for the "any" scope. This is
            merged into `updates`.
        config
            Any updates to template-level config items. This is merged into `updates`.
        """
        try:
            template = cls._app.WorkflowTemplate.from_file(
                template_path,
                template_format,
                variables=variables,
                updates=updates,
                resources=resources,
                config=config,
            )
        except Exception:
            if status:
                status.stop()
            raise
        return cls.from_template(
            template,
            path,
            name,
            name_add_timestamp,
            name_use_dir,
            overwrite,
            store,
            ts_fmt,
            ts_name_fmt,
            store_kwargs,
            status,
        )

    @classmethod
    @TimeIt.decorator
    def from_template_data(
        cls,
        template_name: str,
        imports: list[Import] | None = None,
        tasks: list[Task] | None = None,
        loops: list[Loop] | None = None,
        resources: Resources = None,
        environments: Mapping[str, Mapping[str, Any]] | None = None,
        config: dict | None = None,
        path: PathLike | None = None,
        workflow_name: str | None = None,
        name_add_timestamp: bool | None = None,
        name_use_dir: bool | None = None,
        overwrite: bool = False,
        store: str = DEFAULT_STORE_FORMAT,
        ts_fmt: str | None = None,
        ts_name_fmt: str | None = None,
        store_kwargs: dict[str, Any] | None = None,
        inputs: list[InputValue] | dict[str, Any] | None = None,
    ) -> Workflow:
        """Generate from the data associated with a WorkflowTemplate object.

        Parameters
        ----------
        template_name
            The name to use for the new workflow template, from which the new workflow
            will be generated.
        imports
            A list of imports objects to be used in the workflow.
        tasks:
            List of Task objects to add to the new workflow.
        loops:
            List of Loop objects to add to the new workflow.
        inputs:
            Shared workflow-template input values. Task sources take precedence.
        resources:
            Mapping of action scopes to resource requirements, to be applied to all
            element sets in the workflow. `resources` specified in an element set take
            precedence of those defined here for the whole workflow.
        environments:
            Environment specifiers, keyed by environment name.
        config:
            Configuration items that should be set whenever the resulting workflow is
            loaded. This includes config items that apply during workflow execution.
        path:
            The directory in which the workflow will be generated. If not specified, the
            config item `default_workflow_path` will be used; if that is not set, the
            current directory is used.
        workflow_name
            The name to use for the workflow. If not provided, the name will be set to
            that of the template (optionally suffixed by a date-timestamp if
            `name_add_timestamp` is True).
        name_add_timestamp
            If True, suffix the workflow name with a date-timestamp. A default value can
            be set with the config item `workflow_name_add_timestamp`; otherwise set to
            `True`.
        name_use_dir
            If True, and `name_add_timestamp` is also True, the workflow directory name
            will be just the date-timestamp, and will be contained within a parent
            directory corresponding to the workflow name. A default value can be set
            with the config item `workflow_name_use_dir`; otherwise set to `False`.
        overwrite:
            If True and the workflow directory (`path` + `name`) already exists, the
            existing directory will be overwritten.
        store:
            The persistent store to use for this workflow.
        ts_fmt:
            The datetime format to use for storing datetimes. Datetimes are always stored
            in UTC (because Numpy does not store time zone info), so this should not
            include a time zone name.
        ts_name_fmt:
            The datetime format to use when generating the workflow name, where it
            includes a timestamp.
        store_kwargs:
            Keyword arguments to pass to the store's `write_empty_workflow` method.
        """
        template = cls._app.WorkflowTemplate(
            template_name,
            imports=imports or [],
            tasks=tasks or [],
            loops=loops or [],
            resources=resources,
            environments=environments,
            config=config or {},
            inputs=inputs or [],
        )
        return cls.from_template(
            template,
            path,
            workflow_name,
            name_add_timestamp,
            name_use_dir,
            overwrite,
            store,
            ts_fmt,
            ts_name_fmt,
            store_kwargs,
        )

    @TimeIt.decorator
    def _add_empty_task(
        self,
        task: Task,
        new_index: int | None = None,
    ) -> WorkflowTask:
        if new_index is None:
            new_index = self.num_tasks

        insert_ID = self.num_added_tasks

        # make a copy with persistent schema inputs:
        task_c, _ = task.to_persistent(self, insert_ID)

        # add to the WorkflowTemplate:
        self.template._add_empty_task(task_c, new_index, insert_ID)

        # create and insert a new WorkflowTask:
        self.tasks.add_object(
            self._app.WorkflowTask.new_empty_task(self, task_c, new_index),
            index=new_index,
        )

        # update persistent store:
        task_js, temp_comps_js = task_c.to_json_like()
        assert temp_comps_js is not None
        self._store.add_template_components(temp_comps_js)
        self._store.add_task(
            new_index, cast("Mapping", task_js), task_c.num_all_schema_actions
        )

        # update in-memory workflow template components:
        temp_comps = cast(
            "_TemplateComponents",
            self._app.template_components_from_json_like(temp_comps_js),
        )
        for comp_type, comps in temp_comps.items():
            ol = self.__template_components[comp_type]
            for comp in comps:
                comp._set_hash()
                if comp not in ol:
                    self._pending["template_components"][comp_type].append(
                        ol.add_object(comp, skip_duplicates=False)
                    )

        self._pending["tasks"].append(new_index)
        return self.tasks[new_index]

    def _get_task_conditions(self) -> dict[int, TaskCondition]:
        """Get a mapping of task IDs to parsed task conditions as tuples containing the
        source task ID, whether the source is an input or output, and the parameter
        type."""
        return {
            task.insert_ID: cast("TaskCondition", task.validate_condition())
            for task in self.tasks
            if task.template.condition
        }

    @TimeIt.decorator
    def _add_task(self, task: Task, new_index: int | None = None) -> None:
        new_wk_task = self._add_empty_task(task=task, new_index=new_index)
        new_wk_task._add_elements(element_sets=task.element_sets, propagate_to={})

    def add_task(self, task: Task, new_index: int | None = None) -> None:
        """
        Add a task to this workflow.
        """
        with self._store.cached_load(), self.batch_update():
            self._add_task(task, new_index=new_index)

    def add_task_after(self, new_task: Task, task_ref: Task | None = None) -> None:
        """Add a new task after the specified task.

        Parameters
        ----------
        task_ref
            If not given, the new task will be added at the end of the workflow.
        """
        new_index = (
            task_ref.index + 1 if task_ref and task_ref.index is not None else None
        )
        self.add_task(new_task, new_index)
        # TODO: add new downstream elements?

    def add_task_before(self, new_task: Task, task_ref: Task | None = None) -> None:
        """Add a new task before the specified task.

        Parameters
        ----------
        task_ref
            If not given, the new task will be added at the beginning of the workflow.
        """
        new_index = task_ref.index if task_ref else 0
        self.add_task(new_task, new_index)
        # TODO: add new downstream elements?

    @TimeIt.decorator
    def _add_empty_loop(self, loop: Loop, cache: LoopCache) -> WorkflowLoop:
        """Add a new loop (zeroth iterations only) to the workflow."""

        new_index = self.num_loops

        # don't modify passed object:
        loop_c = copy.deepcopy(loop)

        # add to the WorkflowTemplate:
        self.template._add_empty_loop(loop_c)

        # all these element iterations will be initialised for the new loop:
        iter_IDs = cache.get_iter_IDs(loop_c)
        iter_loop_idx = cache.get_iter_loop_indices(iter_IDs)

        # create and insert a new WorkflowLoop:
        new_loop = self._app.WorkflowLoop.new_empty_loop(
            index=new_index,
            workflow=self,
            template=loop_c,
            iter_loop_idx=iter_loop_idx,
        )
        self.loops.add_object(new_loop)
        wk_loop = self.loops[new_index]

        # update any child loops of the new loop to include their new parent:
        for chd_loop in wk_loop.get_child_loops():
            chd_loop._update_parents(wk_loop)

        loop_js, _ = loop_c.to_json_like()

        # update persistent store:
        self._store.add_loop(
            loop_template=cast("Mapping", loop_js),
            iterable_parameters=wk_loop.iterable_parameters,
            output_parameters=wk_loop.output_parameters,
            parents=wk_loop.parents,
            num_added_iterations=wk_loop.num_added_iterations,
            iter_IDs=iter_IDs,
        )

        self._pending["loops"].append(new_index)

        # update cache loop indices:
        cache.update_loop_indices(new_loop_name=loop_c.name or "", iter_IDs=iter_IDs)

        return wk_loop

    @TimeIt.decorator
    def _add_loop(
        self, loop: Loop, cache: LoopCache | None = None, status: Status | None = None
    ) -> None:
        loop._validate_against_workflow(self)
        cache_ = cache or LoopCache.build(workflow=self, loops=[loop])
        new_wk_loop = self._add_empty_loop(loop, cache_)
        if loop.num_iterations is not None:
            # fixed number of iterations, so add remaining N > 0 iterations:
            if status:
                status_prev = status.status
            for iter_idx in range(loop.num_iterations - 1):
                if status:
                    status.update(
                        f"{status_prev}: iteration {iter_idx + 2}/{loop.num_iterations}."
                    )
                new_wk_loop.add_iteration(cache=cache_, status=status)

    def add_loop(self, loop: Loop) -> None:
        """Add a loop to a subset of workflow tasks."""
        with self._store.cached_load(), self.batch_update():
            self._add_loop(loop)

    @property
    def creation_info(self) -> CreationInfo:
        """
        The creation descriptor for the workflow.
        """
        if not self._creation_info:
            info = self._store.get_creation_info()
            # TODO: using `info.get` for backwards compatibility; can change with next
            # major release
            self._creation_info = {
                "app_info": info["app_info"],
                "create_time": parse_timestamp(info["create_time"], self.ts_fmt),
                "id": info["id"],
                "user_name": info.get("user_name"),
                "user_orcid": info.get("user_orcid"),
                "user_affiliations": info.get("user_affiliations"),
                "variables": info.get("variables", {}),
                "calculations": info.get("calculations", {}),
                "command_line": info.get("command_line"),
            }
        return self._creation_info

    @property
    def id_(self) -> str:
        """
        The ID of this workflow.
        """
        return self.creation_info["id"]

    @property
    def ts_fmt(self) -> str:
        """
        The timestamp format.
        """
        if not self._ts_fmt:
            self._ts_fmt = self._store.get_ts_fmt()
        return self._ts_fmt

    @property
    def ts_name_fmt(self) -> str:
        """
        The timestamp format for names.
        """
        if not self._ts_name_fmt:
            self._ts_name_fmt = self._store.get_ts_name_fmt()
        return self._ts_name_fmt

    @property
    def template_components(self) -> TemplateComponents:
        """
        The template components used for this workflow.
        """
        if self._template_components is None:
            with self._store.cached_load():
                tc_js = self._store.get_template_components()
            self._template_components = self._app.template_components_from_json_like(
                tc_js
            )
        return self._template_components

    @property
    def __template_components(self) -> _TemplateComponents:
        return cast("_TemplateComponents", self.template_components)

    @property
    def template(self) -> WorkflowTemplate:
        """
        The template that this workflow was made from.
        """
        if self._template is None:
            with self._store.cached_load():
                temp_js = self._store.get_template()

                # TODO: insert_ID and id_ are the same thing:
                for task in cast("list[dict]", temp_js["tasks"]):
                    task.pop("id_", None)

                template = self._app.WorkflowTemplate.from_json_like(
                    temp_js, cast("dict", self.template_components)
                )
                template.workflow = self
            self._template = template

        return self._template

    @property
    @TimeIt.decorator
    def tasks(self) -> WorkflowTaskList:
        """
        The tasks in this workflow.
        """
        if self._tasks is None:
            with self._store.cached_load():
                all_tasks: Iterable[StoreTask] = self._store.get_tasks()
                self._tasks = self._app.WorkflowTaskList(
                    self._app.WorkflowTask(
                        workflow=self,
                        template=self.template.tasks[task.index],
                        index=task.index,
                        element_IDs=task.element_IDs,
                    )
                    for task in all_tasks
                )

        return self._tasks

    @property
    def loops(self) -> WorkflowLoopList:
        """
        The loops in this workflow.
        """

        def repack_iteration_tuples(
            num_added_iterations: list[list[list[int] | int]],
        ) -> Iterator[tuple[tuple[int, ...], int]]:
            """
            Unpacks a very ugly type from the persistence layer, turning it into
            something we can process into a dict more easily. This in turn is caused
            by JSON and Zarr not really understanding tuples as such.
            """
            for item in num_added_iterations:
                # Convert the outside to a tuple and narrow the inner types
                key_vec, count = item
                yield tuple(cast("list[int]", key_vec)), cast("int", count)

        if self._loops is None:
            with self._store.cached_load():
                self._loops = self._app.WorkflowLoopList(
                    self._app.WorkflowLoop(
                        index=idx,
                        workflow=self,
                        template=self.template.loops[idx],
                        parents=loop_dat["parents"],
                        num_added_iterations=dict(
                            repack_iteration_tuples(loop_dat["num_added_iterations"])
                        ),
                        iterable_parameters=loop_dat["iterable_parameters"],
                        output_parameters=loop_dat["output_parameters"],
                    )
                    for idx, loop_dat in self._store.get_loops().items()
                )
        return self._loops

    @property
    @TimeIt.decorator
    def submissions(self) -> list[Submission]:
        """
        The job submissions done by this workflow.
        """
        if self._submissions is None:
            self._app.persistence_logger.debug("loading workflow submissions")
            with self._store.cached_load():
                subs: list[Submission] = []
                for idx, sub_dat in self._store.get_submissions().items():
                    sub = self._app.Submission.from_json_like(
                        {"index": idx, **cast("dict", sub_dat)}
                    )
                    sub.workflow = self
                    subs.append(sub)
                self._submissions = subs
        return self._submissions

    @property
    def num_added_tasks(self) -> int:
        """
        The total number of added tasks.
        """
        return self._store._get_num_total_added_tasks()

    @TimeIt.decorator
    def get_store_EARs(self, id_lst: Iterable[int]) -> Sequence[StoreEAR]:
        """
        Get the persistent element action runs.
        """
        return self._store.get_EARs(id_lst)

    @TimeIt.decorator
    def get_store_element_iterations(
        self, id_lst: Iterable[int]
    ) -> Sequence[StoreElementIter]:
        """
        Get the persistent element iterations.
        """
        return self._store.get_element_iterations(id_lst)

    @TimeIt.decorator
    def get_store_elements(self, id_lst: Iterable[int]) -> Sequence[StoreElement]:
        """
        Get the persistent elements.
        """
        return self._store.get_elements(id_lst)

    @TimeIt.decorator
    def get_store_tasks(self, id_lst: Iterable[int]) -> Sequence[StoreTask]:
        """
        Get the persistent tasks.
        """
        return self._store.get_tasks_by_IDs(id_lst)

    def get_element_iteration_IDs_from_EAR_IDs(self, id_lst: Iterable[int]) -> list[int]:
        """
        Get the element iteration IDs of EARs.
        """
        return [ear.elem_iter_ID for ear in self.get_store_EARs(id_lst)]

    def get_element_IDs_from_EAR_IDs(self, id_lst: Iterable[int]) -> list[int]:
        """
        Get the element IDs of EARs.
        """
        iter_IDs = self.get_element_iteration_IDs_from_EAR_IDs(id_lst)
        return [itr.element_ID for itr in self.get_store_element_iterations(iter_IDs)]

    def get_task_IDs_from_element_IDs(self, id_lst: Iterable[int]) -> list[int]:
        """
        Get the task IDs of elements.
        """
        return [elem.task_ID for elem in self.get_store_elements(id_lst)]

    def get_EAR_IDs_of_tasks(self, id_lst: Iterable[int]) -> list[int]:
        """Get EAR IDs belonging to multiple tasks."""
        return [ear.id_ for ear in self.get_EARs_of_tasks(id_lst)]

    def get_EARs_of_tasks(self, id_lst: Iterable[int]) -> Iterator[ElementActionRun]:
        """Get EARs belonging to multiple tasks."""
        for id_ in id_lst:
            for elem in self.tasks.get(insert_ID=id_).elements[:]:
                for iter_ in elem.iterations:
                    yield from iter_.action_runs

    def get_element_iterations_of_tasks(
        self, id_lst: Iterable[int]
    ) -> Iterator[ElementIteration]:
        """Get element iterations belonging to multiple tasks."""
        for id_ in id_lst:
            for elem in self.tasks.get(insert_ID=id_).elements[:]:
                yield from elem.iterations

    @dataclass
    class _IndexPath1:
        elem: int
        task: int

    @TimeIt.decorator
    def __get_elements_by_task_idx(
        self, element_idx_by_task: dict[int, set[int]]
    ) -> dict[int, dict[int, Element]]:
        return {
            task_idx: {
                idx: element
                for idx, element in zip(
                    elem_indices, self.tasks[task_idx].elements[list(elem_indices)]
                )
            }
            for task_idx, elem_indices in element_idx_by_task.items()
        }

    @TimeIt.decorator
    def get_elements_from_IDs(self, id_lst: Iterable[int]) -> list[Element]:
        """Return element objects from a list of IDs."""

        store_elems = self.get_store_elements(id_lst)
        store_tasks = self.get_store_tasks(el.task_ID for el in store_elems)

        element_idx_by_task: dict[int, set[int]] = defaultdict(set)
        index_paths: list[Workflow._IndexPath1] = []
        for elem, task in zip(store_elems, store_tasks):
            elem_idx = task.element_IDs.index(elem.id_)
            index_paths.append(Workflow._IndexPath1(elem_idx, task.index))
            element_idx_by_task[task.index].add(elem_idx)

        elements_by_task = self.__get_elements_by_task_idx(element_idx_by_task)

        return [elements_by_task[path.task][path.elem] for path in index_paths]

    @TimeIt.decorator
    def get_element_iterations_from_IDs(
        self, id_lst: Iterable[int]
    ) -> list[ElementIteration]:
        """Return element iteration objects from a list of IDs."""

        id_lst = list(id_lst)
        store_iters = self.get_store_element_iterations(id_lst)
        store_elems = self.get_store_elements(it.element_ID for it in store_iters)
        store_tasks = self.get_store_tasks(el.task_ID for el in store_elems)

        # parent elements are built without their iteration data, which is loaded on
        # demand; this avoids retrieving the full iteration/run history of an element
        # when only a few of its iterations are requested:
        elements: dict[int, Element] = {}
        for elem, task in zip(store_elems, store_tasks):
            if elem.id_ not in elements:
                elements[elem.id_] = self._app.Element(
                    task=self.tasks[task.index],
                    **{
                        k: v
                        for k, v in elem.to_dict(None).items()
                        if k not in ("task_ID", "iterations")
                    },
                )

        iter_dicts = self._store.get_element_iteration_dicts(id_lst)

        return [
            self._app.ElementIteration(
                element=(element := elements[itr.element_ID]),
                index=element.iteration_IDs.index(itr.id_),
                **{k: v for k, v in iter_dat.items() if k != "element_ID"},
            )
            for itr, iter_dat in zip(store_iters, iter_dicts)
        ]

    @dataclass
    class _IndexPath3:
        run: int
        act: int
        iter: int
        elem: int
        task: int

    @overload
    def get_EARs_from_IDs(self, ids: Iterable[int]) -> list[ElementActionRun]: ...

    @overload
    def get_EARs_from_IDs(self, ids: int) -> ElementActionRun: ...

    @TimeIt.decorator
    def get_EARs_from_IDs(
        self, ids: Iterable[int] | int, as_dict: bool = False
    ) -> list[ElementActionRun] | dict[int, ElementActionRun] | ElementActionRun:
        """Get element action run objects from a list of IDs."""
        id_lst = [ids] if isinstance(ids, int) else list(ids)

        with self._store.cached_load(), self._store.cache_ctx():

            self._app.persistence_logger.debug(
                f"get_EARs_from_IDs: {len(id_lst)} EARs: {shorten_list_str(id_lst)}."
            )

            store_EARs = self.get_store_EARs(id_lst)
            store_iters = self.get_store_element_iterations(
                ear.elem_iter_ID for ear in store_EARs
            )
            store_elems = self.get_store_elements(it.element_ID for it in store_iters)
            store_tasks = self.get_store_tasks(el.task_ID for el in store_elems)

            # to allow for bulk retrieval of elements/iterations
            element_idx_by_task: dict[int, set[int]] = defaultdict(set)
            iter_idx_by_task_elem: dict[int, dict[int, set[int]]] = defaultdict(
                lambda: defaultdict(set)
            )

            index_paths: list[Workflow._IndexPath3] = []
            for rn, it, el, tk in zip(store_EARs, store_iters, store_elems, store_tasks):
                act_idx = rn.action_idx
                run_idx = (
                    it.EAR_IDs[act_idx].index(rn.id_) if it.EAR_IDs is not None else -1
                )
                iter_idx = el.iteration_IDs.index(it.id_)
                elem_idx = tk.element_IDs.index(el.id_)
                index_paths.append(
                    Workflow._IndexPath3(run_idx, act_idx, iter_idx, elem_idx, tk.index)
                )
                element_idx_by_task[tk.index].add(elem_idx)
                iter_idx_by_task_elem[tk.index][elem_idx].add(iter_idx)

            # retrieve elements/iterations:
            iters = {
                task_idx: {
                    elem_i.index: {
                        iter_idx: elem_i.iterations[iter_idx]
                        for iter_idx in iter_idx_by_task_elem[task_idx][elem_i.index]
                    }
                    for elem_i in self.tasks[task_idx].elements[list(elem_idxes)]
                }
                for task_idx, elem_idxes in element_idx_by_task.items()
            }

            result = {}
            for path in index_paths:
                run = (
                    iters[path.task][path.elem][path.iter]
                    .actions[path.act]
                    .runs[path.run]
                )
                result[run.id_] = run

            if not as_dict:
                res_lst = list(result.values())
                return res_lst[0] if isinstance(ids, int) else res_lst

            return result

    @TimeIt.decorator
    def get_all_elements(self) -> list[Element]:
        """
        Get all elements in the workflow.
        """
        return self.get_elements_from_IDs(range(self.num_elements))

    @TimeIt.decorator
    def get_all_element_iterations(self) -> list[ElementIteration]:
        """
        Get all iterations in the workflow.
        """
        return self.get_element_iterations_from_IDs(range(self.num_element_iterations))

    @TimeIt.decorator
    def get_all_EARs(self) -> list[ElementActionRun]:
        """
        Get all runs in the workflow.
        """
        return self.get_EARs_from_IDs(range(self.num_EARs))

    @contextmanager
    def batch_update(self, is_workflow_creation: bool = False) -> Iterator[None]:
        """A context manager that batches up structural changes to the workflow and
        commits them to disk all together when the context manager exits."""

        if self._in_batch_mode:
            yield
        else:
            try:
                self._app.persistence_logger.info(
                    f"entering batch update (is_workflow_creation={is_workflow_creation!r})"
                )
                self._in_batch_mode = True
                yield

            except Exception:
                self._in_batch_mode = False
                self._store._pending.reset()

                for task in self.tasks:
                    task._reset_pending_element_IDs()
                    task.template._reset_pending_element_sets()

                for loop in self.loops:
                    loop._reset_pending_num_added_iters()
                    loop._reset_pending_parents()

                self._reject_pending()

                if is_workflow_creation:
                    # creation failed, so no need to keep the newly generated workflow:
                    self._store.delete_no_confirm()
                    self._store.reinstate_replaced_dir()

                raise

            else:
                if self._store._pending:
                    for task in self.tasks:
                        task._accept_pending_element_IDs()
                        task.template._accept_pending_element_sets()

                    for loop in self.loops:
                        loop._accept_pending_num_added_iters()
                        loop._accept_pending_parents()

                    # TODO: handle errors in commit pending?
                    self._store._pending.commit_all()
                    self._accept_pending()

                if is_workflow_creation:
                    self._store.remove_replaced_dir()

                self._app.persistence_logger.info("exiting batch update")
                self._in_batch_mode = False

    @contextmanager
    def cached_merged_parameters(self):
        if self._use_merged_parameters_cache:
            yield
        else:
            try:
                self._app.logger.debug("entering merged-parameters cache.")
                self._use_merged_parameters_cache = True
                yield
            finally:
                self._app.logger.debug("exiting merged-parameters cache.")
                self._use_merged_parameters_cache = False
                self._merged_parameters_cache = {}  # reset the cache

    @classmethod
    def temporary_rename(cls, path: str, fs: AbstractFileSystem) -> str:
        """Rename an existing same-path workflow (directory) so we can restore it if
        workflow creation fails.

        Renaming will occur until the successfully completed. This means multiple new
        paths may be created, where only the final path should be considered the
        successfully renamed workflow. Other paths will be deleted."""

        all_replaced: list[str] = []

        @cls._app.perm_error_retry()
        def _temp_rename(path: str, fs: AbstractFileSystem) -> str:
            temp_ext = "".join(random.choices(string.ascii_letters, k=10))
            replaced = str(Path(f"{path}.{temp_ext}").as_posix())
            cls._app.persistence_logger.debug(
                f"temporary_rename: _temp_rename: {path!r} --> {replaced!r}."
            )
            all_replaced.append(replaced)
            try:
                fs.rename(path, replaced, recursive=True)
            except TypeError:
                # `SFTPFileSystem.rename` has no `recursive` argument:
                fs.rename(path, replaced)
            return replaced

        @cls._app.perm_error_retry()
        def _remove_path(path: str, fs: AbstractFileSystem) -> None:
            cls._app.persistence_logger.debug(
                f"temporary_rename: _remove_path: {path!r}."
            )
            while fs.exists(path):
                fs.rm(path, recursive=True)
                time.sleep(0.5)

        _temp_rename(path, fs)

        for path in all_replaced[:-1]:
            _remove_path(path, fs)

        return all_replaced[-1]

    @classmethod
    @TimeIt.decorator
    def _write_empty_workflow(
        cls,
        template: WorkflowTemplate,
        *,
        path: PathLike | None = None,
        name: str | None = None,
        name_add_timestamp: bool | None = None,
        name_use_dir: bool | None = None,
        overwrite: bool | None = False,
        store: str = DEFAULT_STORE_FORMAT,
        ts_fmt: str | None = None,
        ts_name_fmt: str | None = None,
        fs_kwargs: dict[str, Any] | None = None,
        store_kwargs: dict[str, Any] | None = None,
        copy_source_file: bool = True,
    ) -> Workflow:
        """
        Parameters
        ----------
        template
            The workflow description to instantiate.
        path
            The directory in which the workflow will be generated. If not specified, the
            config item `default_workflow_path` will be used; if that is not set, the
            current directory is used.
        name
            The name to use for the workflow. If not provided, the name will be set to
            that of the template (optionally suffixed by a date-timestamp if
            `name_add_timestamp` is True).
        name_add_timestamp
            If True, suffix the name with a date-timestamp. A default value can be set
            with the config item `workflow_name_add_timestamp`; otherwise set to `True`.
        name_use_dir
            If True, and `name_add_timestamp` is also True, the workflow directory name
            will be just the date-timestamp, and will be contained within a parent
            directory corresponding to the workflow name. A default value can be set
            with the config item `workflow_name_use_dir`; otherwise set to `False`.
        """

        if name_use_dir is None:
            # use value from the config if available
            if (cfg_use_dir := cls._app.config.workflow_name_use_dir) is not None:
                name_use_dir = cfg_use_dir
            else:
                name_use_dir = False

        if name_add_timestamp is None:
            # use value from the config if available
            if (cfg_add_ts := cls._app.config.workflow_name_add_timestamp) is not None:
                name_add_timestamp = cfg_add_ts
            else:
                name_add_timestamp = True

        # store all times in UTC, since NumPy doesn't support time zone info:
        ts_utc = current_timestamp()
        ts = normalise_timestamp(ts_utc)

        ts_name_fmt = ts_name_fmt or cls._default_ts_name_fmt
        ts_fmt = ts_fmt or cls._default_ts_fmt

        parent_dir = Path(path or cls._app.config.default_workflow_path or ".")

        wk_name = name or template.name
        wk_dir_name = wk_name
        if name_add_timestamp:
            timestamp = ts.strftime(ts_name_fmt)
            if name_use_dir:
                wk_dir_name = timestamp
                parent_dir = parent_dir.joinpath(wk_name)
            else:
                wk_dir_name += f"_{timestamp}"
            wk_name += f"_{timestamp}"

        fs_kwargs = fs_kwargs or {}
        fs, _, pw = resolve_fsspec(parent_dir, **fs_kwargs)
        wk_path = str(parent_dir.joinpath(wk_dir_name))

        replaced_wk = None
        if fs.exists(wk_path):
            cls._app.logger.debug("workflow path exists")
            if overwrite:
                cls._app.logger.debug("renaming existing workflow path")
                replaced_wk = cls.temporary_rename(wk_path, fs)
            else:
                raise ValueError(
                    f"Path already exists: {wk_path} on file system " f"{fs!r}."
                )

        class PersistenceGrabber:
            """An object to pass to ResourceSpec.make_persistent that pretends to be a
            Workflow object, so we can pretend to make template-level inputs/resources
            persistent before the workflow exists."""

            def __init__(self) -> None:
                self.__ps: list[tuple[Any, ParamSource]] = []

            def _add_parameter_data(self, data: Any, source: ParamSource) -> int:
                ref = len(self.__ps)
                self.__ps.append((data, source))
                return ref

            def get_parameter_data(self, data_idx: int) -> Any:
                return self.__ps[data_idx - 1][0]

            def check_parameters_exist(self, id_lst: int | list[int]) -> bool:
                r = range(len(self.__ps))
                if isinstance(id_lst, int):
                    return id_lst in r
                else:
                    return all(id_ in r for id_ in id_lst)

            def write_persistence_data_to_workflow(self, workflow: Workflow) -> None:
                for dat_i, source_i in self.__ps:
                    workflow._add_parameter_data(dat_i, source_i)

        # make template-level inputs/resources think they are persistent:
        grabber = PersistenceGrabber()
        param_src: ParamSource = {"type": "workflow_resources"}
        for res_i_copy in template._get_resources_copy():
            res_i_copy.make_persistent(grabber, param_src)

        inputs_copy = copy.deepcopy(list(template._inputs.values()))
        for inp in inputs_copy:
            inp.make_persistent(grabber, {"type": "workflow_input"})
        template_data = {
            k: v for k, v in template.to_dict().items() if k not in {"tasks", "loops"}
        }
        template_data["inputs"] = inputs_copy
        template_js_, template_sh = template.to_json_like(dct=template_data)
        template_js: TemplateMeta = {
            **cast("TemplateMeta", template_js_),  # Trust me, bro!
            "tasks": [],
            "loops": [],
        }

        store_kwargs = store_kwargs if store_kwargs else template.store_kwargs
        store_cls = store_cls_from_str(store)
        store_cls.write_empty_workflow(
            app=cls._app,
            template_js=template_js,
            template_components_js=template_sh or {},
            wk_path=wk_path,
            fs=fs,
            name=wk_name,
            replaced_wk=replaced_wk,
            creation_info={
                "app_info": cls._app.get_info(),
                "create_time": ts_utc.strftime(ts_fmt),
                "id": str(uuid4()),
                "user_name": cls._app.config.user_name,
                "user_orcid": cls._app.config.user_orcid,
                "user_affiliations": cls._app.config.user_affiliations,
                "variables": json.loads(
                    json.dumps(template._creation_variables, default=str)
                ),
                "calculations": json.loads(
                    json.dumps(template._creation_calculations, default=str)
                ),
                "command_line": cls._app.run_time_info.command_line,
            },
            ts_fmt=ts_fmt,
            ts_name_fmt=ts_name_fmt,
            **store_kwargs,
        )

        fs_kwargs = {"password": pw, **fs_kwargs}
        wk = cls(wk_path, store_fmt=store, fs_kwargs=fs_kwargs)

        # actually make template inputs/resources persistent, now the workflow exists:
        grabber.write_persistence_data_to_workflow(wk)

        if copy_source_file and template.source_file:
            wk.artifacts_path.mkdir(exist_ok=False)
            src = Path(template.source_file)
            shutil.copy(src, wk.artifacts_path.joinpath(src.name))

        return wk

    def zip(
        self,
        path: str = ".",
        *,
        log: str | None = None,
        overwrite: bool = False,
        include_execute: bool = False,
        include_rechunk_backups: bool = False,
        consolidate: bool = True,
        status: bool = True,
        temp_dir: str | Path | None = None,
    ) -> str:
        """
        Convert the workflow to a zipped form.

        Parameters
        ----------
        path:
            Path at which to create the new zipped workflow. If this is an existing
            directory, the zip file will be created within this directory. Otherwise,
            this path is assumed to be the full file path to the new zip file.
        consolidate:
            If True (default), first consolidate array-output shard archives into a
            single file per output (see :meth:`consolidate_array_outputs`); zipping many
            small shard files is much slower than zipping one file per output.
        temp_dir:
            Existing directory for decompressed source buffers during consolidation.
            Defaults to a unique subdirectory of ``parameters/array_outputs/.tmp/``.
            Temporary subdirectories are cleaned up afterward. Replacement archives are
            created beside their destination to preserve atomic replacement.
        """
        if consolidate and self._store._features.edit:
            self.consolidate_array_outputs(status=status, temp_dir=temp_dir)
        return self._store.zip(
            path=path,
            log=log,
            overwrite=overwrite,
            include_execute=include_execute,
            include_rechunk_backups=include_rechunk_backups,
            status=status,
        )

    def unzip(self, path: str = ".", *, log: str | None = None) -> str:
        """
        Convert the workflow to an unzipped form.

        Parameters
        ----------
        path:
            Path at which to create the new unzipped workflow. If this is an existing
            directory, the new workflow directory will be created within this directory.
            Otherwise, this path will represent the new workflow directory path.
        """
        return self._store.unzip(path=path, log=log)

    def copy(self, path: str | Path = ".") -> Path:
        """Copy the workflow to a new path and return the copied workflow path."""
        return self._store.copy(path)

    def delete(self) -> None:
        """
        Delete the persistent data.
        """
        self._store.delete()

    def _delete_no_confirm(self) -> None:
        self._store.delete_no_confirm()

    def get_parameters(self, id_lst: Iterable[int], **kwargs) -> Sequence[StoreParameter]:
        """
        Get parameters known to the workflow.

        Output-member references are resolved here to the indexed value from their
        producing whole output. The member itself remains a deferred reference in
        persistent storage, so callers should use this API rather than reading the
        backing store directly.

        Parameter
        ---------
        id_lst:
            The indices of the parameters to retrieve.

        Keyword Arguments
        -----------------
        dataset_copy: bool
            For Zarr stores only. If True, copy arrays as NumPy arrays.
        """
        parameters = self._store.get_parameters(id_lst, **kwargs)
        member_sources = {
            parameter.id_: parameter.source
            for parameter in parameters
            if parameter.source.get("type") == "output_member"
        }
        members = (
            self._store.get_output_members(member_sources, **kwargs)
            if member_sources
            else {}
        )
        for idx, parameter in enumerate(parameters):
            if parameter.id_ in members:
                parameters[idx] = members[parameter.id_]
        return parameters

    @TimeIt.decorator
    def get_parameter_sources(self, id_lst: Iterable[int]) -> list[ParamSource]:
        """
        Get parameter sources known to the workflow.

        An output-member reference has the same source as its producing whole
        output; its member index is metadata for value resolution, not a separate
        producer.
        """
        sources = self._store.get_parameter_sources(id_lst)
        parent_ids = list(
            {
                source["parameter_ID"]
                for source in sources
                if source.get("type") == "output_member"
            }
        )
        parents = (
            dict(zip(parent_ids, self.get_parameter_sources(parent_ids)))
            if parent_ids
            else {}
        )
        return [
            (
                parents[source["parameter_ID"]]
                if source.get("type") == "output_member"
                else source
            )
            for source in sources
        ]

    @TimeIt.decorator
    def get_parameter_set_statuses(self, id_lst: Iterable[int]) -> list[bool]:
        """
        Get whether some parameters are set.

        An output-member reference is set exactly when its producing whole output
        is set.
        """
        ids = list(id_lst)
        sources = self._store.get_parameter_sources(ids)
        statuses = self._store.get_parameter_set_statuses(ids)
        parent_ids = list(
            {
                source["parameter_ID"]
                for source in sources
                if source.get("type") == "output_member"
            }
        )
        parents = (
            dict(zip(parent_ids, self.get_parameter_set_statuses(parent_ids)))
            if parent_ids
            else {}
        )
        return [
            (
                parents[source["parameter_ID"]]
                if source.get("type") == "output_member"
                else status
            )
            for source, status in zip(sources, statuses)
        ]

    @TimeIt.decorator
    def get_parameter(self, index: int, **kwargs) -> StoreParameter:
        """
        Get a single parameter.

        Parameter
        ---------
        index:
            The index of the parameter to retrieve.

        Keyword Arguments
        -----------------
        dataset_copy: bool
            For Zarr stores only. If True, copy arrays as NumPy arrays.
        """
        return self.get_parameters((index,), **kwargs)[0]

    @TimeIt.decorator
    def get_parameter_data(self, index: int, **kwargs) -> Any:
        """
        Get the data relating to a parameter.
        """
        param = self.get_parameter(index, **kwargs)
        if param.data is not None:
            return param.data
        else:
            return param.file

    @TimeIt.decorator
    def get_parameter_source(self, index: int) -> ParamSource:
        """
        Get the source of a particular parameter.
        """
        return self.get_parameter_sources((index,))[0]

    @TimeIt.decorator
    def is_parameter_set(self, index: int) -> bool:
        """
        Test if a particular parameter is set.
        """
        return self.get_parameter_set_statuses((index,))[0]

    @TimeIt.decorator
    def get_all_parameters(self, **kwargs) -> list[StoreParameter]:
        """
        Retrieve all persistent parameters.

        Keyword Arguments
        -----------------
        dataset_copy: bool
            For Zarr stores only. If True, copy arrays as NumPy arrays.
        """
        num_params = self._store._get_num_total_parameters()
        return list(self.get_parameters(range(num_params), **kwargs))

    @TimeIt.decorator
    def get_all_parameter_sources(self, **kwargs) -> list[ParamSource]:
        """Retrieve all persistent parameters sources."""
        num_params = self._store._get_num_total_parameters()
        return self.get_parameter_sources(range(num_params))

    @TimeIt.decorator
    def get_all_parameter_data(self, **kwargs) -> dict[int, Any]:
        """
        Retrieve all workflow parameter data.

        Keyword Arguments
        -----------------
        dataset_copy: bool
            For Zarr stores only. If True, copy arrays as NumPy arrays.
        """
        return {
            param.id_: (param.data if param.data is not None else param.file)
            for param in self.get_all_parameters(**kwargs)
        }

    def check_parameters_exist(self, id_lst: int | list[int]) -> bool:
        """
        Check if all the parameters exist.
        """
        if isinstance(id_lst, int):
            return next(iter(self._store.check_parameters_exist((id_lst,))))
        return all(self._store.check_parameters_exist(id_lst))

    @TimeIt.decorator
    def _add_unset_parameter_data(self, source: ParamSource) -> int:
        # TODO: use this for unset files as well
        return self._store.add_unset_parameter(source)

    def _add_parameter_data(self, data, source: ParamSource) -> int:
        return self._store.add_set_parameter(data, source)

    def _add_file(
        self,
        *,
        store_contents: bool,
        is_input: bool,
        source: ParamSource,
        path=None,
        contents=None,
        filename: str,
    ) -> int:
        return self._store.add_file(
            store_contents=store_contents,
            is_input=is_input,
            source=source,
            path=path,
            contents=contents,
            filename=filename,
        )

    def _set_file(
        self,
        param_id: int | list[int] | None,
        store_contents: bool,
        is_input: bool,
        path: Path | str,
        contents=None,
        filename: str | None = None,
        clean_up: bool = False,
        execution_path: Path | None = None,
    ) -> None:
        self._store.set_file(
            param_id=cast("int", param_id),
            store_contents=store_contents,
            is_input=is_input,
            path=path,
            contents=contents,
            filename=filename,
            clean_up=clean_up,
            execution_path=execution_path,
        )

    @staticmethod
    def _get_file_retention_policy(run: ElementActionRun) -> bool | list[str]:
        """Resolve the file-retention policy for a run: the task's policy if set,
        otherwise the task schema's policy. An unset policy retains nothing."""
        policy = run.task.template.save_files
        if policy is None:
            policy = run.action.task_schema.save_files
        return False if policy is None else policy

    @staticmethod
    def _policy_selects_label(policy: bool | list[str], label: str) -> bool:
        return policy if isinstance(policy, bool) else label in policy

    def _save_run_file(
        self,
        run: ElementActionRun,
        run_dir: Path,
        file: FileSpec,
        data_idx_key: str,
        policy: bool | list[str],
        clean_up: bool,
        always_set: bool,
        is_aborted: bool,
        success: bool,
        exit_code: int,
    ) -> tuple[bool, int]:
        """Save a declared file produced by a run.

        The file contents are copied to the workflow artifacts if the file is selected by
        the retention policy, or if a run in another element iteration depends on it.
        If `always_set` is True, the file parameter is set to reference the working
        directory copy even when its contents are not retained, so that later runs in
        the same iteration can use it. A missing file puts the run into an error state
        (unless aborted). Returns the (possibly updated) `success` and `exit_code`.
        """
        param_id = run.data_idx.get(data_idx_key)
        selected = self._policy_selects_label(policy, file.label)
        retain = selected or (
            param_id is not None
            and self._has_file_dependents_outside_iteration(run, param_id)
        )
        if not retain and not always_set:
            return success, exit_code

        self._app.logger.debug(
            f"Saving file {file.label!r} for EAR ID {run.id_!r} (retain={retain!r})."
        )
        file_paths = file.value(directory=run_dir)
        for path_i in file_paths if isinstance(file_paths, list) else [file_paths]:
            full_path = run_dir.joinpath(path_i)
            if not full_path.exists():
                self._app.logger.debug(
                    f"expected file {path_i!r} ({file.label!r}) does not exist, so "
                    f"setting run to an error state (if not aborted)."
                )
                if not is_aborted and success:
                    success = False
                    exit_code = 1  # TODO more custom exit codes?
            else:
                self._set_file_if_unset(
                    param_id=param_id,
                    store_contents=retain,
                    is_input=False,
                    path=full_path,
                    clean_up=selected and clean_up,
                    execution_path=self._get_run_execution_path(run),
                )
        return success, exit_code

    def _save_run_files(
        self,
        run: ElementActionRun,
        run_dir: Path,
        block_act_key: BlockActionKey,
        is_aborted: bool,
        success: bool,
        exit_code: int,
    ) -> tuple[bool, int]:
        """Persist files produced by a completed run: input-file-generator files,
        script/program-generated parameter files, and declared output files (including
        output-file-parser source files, parser-generated files, and clean-up files).
        Returns the (possibly updated) `success` and `exit_code`."""
        policy = self._get_file_retention_policy(run)
        action = run.action

        for IFG_i in action.input_file_generators:
            success, exit_code = self._save_run_file(
                run=run,
                run_dir=run_dir,
                file=IFG_i.input_file,
                data_idx_key=f"input_files.{IFG_i.input_file.label}",
                policy=policy,
                clean_up=False,
                always_set=True,
                is_aborted=is_aborted,
                success=success,
                exit_code=exit_code,
            )

        if action.script_data_out_has_files:
            try:
                run._param_save("script", block_act_key, run_dir)
            except FileNotFoundError:
                self._app.logger.debug(
                    f"script did not generate an expected output parameter file "
                    f"(block_act_key={block_act_key!r}), so setting run to an error "
                    f"state (if not aborted)."
                )
                if not is_aborted and success:
                    success = False
                    exit_code = 1  # TODO more custom exit codes?

        if action.program_data_out_has_files:
            try:
                run._param_save("program", block_act_key, run_dir)
            except FileNotFoundError:
                self._app.logger.debug(
                    f"program did not generate an expected output parameter file "
                    f"(block_act_key={block_act_key!r}), so setting run to an error "
                    f"state (if not aborted)."
                )
                if not is_aborted and success:
                    success = False
                    exit_code = 1  # TODO more custom exit codes?

        parser_files = [
            file
            for OFP_i in action.output_file_parsers
            for file in (*OFP_i.output_files, *OFP_i.generates_files, *OFP_i.clean_up)
        ]
        clean_up_labels = {file.label for file in action.clean_up} | {
            file.label for OFP_i in action.output_file_parsers for file in OFP_i.clean_up
        }
        output_files = {
            file.label: file
            for file in (*action.output_files, *action.clean_up, *parser_files)
        }
        for file in output_files.values():
            success, exit_code = self._save_run_file(
                run=run,
                run_dir=run_dir,
                file=file,
                data_idx_key=f"output_files.{file.label}",
                policy=policy,
                clean_up=file.label in clean_up_labels,
                always_set=False,
                is_aborted=is_aborted,
                success=success,
                exit_code=exit_code,
            )
        return success, exit_code

    def _save_policy_path_files(self, run: ElementActionRun) -> None:
        """Save working-directory files matching the ``path:`` entries of a run's
        file-retention policy.

        This happens once per element iteration, when its final run completes
        (whether or not that run was skipped or successful), so that files modified by
        multiple actions are saved in their final state. Saved files are not associated
        with a parameter. Explicit paths that do not exist are logged; glob patterns may
        match nothing.
        """
        policy = self._get_file_retention_policy(run)
        if isinstance(policy, bool):
            return
        _, path_patterns = split_save_files_policy(policy)
        if not path_patterns:
            return

        EAR_IDs = run.element_iteration.EAR_IDs
        run_ids = [id_ for act_idx in sorted(EAR_IDs) for id_ in EAR_IDs[act_idx]]
        if not run_ids or run.id_ != run_ids[-1]:
            return

        directories = {
            path: self._get_run_execution_path(action_run)
            for action_run, path in zip(
                self.get_EARs_from_IDs(run_ids), self.get_run_directories(run_ids=run_ids)
            )
            if path is not None
        }
        for directory in sorted(directories):
            if not directory.is_dir():
                continue
            for pattern in path_patterns:
                if any(char in pattern for char in "*?["):
                    matches = sorted(directory.glob(pattern))
                else:
                    matches = [directory.joinpath(pattern)]
                    if not matches[0].exists():
                        self._app.logger.warning(
                            f"`save_files` path {pattern!r} does not exist in working "
                            f"directory {str(directory)!r} (EAR ID {run.id_!r})."
                        )
                        continue
                for match in matches:
                    if not match.is_file():
                        continue
                    self._app.logger.debug(
                        f"Saving `save_files` path {str(match)!r} for EAR ID {run.id_!r}."
                    )
                    self._set_file(
                        param_id=None,
                        store_contents=True,
                        is_input=False,
                        path=match,
                        execution_path=directories[directory],
                    )

    def _has_file_dependents_outside_iteration(
        self, run: ElementActionRun, param_id: int | list[int]
    ) -> bool:
        parameter_ids = {param_id} if isinstance(param_id, int) else set(param_id)
        return any(
            dependent.element_iteration.id_ != run.element_iteration.id_
            and any(
                (
                    value in parameter_ids
                    if isinstance(value, int)
                    else isinstance(value, list)
                    and bool(parameter_ids.intersection(value))
                )
                for value in dependent.data_idx.values()
            )
            for dependent in run.get_dependent_EARs(as_objects=True)
        )

    def _unset_deleted_execute_file_refs(
        self, run_ids: Sequence[int], directories: set[Path]
    ) -> None:
        directory_paths = {path.resolve() for path in directories}
        parameter_ids: set[int] = set()
        for run in self.get_EARs_from_IDs(run_ids):
            for key, value in run.data_idx.items():
                if not key.startswith(
                    ("input_files.", "output_files.")
                ) or not isinstance(value, int):
                    continue
                parameter_ids.add(value)

        ephemeral_parameter_ids: set[int] = set()
        for parameter in self._store.get_parameters(parameter_ids):
            if parameter.file is None or parameter.file["store_contents"]:
                continue
            file_path = (Path(self.path) / parameter.file["path"]).resolve()
            if any(file_path.is_relative_to(directory) for directory in directory_paths):
                ephemeral_parameter_ids.add(parameter.id_)

        if ephemeral_parameter_ids:
            with self._store.cached_load(), self.batch_update():
                for parameter_id in ephemeral_parameter_ids:
                    self._store.unset_parameter_value(parameter_id, save=False)

    def _set_file_if_unset(
        self,
        param_id: int | list[int] | None,
        store_contents: bool,
        is_input: bool,
        path: Path,
        clean_up: bool = False,
        execution_path: Path | None = None,
    ) -> None:
        if (
            isinstance(param_id, int)
            and self._store.get_parameter_set_statuses([param_id])[0]
        ):
            # already saved by an earlier run (e.g. an output-file-parser source file
            # saved when the main action completed); still honour a clean-up request:
            if clean_up and store_contents and path.is_file():
                self._app.logger.info(f"deleting already-saved file {str(path)!r}")
                path.unlink()
            return
        self._set_file(
            param_id=param_id,
            store_contents=store_contents,
            is_input=is_input,
            path=path,
            clean_up=clean_up,
            execution_path=execution_path,
        )

    @overload
    def get_task_unique_names(
        self, map_to_insert_ID: Literal[False] = False
    ) -> Sequence[str]: ...

    @overload
    def get_task_unique_names(
        self, map_to_insert_ID: Literal[True]
    ) -> Mapping[str, int]: ...

    def get_task_unique_names(
        self, map_to_insert_ID: bool = False
    ) -> Sequence[str] | Mapping[str, int]:
        """Return the unique names of all workflow tasks.

        Parameters
        ----------
        map_to_insert_ID : bool
            If True, return a dict whose values are task insert IDs, otherwise return a
            list.

        """
        names = self._app.Task.get_task_unique_names(self.template.tasks)
        if map_to_insert_ID:
            return dict(zip(names, (task.insert_ID for task in self.template.tasks)))
        else:
            return names

    def _get_new_task_unique_name(self, new_task: Task, new_index: int) -> str:
        task_templates = list(self.template.tasks)
        task_templates.insert(new_index, new_task)
        uniq_names = self._app.Task.get_task_unique_names(task_templates)

        return uniq_names[new_index]

    def _get_empty_pending(self) -> Pending:
        return {
            "template_components": {k: [] for k in TEMPLATE_COMP_TYPES},
            "tasks": [],  # list of int
            "loops": [],  # list of int
            "submissions": [],  # list of int
        }

    def _accept_pending(self) -> None:
        self._reset_pending()

    def _reset_pending(self) -> None:
        self._pending = self._get_empty_pending()

    def _reject_pending(self) -> None:
        """Revert pending changes to the in-memory representation of the workflow.

        This deletes new tasks, new template component data, new loops, and new
        submissions. Element additions to existing (non-pending) tasks are separately
        rejected/accepted by the WorkflowTask object.

        """
        for task_idx in self._pending["tasks"][::-1]:
            # iterate in reverse so the index references are correct
            self.tasks._remove_object(task_idx)
            self.template.tasks.pop(task_idx)

        for comp_type, comp_indices in self._pending["template_components"].items():
            for comp_idx in comp_indices[::-1]:
                # iterate in reverse so the index references are correct
                tc = self.__template_components[comp_type]
                assert hasattr(tc, "_remove_object")
                tc._remove_object(comp_idx)

        for loop_idx in self._pending["loops"][::-1]:
            # iterate in reverse so the index references are correct
            self.loops._remove_object(loop_idx)
            self.template.loops.pop(loop_idx)

        for sub_idx in self._pending["submissions"][::-1]:
            # iterate in reverse so the index references are correct
            assert self._submissions is not None
            self._submissions.pop(sub_idx)

        self._reset_pending()

    @property
    def num_tasks(self) -> int:
        """
        The total number of tasks.
        """
        return self._store._get_num_total_tasks()

    @property
    def num_submissions(self) -> int:
        """
        The total number of job submissions.
        """
        return (
            len(self._submissions)
            if self._submissions is not None
            else self._store._get_num_total_submissions()
        )

    @property
    def num_elements(self) -> int:
        """
        The total number of elements.
        """
        return self._store._get_num_total_elements()

    @property
    def num_element_iterations(self) -> int:
        """
        The total number of element iterations.
        """
        return self._store._get_num_total_elem_iters()

    @property
    @TimeIt.decorator
    def num_EARs(self) -> int:
        """
        The total number of element action runs.
        """
        return self._store._get_num_total_EARs()

    @property
    def num_loops(self) -> int:
        """
        The total number of loops.
        """
        return self._store._get_num_total_loops()

    @property
    def artifacts_path(self) -> Path:
        """
        Path to artifacts of the workflow (temporary files, etc).
        """
        # TODO: allow customisation of artifacts path at submission and resources level
        return Path(self.path) / "artifacts"

    @property
    def input_files_path(self) -> Path:
        """
        Path to input files for the workflow.
        """
        return self.artifacts_path / self._input_files_dir_name

    @property
    def submissions_path(self) -> Path:
        """
        Path to submission data for ths workflow.
        """
        return self.artifacts_path / "submissions"

    @property
    def task_artifacts_path(self) -> Path:
        """
        Path to artifacts of tasks.
        """
        return self.artifacts_path / "tasks"

    @property
    def execution_path(self) -> Path:
        """
        Default working-directory root, used when ``scratch`` is unspecified.
        """
        return Path(self.path) / self._exec_dir_name

    def _get_run_execution_path(self, run: ElementActionRun) -> Path:
        scratch = run.resources.scratch
        if scratch is None:
            return self.execution_path
        if self._get_scratch_relocation_record(run.id_).is_file():
            return self.execution_path
        if not scratch.strip():
            raise ValueError("The `scratch` resource must be a non-empty directory path.")
        scratch_path = Path(scratch).expanduser()
        if not scratch_path.is_absolute():
            scratch_path = Path(self.path) / scratch_path
        return scratch_path / f"{self._app.name}_{self.id_}" / self._exec_dir_name

    def _get_scratch_relocation_record(self, run_id: int) -> Path:
        # Per-run records keep directory lookup correct after reloading the workflow.
        return self.artifacts_path / "relocated_execute_dirs" / str(run_id)

    @TimeIt.decorator
    def get_task_elements(
        self,
        task: WorkflowTask,
        idx_lst: list[int] | None = None,
    ) -> list[Element]:
        """
        Get the elements of a task.
        """
        return [
            self._app.Element(
                task=task, **{k: v for k, v in te.items() if k != "task_ID"}
            )
            for te in self._store.get_task_elements(task.insert_ID, idx_lst)
        ]

    @TimeIt.decorator
    def set_EAR_start(
        self, run_id: int, run_dir: Path | None, port_number: int | None
    ) -> None:
        """Set the start time on an EAR."""
        self._app.logger.debug(f"Setting start for EAR ID {run_id!r}")
        with self._store.cached_load(), self.batch_update():
            self._store.set_EAR_start(run_id, run_dir, port_number)

    @TimeIt.decorator
    def set_multi_run_starts(
        self, run_ids: list[int], run_dirs: list[Path | None], port_number: int
    ) -> None:
        """Set the start time on multiple runs."""
        self._app.logger.debug(f"Setting start for multiple run IDs {run_ids!r}")
        with self._store.cached_load(), self.batch_update():
            self._store.set_multi_run_starts(run_ids, run_dirs, port_number)

    @TimeIt.decorator
    def __apply_task_conditions(self, run):
        """When a run has ended, check if any non-group task conditions are defined that
        depend on the run's parameters, and if so, skip any runs of those tasks if the
        condition is not met. Group task conditions cannot be evaluated until we start the
        run of the task where the condition is defined (see
        `__apply_group_task_conditions`)."""

        self._app.submission_logger.info(
            f"checking workflow non-group task conditions for run {run.id_!r} with task "
            f"ID {run.task.insert_ID!r}."
        )

        conditions_not_met = []
        for task_ID_i, condition in self._get_task_conditions().items():
            if (
                not condition.group_name
                and condition.test(run=run, task_ID=task_ID_i) is False
            ):
                conditions_not_met.append(task_ID_i)

        # for each condition that is not met, skip all runs of the task that are dependent
        # on the current run:
        new_skips: dict[int, int] = {}
        for not_met_task_ID in conditions_not_met:
            dep_skips = {
                dep_id: SkipReason.TASK_CONDITION_NOT_MET
                for dep_id in run.get_dependent_EARs(task_insert_ID=not_met_task_ID)
            }
            self.set_EAR_skip(dep_skips)
            new_skips.update({k: v.value for k, v in dep_skips.items()})

        return new_skips

    @TimeIt.decorator
    def __apply_group_task_conditions(self, run) -> bool:
        """Before a run starts, check if any group task conditions are defined in the
        run's task, and if so, skip the run if the condition is not met.

        Non-group task conditions can be evaluated earlier (see
        `__apply_task_conditions`).

        Returns False if the run was set to skip, otherwise returns True.
        """

        self._app.submission_logger.info(
            f"checking workflow group task conditions for run ID {run._id!r}"
        )

        for task_ID_i, condition in self._get_task_conditions().items():

            if condition.group_name:
                # get dependencies of this run that belong to the condition's source task:
                run_deps = [
                    dep
                    for dep in run.get_EAR_dependencies(as_objects=True)
                    if dep.task.insert_ID == condition.source_task_ID
                ]
                if not run_deps:
                    return True

                if condition.test_group(runs=run_deps, task_ID=task_ID_i) is False:
                    # skip this run:
                    self.set_EAR_skip({run.id_: SkipReason.TASK_CONDITION_NOT_MET})
                    return False
        return True

    @TimeIt.decorator
    def set_EAR_end(
        self,
        block_act_key: BlockActionKey,
        run: ElementActionRun,
        exit_code: int,
    ) -> dict[int, int]:
        """Set the end time and exit code on an EAR.

        If the exit code is non-zero, also set all downstream dependent EARs to be
        skipped. Also save any generated input/output files.

        """
        self._app.logger.debug(
            f"Setting end for run ID {run.id_!r} with exit code {exit_code!r}."
        )

        # additional run skips (set via __apply_task_conditions):
        new_run_skips: dict[int, int] = {}
        upstream_skips: set[int] = set()

        with self._store.cached_load(), self.batch_update():
            success = exit_code == 0  # TODO  more sophisticated success heuristics
            if not run.skip:

                is_aborted = False
                if run.action.abortable and exit_code == ABORT_EXIT_CODE:
                    # the point of aborting an EAR is to continue with the workflow:
                    is_aborted = True
                    success = True

                run_dir = run.get_directory()
                if run_dir:
                    assert isinstance(run_dir, Path)
                    success, exit_code = self._save_run_files(
                        run=run,
                        run_dir=run_dir,
                        block_act_key=block_act_key,
                        is_aborted=is_aborted,
                        success=success,
                        exit_code=exit_code,
                    )

            self._save_policy_path_files(run)

            if (
                run.resources.skip_downstream_on_failure
                and not success
                and run.skip_reason is not SkipReason.LOOP_TERMINATION
            ):
                # loop termination skips are already propagated
                for EAR_dep_ID in run.get_dependent_EARs(as_objects=False):
                    self._app.logger.debug(
                        f"Setting EAR ID {EAR_dep_ID!r} to skip because it depends on"
                        f" EAR ID {run.id_!r}, which exited with a non-zero exit code:"
                        f" {exit_code!r}."
                    )
                    self._store.set_EAR_skip(
                        {EAR_dep_ID: SkipReason.UPSTREAM_FAILURE.value}
                    )
                    upstream_skips.add(EAR_dep_ID)

            new_run_skips.update(self.__apply_task_conditions(run))

            self._store.set_EAR_end(
                run.id_, exit_code, success, run.action.requires_dir and not run.skip
            )

        from ..monitoring.active_runs import note_changed_runs

        note_changed_runs(self, upstream_skips)
        self._clean_up_execute_dirs(run, success)
        return new_run_skips

    def _clean_up_execute_dirs(self, run: ElementActionRun, success: bool) -> None:
        """Delete successful working directories or relocate retained scratch."""
        delete_execute_dir = (self.template.config or {}).get("delete_execute_dir")
        if delete_execute_dir is None:
            delete_execute_dir = self._app.config.get("delete_execute_dir")
        run_ids = list(run.element_iteration.EAR_IDs_flat)
        runs = self.get_EARs_from_IDs(run_ids)
        if any(i.end_time is None and not i.skip for i in runs):
            return

        if (
            delete_execute_dir is False
            or not success
            or any(i.skip or not i.success for i in runs)
        ):
            move_scratch = (self.template.config or {}).get("move_scratch_to_workflow")
            if move_scratch is None:
                move_scratch = self._app.config.get("move_scratch_to_workflow")
            if move_scratch:
                self._move_retained_scratch_dirs(runs)
            return

        directories = {
            path for path in self.get_run_directories(run_ids=run_ids) if path is not None
        }
        self._unset_deleted_execute_file_refs(run_ids, directories)
        execution_paths = {
            self._get_run_execution_path(i).resolve()
            for i in runs
            if i.action.requires_dir
        }
        scratch_roots = {
            self._get_run_execution_path(i).parent
            for i in runs
            if i.action.requires_dir
            and i.resources.scratch is not None
            and self._get_run_execution_path(i) != self.execution_path
        }
        for directory in sorted(
            directories, key=lambda path: len(path.parts), reverse=True
        ):
            resolved = directory.resolve()
            if (
                not any(resolved.is_relative_to(root) for root in execution_paths)
                or directory.is_symlink()
            ):
                raise RuntimeError(f"Unsafe execution directory for cleanup: {directory}")
            if not directory.exists():
                continue
            # Windows cannot remove the current working directory.
            if Path.cwd().resolve().is_relative_to(resolved):
                assert run.submission_idx is not None
                os.chdir(
                    Submission.get_tmp_path(self.submissions_path, run.submission_idx)
                )
            self._app.submission_logger.debug(
                f"Removing execution directory after EAR {run.id_}: {directory}."
            )
            shutil.rmtree(directory)
            for root in scratch_roots:
                if directory.is_relative_to(root):
                    self._prune_empty_scratch_dirs(directory.parent, root)

    def _move_retained_scratch_dirs(self, runs: Sequence[ElementActionRun]) -> None:
        run_ids = [run.id_ for run in runs]
        directories: dict[Path, tuple[Path, list[int]]] = {}
        for action_run, directory in zip(runs, self.get_run_directories(run_ids=run_ids)):
            root = self._get_run_execution_path(action_run)
            if (
                directory is None
                or action_run.resources.scratch is None
                or root == self.execution_path
            ):
                continue
            if directory not in directories:
                directories[directory] = (root, [])
            directories[directory][1].append(action_run.id_)

        for directory, (root, directory_run_ids) in directories.items():
            if directory.is_symlink() or not directory.resolve().is_relative_to(
                root.resolve()
            ):
                raise RuntimeError(f"Unsafe execution directory for move: {directory}")
            if not directory.exists():
                continue
            destination = self.execution_path / directory.relative_to(root)
            if not destination.resolve().is_relative_to(Path(self.path).resolve()):
                raise RuntimeError(f"Unsafe destination for scratch move: {destination}")
            if destination.is_symlink() or (
                destination.exists()
                and (not destination.is_dir() or any(destination.iterdir()))
            ):
                raise FileExistsError(
                    f"Cannot move scratch directory {directory}: "
                    f"destination already exists: {destination}"
                )
            destination.parent.mkdir(parents=True, exist_ok=True)
            if destination.exists():
                destination.rmdir()
            if Path.cwd().resolve().is_relative_to(directory.resolve()):
                os.chdir(self.path)
            self._app.submission_logger.debug(
                f"Moving retained scratch directory {directory} to {destination}."
            )
            try:
                directory.rename(destination)
            except OSError as exc:
                if exc.errno != errno.EXDEV:
                    raise
                shutil.copytree(directory, destination, symlinks=True)
                shutil.rmtree(directory)
            self._relocate_execute_file_refs(run_ids, directory, destination)
            for run_id in directory_run_ids:
                record = self._get_scratch_relocation_record(run_id)
                record.parent.mkdir(parents=True, exist_ok=True)
                atomic_write(record, b"")
            self._prune_empty_scratch_dirs(directory.parent, root.parent)

    def _relocate_execute_file_refs(
        self, run_ids: Sequence[int], source: Path, destination: Path
    ) -> None:
        parameter_ids = {
            parameter_id
            for run in self.get_EARs_from_IDs(run_ids)
            for key, value in run.data_idx.items()
            if key.startswith(("input_files.", "output_files."))
            for parameter_id in ([value] if isinstance(value, int) else value)
        }
        source = Path(os.path.abspath(source))
        with self._store.cached_load(), self.batch_update():
            for parameter in self._store.get_parameters(parameter_ids):
                if parameter.file is None or parameter.file["store_contents"]:
                    continue
                path = Path(os.path.abspath(Path(self.path) / parameter.file["path"]))
                if path.is_relative_to(source):
                    relocated = destination / path.relative_to(source)
                    self._store.relocate_file_parameter(
                        parameter.id_,
                        path=str(relocated.relative_to(self.path)),
                        save=False,
                    )

    @staticmethod
    def _prune_empty_scratch_dirs(directory: Path, root: Path) -> None:
        """Remove empty ancestors up to and including the workflow's scratch root."""
        while directory.is_relative_to(root):
            if directory.is_symlink():
                raise RuntimeError(f"Unsafe scratch directory for cleanup: {directory}")
            try:
                directory.rmdir()
            except FileNotFoundError:
                # Another run may have already pruned this directory.
                pass
            except OSError as exc:
                if exc.errno not in (errno.ENOTEMPTY, errno.EEXIST):
                    raise
                break
            directory = directory.parent

    def set_multi_run_ends(
        self,
        runs: dict[
            BlockActionKey,
            list[tuple[ElementActionRun, int, Path | None]],
        ],
    ) -> dict[int, int]:
        """Set end times and exit codes on multiple runs.

        If the exit code is non-zero, also set all downstream dependent runs to be
        skipped. Also save any generated input/output files."""

        self._app.logger.debug(f"Setting end for multiple run IDs.")

        # additional run skips (set via __apply_task_conditions):
        new_run_skips: dict[int, int] = {}
        upstream_skips: set[int] = set()
        completed_runs: list[tuple[ElementActionRun, bool]] = []

        with self._store.cached_load(), self.batch_update():
            run_ids = []
            run_dirs = []
            exit_codes = []
            successes = []
            for block_act_key, run_dat in runs.items():
                for run, exit_code, run_dir in run_dat:

                    success = (
                        exit_code == 0
                    )  # TODO  more sophisticated success heuristics
                    self._app.logger.info(
                        f"setting end for run {run.id_} with exit_code={exit_code}, "
                        f"success={success}, skip={run.skip!r}, and skip_reason="
                        f"{run.skip_reason!r}."
                    )
                    if not run.skip:
                        self._app.logger.info(f"run was not skipped.")
                        is_aborted = False
                        if run.action.abortable and exit_code == ABORT_EXIT_CODE:
                            # the point of aborting an EAR is to continue with the
                            # workflow:
                            self._app.logger.info(
                                "run was abortable and exit code was ABORT_EXIT_CODE,"
                                " so setting success to True."
                            )
                            is_aborted = True
                            success = True

                        run_dir = run.get_directory()
                        if run_dir:
                            assert isinstance(run_dir, Path)
                            success, exit_code = self._save_run_files(
                                run=run,
                                run_dir=run_dir,
                                block_act_key=block_act_key,
                                is_aborted=is_aborted,
                                success=success,
                                exit_code=exit_code,
                            )

                    else:
                        self._app.logger.info(
                            f"run was skipped: reason: {run.skip_reason!r}."
                        )

                    self._save_policy_path_files(run)

                    if (
                        run.resources.skip_downstream_on_failure
                        and not success
                        and run.skip_reason is not SkipReason.LOOP_TERMINATION
                    ):
                        # run failed
                        self._app.logger.info(
                            "run was not success and skip reason was not "
                            "LOOP_TERMINATION."
                        )
                        # loop termination skips are already propagated
                        for EAR_dep_ID in run.get_dependent_EARs(as_objects=False):
                            # TODO: `get_dependent_EARs` seems to be stuck in a
                            # recursion for some workflows
                            # TODO: this needs to be recursive?
                            self._app.logger.info(
                                f"Setting EAR ID {EAR_dep_ID!r} to skip because it "
                                f"depends on EAR ID {run.id_!r}, which exited with a "
                                f"non-zero exit code: {exit_code!r}."
                            )
                            self._store.set_EAR_skip(
                                {EAR_dep_ID: SkipReason.UPSTREAM_FAILURE.value}
                            )
                            upstream_skips.add(EAR_dep_ID)
                    else:
                        self._app.logger.info(
                            "`skip_downstream_on_failure` is False, run was "
                            "success, or skip reason was LOOP_TERMINATION."
                        )

                    run_ids.append(run.id_)
                    run_dirs.append(run_dir)
                    exit_codes.append(exit_code)
                    successes.append(success)
                    completed_runs.append((run, success))

                    new_run_skips.update(self.__apply_task_conditions(run))

            self._store.set_multi_run_ends(run_ids, run_dirs, exit_codes, successes)

        from ..monitoring.active_runs import note_changed_runs

        note_changed_runs(self, upstream_skips)
        for run, success in completed_runs:
            self._clean_up_execute_dirs(run, success)
        return new_run_skips

    def set_EAR_skip(self, skip_reasons: dict[int, SkipReason]) -> None:
        """
        Record that an EAR is to be skipped due to an upstream failure or loop
        termination condition being met.
        """
        with self._store.cached_load(), self.batch_update():
            self._store.set_EAR_skip({k: v.value for k, v in skip_reasons.items()})
        from ..monitoring.active_runs import note_changed_runs

        note_changed_runs(self, skip_reasons)

    def get_EAR_skipped(self, EAR_ID: int) -> int:
        """Check if an EAR is to be skipped."""
        with self._store.cached_load():
            return self._store.get_EAR_skipped(EAR_ID)

    @TimeIt.decorator
    def set_parameter_value(
        self, param_id: int | list[int], value: Any, commit: bool = False
    ) -> None:
        """
        Set the value of a parameter.
        """
        with self._store.cached_load(), self.batch_update():
            self._store.set_parameter_value(cast("int", param_id), value)

        if commit:
            # force commit now:
            self._store._pending.commit_all()

    @TimeIt.decorator
    def set_parameter_values(self, values: dict[int, Any], commit: bool = False) -> None:
        with self._store.cached_load(), self.batch_update(), self._store.cache_ctx():
            self._store.set_parameter_values(values)

        if commit:
            # force commit now:
            self._store._pending.commit_all()

    def set_EARs_initialised(self, iter_ID: int) -> None:
        """
        Set :py:attr:`~hpcflow.app.ElementIteration.EARs_initialised` to True for the
        specified iteration.
        """
        with self._store.cached_load(), self.batch_update():
            self._store.set_EARs_initialised(iter_ID)

    def elements(self) -> Iterator[Element]:
        """
        Get the elements of the workflow's tasks.
        """
        for task in self.tasks:
            for element in task.elements[:]:
                yield element

    @overload
    def get_iteration_task_pathway(
        self,
        *,
        ret_iter_IDs: Literal[False] = False,
        ret_data_idx: Literal[False] = False,
    ) -> Sequence[tuple[int, LoopIndex[str, int]]]: ...

    @overload
    def get_iteration_task_pathway(
        self, *, ret_iter_IDs: Literal[False] = False, ret_data_idx: Literal[True]
    ) -> Sequence[tuple[int, LoopIndex[str, int], tuple[Mapping[str, int], ...]]]: ...

    @overload
    def get_iteration_task_pathway(
        self, *, ret_iter_IDs: Literal[True], ret_data_idx: Literal[False] = False
    ) -> Sequence[tuple[int, LoopIndex[str, int], tuple[int, ...]]]: ...

    @overload
    def get_iteration_task_pathway(
        self, *, ret_iter_IDs: Literal[True], ret_data_idx: Literal[True]
    ) -> Sequence[
        tuple[int, LoopIndex[str, int], tuple[int, ...], tuple[Mapping[str, int], ...]]
    ]: ...

    @TimeIt.decorator
    def get_iteration_task_pathway(
        self, ret_iter_IDs: bool = False, ret_data_idx: bool = False
    ) -> Sequence[tuple]:
        """
        Get the iteration task pathway.
        """
        pathway: list[_Pathway] = []
        for task in self.tasks:
            pathway.append(_Pathway(task.insert_ID))

        added_loop_names: set[str] = set()
        for _ in range(self.num_loops):
            for loop in self.loops:
                if loop.name in added_loop_names:
                    continue
                elif set(loop.parents).issubset(added_loop_names):
                    # add a loop only once their parents have been added:
                    to_add = loop
                    break
            else:
                raise RuntimeError(
                    "Failed to find a loop whose parents have already been added to the "
                    "iteration task pathway."
                )

            iIDs = to_add.task_insert_IDs
            relevant_idx = (
                idx for idx, path_i in enumerate(pathway) if path_i.id_ in iIDs
            )

            for num_add_k, num_add in to_add.num_added_iterations.items():
                parent_loop_idx = list(zip(to_add.parents, num_add_k))
                replacement: list[_Pathway] = []
                repl_idx: list[int] = []
                for i in range(num_add):
                    for p_idx, path in enumerate(pathway):
                        if path.id_ not in iIDs:
                            continue
                        if all(path.names[k] == v for k, v in parent_loop_idx):
                            new_path = copy.deepcopy(path)
                            new_path.names += {to_add.name: i}
                            repl_idx.append(p_idx)
                            replacement.append(new_path)

                if replacement:
                    pathway = replace_items(
                        pathway, min(repl_idx), max(repl_idx) + 1, replacement
                    )

            added_loop_names.add(to_add.name)

        if added_loop_names != set(loop.name for loop in self.loops):
            raise RuntimeError(
                "Not all loops have been considered in the iteration task pathway."
            )

        if ret_iter_IDs or ret_data_idx:
            all_iters = self.get_all_element_iterations()
            for path_i in pathway:
                i_iters = [
                    iter_j
                    for iter_j in all_iters
                    if (
                        iter_j.task.insert_ID == path_i.id_
                        and iter_j.loop_idx == path_i.names
                    )
                ]
                if ret_iter_IDs:
                    path_i.iter_ids.extend(elit.id_ for elit in i_iters)
                if ret_data_idx:
                    path_i.data_idx.extend(elit.get_data_idx() for elit in i_iters)

        return [
            path.as_tuple(ret_iter_IDs=ret_iter_IDs, ret_data_idx=ret_data_idx)
            for path in pathway
        ]

    @TimeIt.decorator
    def _submit(
        self,
        status: Status | None = None,
        ignore_errors: bool = False,
        JS_parallelism: bool | Literal["direct", "scheduled"] | None = None,
        min_jobscripts: bool = True,
        modify_js: bool = False,
        print_stdout: bool = False,
        add_to_known: bool = True,
        tasks: Sequence[int] | None = None,
        quiet: bool = False,
        timeit: bool = False,
        record_env_versions: bool = False,
        check_envs: bool = False,
        warn_on_validation_failure: Sequence[str] = (),
        follow: bool = False,
    ) -> tuple[Sequence[SubmissionFailure], Mapping[int, Sequence[int]]]:
        """Submit outstanding EARs for execution.

        Parameters
        ----------
        JS_parallelism
            If True, allow multiple jobscripts to execute simultaneously. If
            'scheduled'/'direct', only allow simultaneous execution of scheduled/direct
            jobscripts. Raises if set to True, 'scheduled', or 'direct', but the store
            type does not support the `jobscript_parallelism` feature. If not set,
            jobscript parallelism will be used if the store type supports it, for
            scheduled jobscripts only.
        min_jobscripts
            If True (the default), minimise the total number of jobscripts by performing
            as many merges as possible. This may merge otherwise independent jobscripts,
            such that they are run sequentially rather than in parallel.
        modify_js
            If True, pause before submitting each jobscript, print the new jobscript's
            path and await confirmation before continuing submission. This allows ad hoc
            modifications to the jobscript to be made.
        check_envs
            Run available environment checks locally before launching any jobs.
            Report unsupported environments. No installations or image pulls are made.
            If not set, use the ``check_envs`` config item (default True).
        warn_on_validation_failure
            Names of environments whose check-output validation failures are
            reported as warnings instead of errors. Requires ``check_envs``.
        follow
            Require direct schedulers for all outstanding jobscripts before submission.
        timeit: bool
            Time run execution function pathways as the code executes and write out a
            summary to the app-std file. Only functions decorated by `TimeIt.decorator`
            are included.
        record_env_versions
            Capture Python package inventories once per jobscript when this method
            creates a new submission. If not set, use the ``record_env_versions``
            config item (default True).
        """

        # generate a new submission if there are no pending submissions:
        if not (pending := [sub for sub in self.submissions if sub.needs_submit]):
            if status:
                status.update("Adding new submission...")
            if not (
                new_sub := self._add_submission(
                    tasks=tasks,
                    JS_parallelism=JS_parallelism,
                    min_jobscripts=min_jobscripts,
                    status=status,
                    timeit=timeit,
                    record_env_versions=record_env_versions,
                )
            ):
                if status:
                    status.stop()
                raise ValueError("No pending element action runs to submit!")
            pending = [new_sub]

        self.execution_path.mkdir(exist_ok=True, parents=True)
        self.task_artifacts_path.mkdir(exist_ok=True, parents=True)

        # the submission must be persistent at submit-time, because it will be read by a
        # new instance of the app:
        if status:
            status.update("Committing to the store...")
        self._store._pending.commit_all()

        if follow:
            self._validate_follow_jobscripts(
                sub.jobscripts[js_idx]
                for sub in pending
                for js_idx in sub.outstanding_jobscripts
            )

        if check_envs:
            for sub in pending:
                sub.check_environments(
                    quiet=quiet, warn_on_validation_failure=warn_on_validation_failure
                )

        # submit all pending submissions:
        exceptions: list[SubmissionFailure] = []
        submitted_js: dict[int, list[int]] = {}
        for sub in pending:
            try:
                if status:
                    status.update(f"Preparing submission {sub.index}...")
                sub_js_idx = sub.submit(
                    status=status,
                    ignore_errors=ignore_errors,
                    modify_js=modify_js,
                    print_stdout=print_stdout,
                    add_to_known=add_to_known,
                    quiet=quiet,
                )
                submitted_js[sub.index] = sub_js_idx
            except SubmissionFailure as exc:
                exceptions.append(exc)

        return exceptions, submitted_js

    @overload
    def submit(
        self,
        *,
        ignore_errors: bool = False,
        JS_parallelism: bool | Literal["direct", "scheduled"] | None = None,
        min_jobscripts: bool = True,
        modify_js: bool = False,
        print_stdout: bool = False,
        wait: bool = False,
        add_to_known: bool = True,
        return_idx: Literal[True],
        tasks: list[int] | None = None,
        cancel: bool = False,
        status: bool = True,
        quiet: bool = False,
        timeit: bool = False,
        record_env_versions: bool | None = None,
        check_envs: bool | None = None,
        warn_on_validation_failure: Sequence[str] = (),
        follow: bool = False,
        delete: bool = False,
    ) -> Mapping[int, Sequence[int]]: ...

    @overload
    def submit(
        self,
        *,
        ignore_errors: bool = False,
        JS_parallelism: bool | Literal["direct", "scheduled"] | None = None,
        min_jobscripts: bool = True,
        modify_js: bool = False,
        print_stdout: bool = False,
        wait: bool = False,
        add_to_known: bool = True,
        return_idx: Literal[False] = False,
        tasks: list[int] | None = None,
        cancel: bool = False,
        status: bool = True,
        quiet: bool = False,
        timeit: bool = False,
        record_env_versions: bool | None = None,
        check_envs: bool | None = None,
        warn_on_validation_failure: Sequence[str] = (),
        follow: bool = False,
        delete: bool = False,
    ) -> None: ...

    def submit(
        self,
        *,
        ignore_errors: bool = False,
        JS_parallelism: bool | Literal["direct", "scheduled"] | None = None,
        min_jobscripts: bool = True,
        modify_js: bool = False,
        print_stdout: bool = False,
        wait: bool = False,
        add_to_known: bool = True,
        return_idx: bool = False,
        tasks: list[int] | None = None,
        cancel: bool = False,
        status: bool = True,
        quiet: bool = False,
        timeit: bool = False,
        record_env_versions: bool | None = None,
        check_envs: bool | None = None,
        warn_on_validation_failure: Sequence[str] = (),
        follow: bool = False,
        delete: bool = False,
    ) -> Mapping[int, Sequence[int]] | None:
        """Submit the workflow for execution.

        Parameters
        ----------
        ignore_errors
            If True, ignore jobscript submission errors. If False (the default) jobscript
            submission will halt when a jobscript fails to submit.
        JS_parallelism
            If True, allow multiple jobscripts to execute simultaneously. If
            'scheduled'/'direct', only allow simultaneous execution of scheduled/direct
            jobscripts. Raises if set to True, 'scheduled', or 'direct', but the store
            type does not support the `jobscript_parallelism` feature. If not set,
            jobscript parallelism will be used if the store type supports it, for
            scheduled jobscripts only.
        min_jobscripts
            If True (the default), minimise the total number of jobscripts by performing
            as many merges as possible. This may merge otherwise independent jobscripts,
            such that they are run sequentially rather than in parallel.
        modify_js
            If True, pause before submitting each jobscript, print the new jobscript's
            path and await confirmation before continuing submission. This allows ad hoc
            modifications to the jobscript to be made.
        print_stdout
            If True, print any jobscript submission standard output, otherwise hide it.
        wait
            If True, this command will block until the workflow execution is complete.
        check_envs
            Run available environment checks locally before launching any jobs.
            Report unsupported environments. No installations or image pulls are made.
            If not set, use the ``check_envs`` config item (default True).
        warn_on_validation_failure
            Names of environments whose check-output validation failures are
            reported as warnings instead of errors. Requires ``check_envs``.
        follow
            If True, follow jobscript stdout and stderr until execution completes.
            Implies `wait`. Ctrl+C stops following without cancelling execution.
            Only direct schedulers are supported; other schedulers are rejected
            before any jobscripts are submitted.
        delete
            If True, permanently delete the workflow, without confirmation, after
            execution completes, whether or not it succeeded. Implies `wait`. If waiting
            is interrupted (e.g. by Ctrl+C), the workflow is not deleted. If `cancel` is
            also True, wait for the cancelled jobscripts to stop before deleting.
        add_to_known
            If True, add the submitted submissions to the known-submissions file, which is
            used by the `show` command to monitor current and recent submissions.
        return_idx
            If True, return a dict representing the jobscript indices submitted for each
            submission.
        tasks
            List of task indices to include in the new submission if no submissions
            already exist. By default all tasks are included if a new submission is
            created.
        cancel
            Immediately cancel the submission. Useful for testing and benchmarking.
        status
            If True, display a live status to track submission progress.
        quiet
            If True, do not print messages about the workflow submission.
        timeit: bool
            Time run execution function pathways as the code executes and write out a
            summary to the app-std file. Only functions decorated by `TimeIt.decorator`
            are included.
        record_env_versions
            Capture Python package inventories once per jobscript when this method
            creates a new submission. If not set, use the ``record_env_versions``
            config item (default True).
        """

        check_envs = self._submission_default("check_envs", check_envs)
        record_env_versions = self._submission_default(
            "record_env_versions", record_env_versions
        )
        if warn_on_validation_failure and not check_envs:
            raise ValueError("warn_on_validation_failure requires check_envs.")

        # Type hint for mypy
        status_context: AbstractContextManager[Status] | AbstractContextManager[None] = (
            rich.console.Console().status("Submitting workflow...")
            if status
            else nullcontext()
        )
        with status_context as status_, self._store.cached_load():
            if not self._store.is_submittable:
                raise NotImplementedError("The workflow is not submittable.")
            # commit updates before raising exception:
            with (
                self.batch_update(),
                self._store.parameters_metadata_cache(),
                self._store.parameters_array_cache(),
                self._store.cache_ctx(),
            ):
                exceptions, submitted_js = self._submit(
                    ignore_errors=ignore_errors,
                    JS_parallelism=JS_parallelism,
                    min_jobscripts=min_jobscripts,
                    modify_js=modify_js,
                    print_stdout=print_stdout,
                    status=status_,
                    add_to_known=add_to_known,
                    tasks=tasks,
                    quiet=quiet,
                    timeit=timeit,
                    record_env_versions=record_env_versions,
                    follow=follow,
                    check_envs=check_envs,
                    warn_on_validation_failure=warn_on_validation_failure,
                )

        if exceptions:
            raise WorkflowSubmissionFailure(exceptions)

        finished = False
        if cancel:
            self.cancel(status=status, quiet=quiet)
            if delete:
                finished = self.wait(submitted_js, quiet=quiet)

        elif wait or follow or delete:
            finished = self.wait(submitted_js, quiet=quiet, follow=follow)

        if delete and finished:
            if not quiet:
                print(f"Deleting workflow {self.path!r}.")
            self._delete_no_confirm()

        if return_idx:
            return submitted_js
        return None

    @staticmethod
    def __wait_for_direct_jobscripts(jobscripts: list[Jobscript], quiet: bool = False):
        """Wait for the passed direct (i.e. non-scheduled) jobscripts to finish."""

        def callback(proc: psutil.Process) -> None:
            js = js_pids[proc.pid]
            assert hasattr(proc, "returncode")
            # TODO sometimes proc.returncode is None; maybe because multiple wait
            # calls?
            if not quiet:
                print(
                    f"Jobscript {js.index} from submission {js.submission.index} "
                    f"finished with exit code {proc.returncode}."
                )

        js_pids = {js.process_ID: js for js in jobscripts}
        process_refs = [
            (js.process_ID, js.submit_cmdline)
            for js in jobscripts
            if js.process_ID and js.submit_cmdline
        ]
        DirectScheduler.wait_for_jobscripts(process_refs, callback=callback)

    def __wait_for_scheduled_jobscripts(self, jobscripts: list[Jobscript]):
        """Wait for the passed scheduled jobscripts to finish."""
        schedulers = self._app.Submission.get_unique_schedulers_of_jobscripts(jobscripts)
        threads: list[Thread] = []
        for js_indices, sched in schedulers:
            jobscripts_gen = (
                self.submissions[sub_idx].jobscripts[js_idx]
                for sub_idx, js_idx in js_indices
            )
            job_IDs = [
                js.scheduler_job_ID
                for js in jobscripts_gen
                if js.scheduler_job_ID is not None
            ]
            threads.append(Thread(target=sched.wait_for_jobscripts, args=(job_IDs,)))

        for thr in threads:
            thr.start()

        for thr in threads:
            thr.join()

    @staticmethod
    def _validate_follow_jobscripts(jobscripts: Iterable[Jobscript]) -> None:
        for js in jobscripts:
            if not isinstance(js.scheduler, DirectScheduler):
                raise NotImplementedError(
                    "Following jobscript output is currently supported only for direct "
                    f"schedulers (submission {js.submission.index}, "
                    f"jobscript {js.index} uses a non-direct scheduler)."
                )

    def _follow_jobscripts(self, jobscripts: Sequence[Jobscript], quiet: bool) -> None:
        """Print jobscript stdout/stderr files as they are written, like ``tail -f``.

        Each jobscript's output files are polled every 0.5 s and any new bytes are
        printed. Following stops once all jobscripts have exited and their output has
        been fully read.

        Parameters
        ----------
        jobscripts
            The jobscripts to follow. These must all use a direct scheduler, since
            checking whether a job is running is done once per poll per jobscript, and
            is not yet efficient for queued schedulers.
        quiet
            If True, do not print a ``==> label <==`` header when the output source
            changes; only the raw job output is printed.

        Raises
        ------
        NotImplementedError
            If any jobscript does not use a direct scheduler.

        Notes
        -----
        - Output is read from the beginning of each file, so output written before
          following started is also printed.
        - Separate stderr files are printed to `sys.stderr`. If
          `resources.combine_jobscript_std` is True, the stdout and stderr paths are the
          same, so the combined file is read once and printed to `sys.stdout`.
        - Output files that do not exist yet are skipped until they are created.
        - Bytes are decoded as UTF-8 incrementally, so a multi-byte character split
          across reads is not corrupted. Invalid bytes are replaced.
        - If a file shrinks (e.g. it was truncated or replaced), it is read again from
          the start.
        - The running state of each jobscript is checked *before* reading its files.
          If it was not running, the subsequent read is guaranteed to include all of
          its output, which is then flushed and the jobscript is no longer followed.
        - Output is only visible once the job's program has flushed it to disk.
        """
        self._validate_follow_jobscripts(jobscripts)
        # map each unique output file to the stream to print to, and its header label:
        streams: dict[Path, tuple[TextIO, str]] = {}
        paths_by_jobscript: list[tuple[Jobscript, list[Path]]] = []
        for js in jobscripts:
            paths = []
            label = f"submission {js.submission.index}, jobscript {js.index}"
            for path, stream, name in (
                (js.get_stdout_path(), sys.stdout, "stdout"),
                (js.get_stderr_path(), sys.stderr, "stderr"),
            ):
                if path not in streams:
                    name = "stdout/stderr" if js.resources.combine_jobscript_std else name
                    streams[path] = stream, f"{label}, {name}"
                    paths.append(path)
            paths_by_jobscript.append((js, paths))

        # number of bytes already read from each file:
        offsets = dict.fromkeys(streams, 0)
        decoders = {
            path: codecs.getincrementaldecoder("utf-8")(errors="replace")
            for path in streams
        }
        last_path: Path | None = None

        def emit(path: Path, text: str) -> None:
            """Print text from a file, preceded by a header if the source changed."""
            nonlocal last_path
            if text:
                stream, label = streams[path]
                if not quiet and path != last_path:
                    print(f"\n==> {label} <==", file=stream, flush=True)
                print(text, end="", file=stream, flush=True)
                last_path = path

        while paths_by_jobscript:
            active = []
            for js, paths in paths_by_jobscript:
                # Query the process, not EAR completion: scripts can still
                # write output after their last EAR finishes.
                running = bool(
                    js.scheduler.get_job_state_info(js_refs=[js.scheduler_js_ref])
                )
                for path in paths:
                    try:
                        handle = path.open("rb")
                    except FileNotFoundError:
                        # Jobs may not have created their output files yet.
                        continue
                    with handle:
                        handle.seek(0, os.SEEK_END)
                        if handle.tell() < offsets[path]:
                            # file was truncated; start again from the beginning:
                            offsets[path] = 0
                            decoders[path].reset()
                        handle.seek(offsets[path])
                        while data := handle.read(65536):
                            emit(path, decoders[path].decode(data))
                        offsets[path] = handle.tell()
                    if not running:
                        # flush any incomplete multi-byte sequence:
                        emit(path, decoders[path].decode(b"", final=True))
                if running:
                    active.append((js, paths))
            paths_by_jobscript = active
            if active:
                time.sleep(0.5)

    def wait(
        self,
        sub_js: Mapping[int, Sequence[int]] | None = None,
        quiet: bool = False,
        *,
        follow: bool = False,
    ) -> bool:
        """Wait for specified/all active jobscripts, optionally following their output.

        With `follow=True`, print existing output from the beginning, then stream new
        output until all selected jobscripts finish. Separate error streams are written
        to stderr; combined streams are written once to stdout. `quiet` hides status
        messages and stream headers, but not job output.
        Following is supported only for direct schedulers. Selecting a non-direct
        jobscript raises `NotImplementedError` without polling its scheduler.

        Returns
        -------
        bool
            True if all specified jobscripts finished (or none were running), or False
            if waiting was interrupted by Ctrl+C.
        """

        # TODO: think about how this might work with remote workflow submission (via SSH)

        # TODO: add a log file to the submission dir where we can log stuff (e.g starting
        # a thread...)

        if sub_js is None:
            # find any active jobscripts first:
            sub_js_: dict[int, list[int]] = defaultdict(list)
            if follow:
                finished_states = EARStatus.get_non_running_submitted_states()
                candidates = [
                    js
                    for sub in self.submissions
                    for js in sub.jobscripts
                    if js.is_submitted
                    and any(ear.status not in finished_states for ear in js.all_EARs)
                ]
                self._validate_follow_jobscripts(candidates)
                for js in candidates:
                    if js.get_active_states():
                        sub_js_[js.submission.index].append(js.index)
            else:
                for sub in self.submissions:
                    sub_js_[sub.index].extend(sub.get_active_jobscripts())
            sub_js = sub_js_

        js_direct: list[Jobscript] = []
        js_sched: list[Jobscript] = []
        for sub_idx, all_js_idx in sub_js.items():
            for js_idx in all_js_idx:
                try:
                    js = self.submissions[sub_idx].jobscripts[js_idx]
                except IndexError:
                    raise ValueError(
                        f"No jobscript with submission index {sub_idx!r} and/or "
                        f"jobscript index {js_idx!r}."
                    )
                if js.process_ID is not None:
                    js_direct.append(js)
                elif js.scheduler_job_ID is not None:
                    js_sched.append(js)
                else:
                    raise RuntimeError(
                        f"Process ID nor scheduler job ID is set for {js!r}."
                    )

        if follow:
            self._validate_follow_jobscripts(js_direct + js_sched)

        if js_direct or js_sched:
            # TODO: use a rich console status? how would that appear in stdout though?
            if not quiet:
                print("Waiting for workflow submissions to finish...")
        else:
            if not quiet:
                print("No running jobscripts.")
            return True

        try:
            if follow:
                self._follow_jobscripts(js_direct + js_sched, quiet=quiet)
                if not quiet:
                    print("Specified submissions have finished.")
                return True
            t_direct = Thread(
                target=self.__wait_for_direct_jobscripts, args=(js_direct, quiet)
            )
            t_sched = Thread(
                target=self.__wait_for_scheduled_jobscripts, args=(js_sched,)
            )
            t_direct.start()
            t_sched.start()

            # without these, KeyboardInterrupt seems to not be caught:
            while t_direct.is_alive():
                t_direct.join(timeout=1)

            while t_sched.is_alive():
                t_sched.join(timeout=1)

        except KeyboardInterrupt:
            if not quiet:
                print("No longer waiting (workflow execution will continue).")
            return False
        else:
            if not quiet:
                print("Specified submissions have finished.")
            return True

    def get_running_elements(
        self,
        submission_idx: int = -1,
        task_idx: int | None = None,
        task_insert_ID: int | None = None,
    ) -> list[Element]:
        """Retrieve elements that are running according to the scheduler."""

        if task_idx is not None and task_insert_ID is not None:
            raise ValueError("Specify at most one of `task_insert_ID` and `task_idx`.")

        # keys are task_insert_IDs, values are element indices:
        active_elems: dict[int, set[int]] = defaultdict(set)
        sub = self.submissions[submission_idx]
        for js_idx, block_states in sub.get_active_jobscripts().items():
            js = sub.jobscripts[js_idx]
            for block_idx, block in enumerate(js.blocks):
                states = block_states[block_idx]
                for js_elem_idx, state in states.items():
                    if state is JobscriptElementState.running:
                        for task_iID, elem_idx in block.task_element_indices(js_elem_idx):
                            active_elems[task_iID].add(int(elem_idx))

        # retrieve Element objects:
        out: list[Element] = []
        for task_iID, elem_idxes in active_elems.items():
            if task_insert_ID is not None and task_iID != task_insert_ID:
                continue
            task = self.tasks.get(insert_ID=task_iID)
            if task_idx is not None and task_idx != task.index:
                continue
            for idx_i in elem_idxes:
                out.append(task.elements[idx_i])

        return out

    def get_running_runs(
        self,
        submission_idx: int = -1,
        task_idx: int | None = None,
        task_insert_ID: int | None = None,
        element_idx: int | None = None,
    ) -> list[ElementActionRun]:
        """Retrieve runs that are running according to the scheduler."""

        elems = self.get_running_elements(
            submission_idx=submission_idx,
            task_idx=task_idx,
            task_insert_ID=task_insert_ID,
        )
        out = []
        for elem in elems:
            if element_idx is not None and elem.index != element_idx:
                continue
            for iter_i in elem.iterations:
                for elem_acts in iter_i.actions.values():
                    for run in elem_acts.runs:
                        if run.status is EARStatus.running:
                            out.append(run)
                            # for a given element and submission, only one run
                            # may be running at a time:
                            break
        return out

    def _abort_run(self, run: ElementActionRun):
        # connect to the ZeroMQ server on the worker node:
        self._app.logger.info(f"abort run: {run!r}")
        self._app.Executor.send_abort(
            hostname=run.run_hostname, port_number=run.port_number
        )

    def abort_run(
        self,
        submission_idx: int = -1,
        task_idx: int | None = None,
        task_insert_ID: int | None = None,
        element_idx: int | None = None,
    ):
        """Abort the currently running action-run of the specified task/element.

        Parameters
        ----------
        task_idx
            The parent task of the run to abort.
        element_idx
            For multi-element tasks, the parent element of the run to abort.
        submission_idx
            Defaults to the most-recent submission.

        """
        running = self.get_running_runs(
            submission_idx=submission_idx,
            task_idx=task_idx,
            task_insert_ID=task_insert_ID,
            element_idx=element_idx,
        )
        if not running:
            raise ValueError("Specified run is not running.")

        elif len(running) > 1:
            if element_idx is None:
                elem_idx = tuple(ear.element.index for ear in running)
                raise ValueError(
                    f"Multiple elements are running (indices: {elem_idx!r}). Specify "
                    "which element index you want to abort."
                )
            else:
                raise RuntimeError("Multiple running runs.")

        run = running[0]
        if not run.action.abortable:
            raise RunNotAbortableError()
        self._abort_run(run)

    @TimeIt.decorator
    def cancel(self, status: bool = True, quiet: bool = False):
        """Cancel any running jobscripts."""
        status_msg = f"Cancelling jobscripts of workflow {self.path!r}"
        # Type hint for mypy
        status_context: AbstractContextManager[Status] | AbstractContextManager[None] = (
            rich.console.Console().status(status_msg) if status else nullcontext()
        )
        with status_context as status_, self._store.cached_load():
            for sub in self.submissions:
                sub.cancel(quiet=quiet)

    @load_workflow_config
    def _submission_default(self, name: str, value: bool | None) -> bool:
        """Resolve an unset submission option from the workflow or app config."""
        return bool(self._app.config.get(name)) if value is None else value

    def add_submission(
        self,
        tasks: list[int] | None = None,
        JS_parallelism: bool | Literal["direct", "scheduled"] | None = None,
        force_array: bool = False,
        min_jobscripts: bool = True,
        status: bool = True,
        timeit: bool = False,
        record_env_versions: bool | None = None,
    ) -> Submission | None:
        """Add a new submission.

        Parameters
        ----------
        force_array
            Used to force the use of job arrays, even if the scheduler does not support
            it. This is provided for testing purposes only.
        min_jobscripts
            If True (the default), minimise the total number of jobscripts by performing
            as many merges as possible. This may merge otherwise independent jobscripts,
            such that they are run sequentially rather than in parallel.
        timeit: bool
            Time run execution function pathways as the code executes and write out a
            summary to the app-std file. Only functions decorated by `TimeIt.decorator`
            are included.
        """
        # JS_parallelism=None means guess
        # Type hint for mypy
        status_context: AbstractContextManager[Status] | AbstractContextManager[None] = (
            rich.console.Console().status("") if status else nullcontext()
        )
        record_env_versions = self._submission_default(
            "record_env_versions", record_env_versions
        )
        with status_context as status_, self._store.cached_load(), self.batch_update():
            return self._add_submission(
                tasks,
                JS_parallelism,
                force_array,
                min_jobscripts,
                status_,
                timeit,
                record_env_versions,
            )

    @TimeIt.decorator
    @load_workflow_config
    def _add_submission(
        self,
        tasks: Sequence[int] | None = None,
        JS_parallelism: bool | Literal["direct", "scheduled"] | None = None,
        force_array: bool = False,
        min_jobscripts: bool = True,
        status: Status | None = None,
        timeit: bool = False,
        record_env_versions: bool = False,
    ) -> Submission | None:
        """Add a new submission.

        Parameters
        ----------
        force_array
            Used to force the use of job arrays, even if the scheduler does not support
            it. This is provided for testing purposes only.
        min_jobscripts
            If True (the default), minimise the total number of jobscripts by performing
            as many merges as possible. This may merge otherwise independent jobscripts,
            such that they are run sequentially rather than in parallel.
        timeit: bool
            Time run execution function pathways as the code executes and write out a
            summary to the app-std file. Only functions decorated by `TimeIt.decorator`
            are included.
        """
        new_idx = self.num_submissions
        _ = self.submissions  # TODO: just to ensure `submissions` is loaded
        if status:
            status.update("Adding new submission: resolving jobscripts...")

        with self._store.cache_ctx():
            cache = ObjectCache.build(self, elements=True, iterations=True, runs=True)

            # the store cache must remain in use here so `_resolve_singular_jobscripts`
            # can pre-cache parameter sources for `EAR.get_EAR_dependencies`:
            sub_obj: Submission = self._app.Submission(
                index=new_idx,
                workflow=self,
                jobscripts=self.resolve_jobscripts(
                    cache, tasks, force_array, min_jobscripts
                ),
                JS_parallelism=JS_parallelism,
                timeit=timeit,
                record_env_versions=record_env_versions,
            )
            if status:
                status.update("Adding new submission: setting environments...")
            sub_obj._set_environments()
            run_multi_file_lookup = sub_obj.get_run_multi_file_lookup()

        all_EAR_ID = list(sub_obj.all_EAR_IDs)

        if not all_EAR_ID:
            print(
                "There are no pending element action runs, so a new submission was not "
                "added."
            )
            return None

        if status:
            status.update("Adding new submission: making artifact directories...")

        # TODO: a submission should only be "submitted" once shouldn't it?
        # no; there could be an IO error (e.g. internet connectivity), so might
        # need to be able to reattempt submission of outstanding jobscripts.
        self.submissions_path.mkdir(exist_ok=True, parents=True)
        sub_obj.path.mkdir(exist_ok=True)
        sub_obj.tmp_path.mkdir(exist_ok=True)
        sub_obj.app_std_path.mkdir(exist_ok=True)
        sub_obj.js_path.mkdir(exist_ok=True)  # for jobscripts
        sub_obj.js_std_path.mkdir(exist_ok=True)  # for stdout/err stream files
        sub_obj.js_funcs_path.mkdir(exist_ok=True)
        sub_obj.js_run_ids_path.mkdir(exist_ok=True)
        sub_obj.scripts_path.mkdir(exist_ok=True)
        sub_obj.commands_path.mkdir(exist_ok=True)
        if sub_obj.record_env_versions:
            sub_obj.environment_versions_path.mkdir(exist_ok=True)

        if sub_obj.needs_app_log_dir:
            sub_obj.app_log_path.mkdir(exist_ok=True)

        if sub_obj.needs_win_pids_dir:
            sub_obj.js_win_pids_path.mkdir(exist_ok=True)

        if sub_obj.needs_script_indices_dir:
            sub_obj.js_script_indices_path.mkdir(exist_ok=True)

        from ..monitoring.active_runs import enable_tracking

        if status:
            status.update("Adding new submission: enabling active-run tracking...")
        enable_tracking(self, sub_obj.index, sub_obj.jobscripts)

        if status:
            status.update("Adding new submission: writing scripts and command files...")

        # write scripts and command files where possible to the submission directory:
        cmd_file_IDs, run_indices = sub_obj._write_scripts(cache, status)

        sub_obj._set_execute_dirs(run_indices, cache, status)

        if status:
            status.update("Adding new submission: updating the store...")

        with self._store.cached_load(), self.batch_update():
            for id_ in all_EAR_ID:
                file_lookup = run_multi_file_lookup[id_]
                self._store.set_run_submission_data(
                    EAR_ID=id_,
                    cmds_ID=cmd_file_IDs[id_],
                    sub_idx=new_idx,
                    run_file_ID=file_lookup[0],
                    run_file_idx=file_lookup[1],
                )

        sub_obj._ensure_JS_parallelism_set()
        sub_obj_js, _ = sub_obj.to_json_like()
        assert self._submissions is not None
        self._submissions.append(sub_obj)
        self._pending["submissions"].append(new_idx)
        with self._store.cached_load(), self.batch_update():
            self._store.add_submission(new_idx, cast("Mapping[str, JSONed]", sub_obj_js))

        return self.submissions[new_idx]

    @TimeIt.decorator
    def resolve_jobscripts(
        self,
        cache: ObjectCache,
        tasks: Sequence[int] | None = None,
        force_array: bool = False,
        min_jobscripts: bool = True,
    ) -> list[Jobscript]:
        """
        Resolve this workflow to a set of jobscripts to run for a new submission.

        Parameters
        ----------
        force_array
            Used to force the use of job arrays, even if the scheduler does not support
            it. This is provided for testing purposes only.
        min_jobscripts
            If True (the default), minimise the total number of jobscripts by performing
            as many merges as possible. This may merge otherwise independent jobscripts,
            such that they are run sequentially rather than in parallel.

        """
        with self._app.config.cached_config():
            with self.cached_merged_parameters(), self._store.cache_ctx():
                js, element_deps = self._resolve_singular_jobscripts(
                    cache, tasks, force_array
                )

            js_deps = resolve_jobscript_dependencies(js, element_deps)

            for js_idx, jsca in js.items():
                if js_idx in js_deps:
                    jsca["dependencies"] = js_deps[js_idx]  # type: ignore

            js = merge_jobscripts_across_tasks(
                js, min_jobscripts, logger=self._app.submission_logger
            )

            # for direct or (non-array scheduled), combine into jobscripts of multiple
            # blocks for dependent jobscripts that have the same resource hashes
            js_ = resolve_jobscript_blocks(js)

            return [self._app.Jobscript(**i, index=idx) for idx, i in enumerate(js_)]

    def __EAR_obj_map(
        self,
        js_desc: JobScriptDescriptor,
        jsca: JobScriptCreationArguments,
        task: WorkflowTask,
        task_actions: Sequence[tuple[int, int, int]],
        EAR_map: NDArray,
        cache: ObjectCache,
    ) -> Mapping[int, ElementActionRun]:
        assert cache.runs is not None
        all_EAR_IDs: list[int] = []
        for js_elem_idx, (elem_idx, act_indices) in enumerate(
            js_desc["elements"].items()
        ):
            for act_idx in act_indices:
                EAR_ID_i: int = EAR_map[act_idx, elem_idx].item()
                all_EAR_IDs.append(EAR_ID_i)
                js_act_idx = task_actions.index((task.insert_ID, act_idx, 0))
                jsca["EAR_ID"][js_act_idx][js_elem_idx] = EAR_ID_i
        return dict(zip(all_EAR_IDs, (cache.runs[i] for i in all_EAR_IDs)))

    @TimeIt.decorator
    def _resolve_singular_jobscripts(
        self,
        cache: ObjectCache,
        tasks: Sequence[int] | None = None,
        force_array: bool = False,
    ) -> tuple[
        Mapping[int, JobScriptCreationArguments],
        Mapping[int, Mapping[int, Sequence[int]]],
    ]:
        """
        We arrange EARs into `EARs` and `elements` so we can quickly look up membership
        by EAR idx in the `EARs` dict.

        Parameters
        ----------
        force_array
            Used to force the use of job arrays, even if the scheduler does not support
            it. This is provided for testing purposes only.

        Returns
        -------
        submission_jobscripts
            Information for making each jobscript.
        all_element_deps
            For a given jobscript index, for a given jobscript element index within that
            jobscript, this is a list of EAR IDs dependencies of that element.
        """
        task_set = frozenset(tasks if tasks else range(self.num_tasks))

        if self._store.use_cache:
            # pre-cache parameter sources (used in `EAR.get_EAR_dependencies`):
            # note: this cache is unrelated to the `cache` argument
            self.get_all_parameter_sources()

        submission_jobscripts: dict[int, JobScriptCreationArguments] = {}
        all_element_deps: dict[int, dict[int, list[int]]] = {}

        for task_iID, loop_idx_i in self.get_iteration_task_pathway():
            task = self.tasks.get(insert_ID=task_iID)
            if task.index not in task_set:
                continue
            res, res_hash, res_map, EAR_map = generate_EAR_resource_map(
                task, loop_idx_i, cache
            )
            jobscripts, _ = group_resource_map_into_jobscripts(res_map)

            for js_dat in jobscripts:
                # (insert ID, action_idx, index into task_loop_idx):
                task_actions = sorted(
                    set(
                        (task.insert_ID, act_idx_i, 0)
                        for act_idx in js_dat["elements"].values()
                        for act_idx_i in act_idx
                    ),
                    key=lambda x: x[1],
                )
                # Invert the mapping
                task_actions_inv = {k: idx for idx, k in enumerate(task_actions)}
                # task_elements: { JS_ELEM_IDX: [TASK_ELEM_IDX for each task insert ID]}
                task_elements = {
                    js_elem_idx: [task_elem_idx]
                    for js_elem_idx, task_elem_idx in enumerate(js_dat["elements"])
                }
                EAR_idx_arr_shape = (
                    len(task_actions),
                    len(js_dat["elements"]),
                )
                EAR_ID_arr = np.full(
                    EAR_idx_arr_shape,
                    fill_value=JS_BLK_EAR_ID_FILL_VALUE,
                    dtype=np.int32,
                )

                new_js_idx = len(submission_jobscripts)

                is_array = force_array or is_jobscript_array(
                    res[js_dat["resources"]],
                    EAR_ID_arr.shape[1],
                    self._store,
                )
                js_i: JobScriptCreationArguments = {
                    "task_insert_IDs": [task.insert_ID],
                    "task_loop_idx": [loop_idx_i],
                    "task_actions": task_actions,  # map jobscript actions to task actions
                    "task_elements": task_elements,  # map jobscript elements to task elements
                    "EAR_ID": EAR_ID_arr,
                    "resources": res[js_dat["resources"]],
                    "resource_hash": res_hash[js_dat["resources"]],
                    "dependencies": {},
                    "is_array": is_array,
                }

                all_EAR_objs = self.__EAR_obj_map(
                    js_dat, js_i, task, task_actions, EAR_map, cache
                )

                for js_elem_idx, (elem_idx, act_indices) in enumerate(
                    js_dat["elements"].items()
                ):
                    all_EAR_IDs: list[int] = []
                    for act_idx in act_indices:
                        EAR_ID_i: int = EAR_map[act_idx, elem_idx].item()
                        all_EAR_IDs.append(EAR_ID_i)
                        js_act_idx = task_actions_inv[task.insert_ID, act_idx, 0]
                        EAR_ID_arr[js_act_idx][js_elem_idx] = EAR_ID_i

                    # get indices of EARs that this element depends on:
                    EAR_deps_EAR_idx = set(
                        dep_ear_id
                        for main_ear_id in all_EAR_IDs
                        for dep_ear_id in all_EAR_objs[main_ear_id].get_EAR_dependencies()
                        if dep_ear_id not in EAR_ID_arr
                    )
                    if EAR_deps_EAR_idx:
                        all_element_deps.setdefault(new_js_idx, {})[js_elem_idx] = list(
                            EAR_deps_EAR_idx
                        )

                js_i, deps_new = ensure_max_array_size(
                    js_i, all_element_deps.get(new_js_idx, {})
                )
                if deps_new:
                    all_element_deps[new_js_idx] = deps_new

                submission_jobscripts[new_js_idx] = js_i

        return submission_jobscripts, all_element_deps

    @load_workflow_config
    def _record_python_environments(
        self, submission_idx: int, jobscript_idx: int
    ) -> None:
        from ..submission.environment_versions import record_python_environments

        jobscript = self.submissions[submission_idx].jobscripts[jobscript_idx]
        record_python_environments(jobscript)

    @staticmethod
    def _timeit_run_end(
        run_ID: int, run_wall_start: float, jobscript_std=None, status: str = "completed"
    ) -> None:
        if not TimeIt.active:
            return

        elapsed = time.perf_counter() - run_wall_start
        timestamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        print(
            f"[TIMEIT] run-end {timestamp} "
            f"run_id={run_ID} "
            f"status={status} "
            f"elapsed={elapsed:.3f}s",
            file=jobscript_std,
            flush=True,
        )

    @TimeIt.decorator
    @load_workflow_config
    def execute_run(
        self,
        submission_idx: int,
        block_act_key: BlockActionKey,
        run_ID: int,
    ) -> None:
        """Execute commands of a run via a subprocess, using the parameter metadata
        cache."""
        from ..monitoring.active_runs import track_run

        # parameter sources do not change during execution:
        with (
            self._store.parameters_metadata_cache(),
            track_run(self, submission_idx, int(block_act_key[0]), run_ID),
        ):
            return self._execute_run(submission_idx, block_act_key, run_ID)

    @TimeIt.decorator
    @load_workflow_config
    def _execute_run(
        self,
        submission_idx: int,
        block_act_key: BlockActionKey,
        run_ID: int,
    ) -> None:
        """Execute commands of a run via a subprocess."""

        if TimeIt.active:
            # write out to stdout:
            run_wall_start = time.perf_counter()
            timestamp = datetime.now(timezone.utc).isoformat(timespec="milliseconds")

        # CD to submission tmp dir to ensure std streams and exceptions have somewhere
        # sensible to go:
        os.chdir(Submission.get_tmp_path(self.submissions_path, submission_idx))

        sub_str_path = Submission.get_app_std_path(self.submissions_path, submission_idx)
        run_std_path = ElementActionRun.get_run_app_std_path(sub_str_path, run_ID)
        has_commands = False
        command_time = None
        exe = None

        if TimeIt.active and not TimeIt.file_path:
            TimeIt.file_path = run_std_path
            TimeIt.file_mode = "a"

        jobscript_std = sys.stdout
        run_std_preamble = None

        # redirect (as much as possible) app-generated stdout/err to a dedicated file:
        with (
            redirect_std_to_file(run_std_path) as run_std,
            TimeIt("execute_run.prepare"),
            self._store.cached_load(),
        ):
            with TimeIt("execute_run.load_run"):
                js_idx = cast("int", block_act_key[0])
                run = self.get_EARs_from_IDs([run_ID])[0]
                run_std_preamble = run.get_run_std_preamble()
                run_std.preamble = run_std_preamble
                if TimeIt.active:
                    TimeIt.file_preamble = run_std_preamble
                    # write out to stdout:
                    run_pars = run.parents()
                    print(
                        (
                            f"[TIMEIT] run-start {timestamp} run_id={run_ID} "
                            f"task={run_pars['task']} "
                            f"element={run_pars['element']} "
                            f"iteration={run_pars['iteration']} "
                            f"loop={run_pars['loop']} "
                            f"action={run_pars['action']}"
                        ),
                        file=jobscript_std,
                        flush=True,
                    )

                run_dir = None
                self._app.submission_logger.debug(f"{run.skip=}; {run.skip_reason=}")

            if not self.__apply_group_task_conditions(run):
                # run was set to skip due to task condition not being met:
                run._skip = SkipReason.TASK_CONDITION_NOT_MET.value

            # check if we should skip:
            if not run.skip:
                run_dir = run.prepare_directory()
                if run_dir is not None:
                    self._app.submission_logger.debug(
                        f"changing directory to run execution directory: {run_dir}."
                    )
                    os.chdir(run_dir)
                with TimeIt("execute_run.write_data_in_files"):
                    try:
                        with run.raise_on_failure_threshold() as unset_params:
                            if run.action.script:
                                run.write_script_data_in_files(block_act_key)
                            if run.action.has_program:
                                run.write_program_data_in_files(block_act_key)

                            # write the command file that will be executed:
                            cmd_file_path = self.ensure_commands_file(
                                submission_idx, js_idx, run
                            )

                    except UnsetParameterDataErrorBase:
                        # not all required parameter data is set, so fail this run:
                        self._app.submission_logger.debug(
                            f"unset parameter threshold satisfied (or any unset "
                            f"parameters found when trying to write commands file), so "
                            f"not attempting run. unset_params={unset_params!r}."
                        )
                        self.set_EAR_start(run_ID, run_dir, port_number=None)
                        self._check_loop_termination(run)  # not sure if this is required
                        self.set_EAR_end(
                            block_act_key=block_act_key,
                            run=run,
                            exit_code=1,
                        )
                        if TimeIt.active:
                            self._timeit_run_end(
                                run_ID=run.id_,
                                run_wall_start=run_wall_start,
                                status="unset-parameters",
                                jobscript_std=jobscript_std,
                            )
                        return

                    # sufficient parameter data is set so far, but need to pass `unset_params`
                    # on as an environment variable so it can be appended to and failure
                    # thresholds can be rechecked if necessary (i.e. in a Python script
                    # where we also load input parameters "directly")
                    if unset_params:
                        self._app.submission_logger.debug(
                            f"some unset parameters found, but no unset-thresholds met: "
                            f"unset_params={unset_params!r}."
                        )

                    # TODO: pass on unset_params to script as environment variable

                    if not cmd_file_path:
                        self.set_EAR_start(run_ID, run_dir, port_number=None)

                    if run.action.jinja_template_or_template_path:
                        # TODO: write Jinja templates in shared submissions directory
                        run.write_jinja_template()

                if has_commands := bool(cmd_file_path):

                    with TimeIt("execute_run.prepare_execution"):

                        assert isinstance(cmd_file_path, Path)
                        if not cmd_file_path.is_file():
                            raise RuntimeError(
                                f"Command file {cmd_file_path!r} does not exist."
                            )
                        # prepare subprocess command:
                        jobscript = self.submissions[submission_idx].jobscripts[js_idx]
                        cmd = jobscript.shell.get_command_file_launch_command(
                            str(cmd_file_path)
                        )
                        loop_idx_str = ";".join(
                            f"{k}={v}" for k, v in run.element_iteration.loop_idx.items()
                        )
                        rng_spawn_key_str = ",".join(
                            str(key_i) for key_i in run.resources.rng_spawn_key or []
                        )
                        app_caps = self._app.package_name.upper()

                        # TODO: make these optionally set (more difficult to set in combine_script,
                        # so have the option to turn off) [default ON]
                        add_env = {
                            f"{app_caps}_RUN_STD_PATH": str(run_std_path),
                            f"{app_caps}_TASK_IDX": str(run.task.index),
                            f"{app_caps}_TASK_INSERT_ID": str(run.task.insert_ID),
                            f"{app_caps}_RUN_ID": str(run_ID),
                            f"{app_caps}_RUN_IDX": str(run.index),
                            f"{app_caps}_ELEMENT_IDX": str(run.element.index),
                            f"{app_caps}_ELEMENT_ID": str(run.element.id_),
                            f"{app_caps}_ELEMENT_ITER_IDX": str(
                                run.element_iteration.index
                            ),
                            f"{app_caps}_ELEMENT_ITER_ID": str(run.element_iteration.id_),
                            f"{app_caps}_ELEMENT_ITER_LOOP_IDX": loop_idx_str,
                            f"{app_caps}_RUN_RANDOM_SEED": str(run.resources.random_seed),
                            f"{app_caps}_RUN_RNG_SPAWN_KEY": rng_spawn_key_str,
                            f"{app_caps}_TIMEIT": str(TimeIt.active),
                        }

                        if (num_threads := run.resources.num_threads) is not None:
                            add_env[f"{app_caps}_RUN_NUM_THREADS"] = str(num_threads)

                        if (num_cores := run.resources.num_cores) is not None:
                            add_env[f"{app_caps}_RUN_NUM_CORES"] = str(num_cores)

                        if (num_MPI_ranks := run.resources.num_MPI_ranks) is not None:
                            add_env[f"{app_caps}_RUN_NUM_MPI_RANKS"] = str(num_MPI_ranks)

                        if run.action.script:
                            if run.is_snippet_script:
                                script_artifact_name = run.get_script_artifact_name()
                                script_dir = Path(
                                    os.environ[f"{app_caps}_SUB_SCRIPTS_DIR"]
                                )
                                script_name = script_artifact_name
                            else:
                                # not a snippet script; expect the script in the run execute
                                # directory (i.e. created by a previous action)
                                script_dir = Path.cwd()
                                script_name = run.action.script
                            script_name_no_ext = Path(script_name).stem
                            add_env.update(
                                {
                                    f"{app_caps}_RUN_SCRIPT_NAME": script_name,
                                    f"{app_caps}_RUN_SCRIPT_NAME_NO_EXT": script_name_no_ext,
                                    f"{app_caps}_RUN_SCRIPT_DIR": str(script_dir),
                                    f"{app_caps}_RUN_SCRIPT_PATH": str(
                                        script_dir / script_name
                                    ),
                                }
                            )
                        try:
                            if program_path := run.program_path_actual:
                                program_dir = program_path.parent
                                program_name = program_path.name
                                program_name_no_ext = program_path.stem
                                add_env.update(
                                    {
                                        f"{app_caps}_RUN_PROGRAM_NAME": program_name,
                                        f"{app_caps}_RUN_PROGRAM_NAME_NO_EXT": program_name_no_ext,
                                        f"{app_caps}_RUN_PROGRAM_DIR": str(program_dir),
                                        f"{app_caps}_RUN_PROGRAM_PATH": str(program_path),
                                    }
                                )
                        except ValueError:
                            # set run end:
                            self.set_EAR_end(
                                block_act_key=block_act_key,
                                run=run,
                                exit_code=NO_PROGRAM_EXIT_CODE,
                            )
                            raise

                        env = {**dict(os.environ), **add_env}

                        self._app.submission_logger.debug(
                            f"Executing run commands via subprocess with command {cmd!r}, and "
                            f"environment variables as below."
                        )
                        for k, v in env.items():
                            if k.startswith(app_caps):
                                self._app.submission_logger.debug(f"{k} = {v!r}")

                        self._app.submission_logger.debug(
                            "The following secrets are available:"
                        )
                        secrets_env = {}
                        for secret_key in run.get_environment().secrets:
                            self._app.submission_logger.debug(secret_key)
                            secrets_env[secret_key] = self._app.get_secret(secret_key)
                        env.update(secrets_env)

                        exe = self._app.Executor(cmd, env, self._app.package_name)
                        port = (
                            exe.start_zmq_server()
                        )  # start the server so we know the port

                        try:
                            self.set_EAR_start(run_ID, run_dir, port)
                        except:
                            self._app.submission_logger.error(f"Failed to set run start.")
                            exe.stop_zmq_server()
                            raise

        # this subprocess may include commands that redirect to the std_stream file (e.g.
        # calling the app to save a parameter from a shell command output):
        if not run.skip and has_commands:
            assert exe is not None
            if TimeIt.active:
                t_cmd_start = time.perf_counter()
            ret_code = exe.run()  # this also shuts down the server
            if TimeIt.active:
                command_time = time.perf_counter() - t_cmd_start

        # redirect (as much as possible) app-generated stdout/err to a dedicated file:
        with redirect_std_to_file(run_std_path, preamble=run_std_preamble):
            with TimeIt("execute_run.finalise"):
                if run.skip:
                    ret_code = SKIPPED_EXIT_CODE
                elif not (has_commands or run.action.jinja_template):
                    # an action with no commands is valid if it exists only to declare
                    # output files (e.g. an output file parser without a script):
                    declares_files = bool(run.action.output_files)
                    ret_code = 0 if declares_files else NO_COMMANDS_EXIT_CODE
                elif run.action.jinja_template:
                    ret_code = 0
                else:
                    self._check_loop_termination(run)

                # set run end:
                self.set_EAR_end(
                    block_act_key=block_act_key,
                    run=run,
                    exit_code=ret_code,
                )

        if TimeIt.active:
            self._timeit_run_end(run_ID=run.id_, run_wall_start=run_wall_start)
            TimeIt.run_command_time = command_time
            TimeIt.child_orchestration_time = (
                sum(exe.child_orchestration_times) if exe is not None else 0.0
            )
            TimeIt.child_work_time = sum(exe.child_work_times) if exe is not None else 0.0

    @TimeIt.decorator
    def _check_loop_termination(self, run: ElementActionRun) -> set[int]:
        """Check if we need to terminate a loop if this is the last action of the loop
        iteration for this element, and set downstream iteration runs to skip."""

        elem_iter = run.element_iteration
        task = elem_iter.task
        check_loops = []
        to_skip = set()
        for loop_name in elem_iter.loop_idx:
            self._app.logger.info(f"checking loop termination of loop {loop_name!r}.")
            loop = self.loops.get(loop_name)
            if (
                loop.template.termination
                and task.insert_ID == loop.template.termination_task_insert_ID
                and run.element_action.action_idx == max(elem_iter.actions)
            ):
                check_loops.append(loop_name)
                # TODO: test with condition actions
                if loop.test_termination(elem_iter):
                    self._app.logger.info(
                        f"loop {loop_name!r} termination condition met for run "
                        f"ID {run.id_!r}."
                    )
                    to_skip.update(loop.skip_downstream_iterations(elem_iter))
        return to_skip

    @load_workflow_config
    def execute_combined_runs(self, submission_idx: int, jobscript_idx: int) -> None:
        """Execute a combined script (multiple runs) via a subprocess."""

        # CD to submission tmp dir to ensure std streams and exceptions have somewhere
        # sensible to go:
        os.chdir(Submission.get_tmp_path(self.submissions_path, submission_idx))

        sub = self.submissions[submission_idx]
        js = sub.jobscripts[jobscript_idx]

        app_caps = self._app.package_name.upper()
        script_dir = Path(os.environ[f"{app_caps}_SUB_SCRIPTS_DIR"])
        script_name = f"js_{jobscript_idx}.py"  # TODO: refactor script name
        script_path = script_dir / script_name

        add_env = {
            f"{app_caps}_RUN_SCRIPT_NAME": script_name,
            f"{app_caps}_RUN_SCRIPT_NAME_NO_EXT": script_path.stem,
            f"{app_caps}_RUN_SCRIPT_DIR": str(script_dir),
            f"{app_caps}_RUN_SCRIPT_PATH": str(script_path),
            f"{app_caps}_SCRIPT_INDICES_FILE": str(js.combined_script_indices_file_path),
        }
        env = {**dict(os.environ), **add_env}

        # note: unlike in `Workflow.execute_run`, here we can be reasonably sure the
        # commands file already exists, because we call `Action.try_write_commands` with
        # `raise_on_unset=True` in `Workflow._add_submission` during submission.

        # TODO: refactor cmd file name:
        cmd_file_path = sub.commands_path / f"js_{jobscript_idx}{js.shell.JS_EXT}"
        cmd = js.shell.get_command_file_launch_command(str(cmd_file_path))

        self._app.submission_logger.debug(
            f"Executing combined runs via subprocess with command {cmd!r}, and "
            f"environment variables as below."
        )
        for k, v in env.items():
            if k.startswith(app_caps):
                self._app.submission_logger.debug(f"{k} = {v}")

        exe = self._app.Executor(cmd, env, self._app.package_name)
        exe.start_zmq_server()  # start the server
        exe.run()  # this also shuts down the server

    @TimeIt.decorator
    def ensure_commands_file(
        self,
        submission_idx: int,
        js_idx: int,
        run: ElementActionRun,
    ) -> Path | bool:
        """Ensure a commands file exists for the specified run."""
        self._app.persistence_logger.debug("Workflow.ensure_commands_file")

        if run.commands_file_ID is None:
            # no commands to write
            return False

        with self._store.cached_load():
            sub = self.submissions[submission_idx]
            jobscript = sub.jobscripts[js_idx]

            # check if a commands file already exists, first checking using the run ID:
            cmd_file_name = f"{run.id_}{jobscript.shell.JS_EXT}"  # TODO: refactor
            cmd_file_path = jobscript.submission.commands_path / cmd_file_name

            if not cmd_file_path.is_file():
                # then check for a file from the "root" run ID (the run ID of a run that
                # shares the same commands file):

                cmd_file_name = (
                    f"{run.commands_file_ID}{jobscript.shell.JS_EXT}"  # TODO: refactor
                )
                cmd_file_path = jobscript.submission.commands_path / cmd_file_name

            if not cmd_file_path.is_file():
                # no file available, so write (using the run ID):
                try:
                    cmd_file_path = run.try_write_commands(
                        jobscript=jobscript,
                        environments=sub.environments,
                        raise_on_unset=True,
                        timeit=sub.timeit,
                    )
                except OutputFileParserNoOutputError:
                    # no commands to write, might be used just for saving files
                    return False

        return cmd_file_path

    @TimeIt.decorator
    def process_shell_parameter_output(
        self, name: str, value: str, EAR_ID: int, cmd_idx: int, stderr: bool = False
    ) -> Any:
        """Process the shell stdout/stderr stream according to the associated Command
        object."""
        with self._store.cached_load(), self.batch_update():
            EAR = self.get_EARs_from_IDs(EAR_ID)
            command = EAR.action.commands[cmd_idx]
            return command.process_std_stream(name, value, stderr)

    @TimeIt.decorator
    def save_parameter(
        self,
        name: str,
        value: Any,
        EAR_ID: int,
    ):
        """
        Save a parameter where an EAR can find it.

        With the Zarr store, output ndarrays use Zstandard-compressed NPZ archives
        instead of legacy array datasets unless excluded by task/schema
        ``disable_array_outputs``.
        This is a temporary storage workaround. The JSON store
        retains its existing encoding and does not write NPZ archives.
        """
        self._app.logger.info(f"save parameter {name!r} for EAR_ID {EAR_ID}.")
        self._app.logger.debug(f"save parameter {name!r} value is {value!r}.")
        with self._store.cached_load(), self.batch_update():
            EAR = self.get_EARs_from_IDs(EAR_ID)
            param_id = EAR.data_idx[name]
            self.set_parameter_value(param_id, value)

    @property
    def _array_output_fs(self) -> AbstractFileSystem:
        if self._store.fs is None:
            raise RuntimeError("Array outputs require a store filesystem.")
        return self._store.fs

    def _list_array_output_names(self, *, include_internal: bool = False) -> list[str]:
        """Return sorted output names that have shard or consolidated archives."""
        root = (Path(self._store.path) / "parameters" / "array_outputs").as_posix()
        if not self._array_output_fs.exists(root):
            return []
        fs = self._array_output_fs
        names = {
            Path(path).parent.parent.name for path in fs.glob(f"{root}/*/*/*.npz.zst")
        }
        names |= {
            Path(path).parents[3].name
            for path in fs.glob(f"{root}/*/{ARRAY_OUTPUT_SUBMISSIONS_DIR}/*/*/*.npz.zst")
        }
        member_archives = self._list_member_array_output_archive_paths()
        for path in member_archives:
            index = read_member_array_output_index(fs, path.as_posix())
            if index["version"] == 2:
                names.update(index["paths"])
            else:
                for array_paths in index["schemas"].values():
                    names.update(array_paths)
        names |= {
            Path(path).parent.name
            for path in fs.glob(f"{root}/*/{ARRAY_OUTPUT_CONSOLIDATED_NAME}")
        }
        names |= {
            Path(path).parent.name
            for path in fs.glob(f"{root}/*/{ARRAY_OUTPUT_LEGACY_CONSOLIDATED_NAME}")
        }
        if not include_internal:
            names = {n for n in names if not n.endswith(f".{ARRAY_OUTPUT_MASK_SUFFIX}")}
        return sorted(names)

    def list_array_outputs(self) -> list[str]:
        """Return sorted names of outputs with array archives.

        Both shard archives (``.submissions/<submission>/<shard>/<file>.npz.zst``,
        or the legacy ``<shard>/<file>.npz.zst``) and consolidated archives
        (see :meth:`consolidate_array_outputs`) are considered. Internal ``__mask__``
        archives (masked-array masks) are excluded.
        """
        return self._list_array_output_names()

    def _get_array_output_root(self, name: str) -> Path:
        """Return the directory holding all archives for one array output."""
        output_name = name.removeprefix("outputs.")
        if not output_name or any(
            not component
            or component in {".", ".."}
            or "/" in component
            or "\\" in component
            for component in output_name.split(".")
        ):
            raise ValueError(f"Invalid dot-delimited array output path: {name!r}.")
        return Path(self._store.path) / "parameters" / "array_outputs" / output_name

    def _get_array_output_consolidated_path(self, name: str) -> Path:
        """Return the path of the single-file consolidated archive for an output."""
        return self._get_array_output_root(name) / ARRAY_OUTPUT_CONSOLIDATED_NAME

    def _existing_array_output_consolidated_path(self, name: str) -> Path | None:
        for filename in (
            ARRAY_OUTPUT_CONSOLIDATED_NAME,
            ARRAY_OUTPUT_LEGACY_CONSOLIDATED_NAME,
        ):
            path = self._get_array_output_root(name) / filename
            if self._array_output_fs.exists(path.as_posix()):
                return path
        return None

    def _list_array_output_shard_paths(self, name: str) -> list[Path]:
        """Return sorted shard archive paths for an output.

        Includes submission-indexed shards and legacy shards written before shard
        paths included the submission index.
        """
        root = self._get_array_output_root(name).as_posix()
        fs = self._array_output_fs
        return sorted(
            Path(path)
            for pattern in (
                f"{root}/{ARRAY_OUTPUT_SUBMISSIONS_DIR}/*/*/*.npz.zst",
                f"{root}/*/*.npz.zst",
            )
            for path in fs.glob(pattern)
        )

    def _list_array_output_archive_paths(self, name: str) -> list[Path]:
        """Return all archive paths for an output: shards, then consolidated (if any)."""
        paths = self._list_array_output_shard_paths(name)
        consolidated = self._existing_array_output_consolidated_path(name)
        if consolidated is not None:
            paths.append(consolidated)
        return paths

    def _resolve_array_output_archive_path(
        self, name: str, shard_key: tuple[int, int]
    ) -> Path | None:
        """Return the archive that likely holds a run's entry, or None if none exists.

        Prefer the run's submission-indexed shard, then its legacy shard, then the
        consolidated archive. Runs saved after consolidation live in new shard
        archives, so shards and the consolidated archive may coexist. Legacy shard
        IDs are reused across submissions, so readers must fall back to the
        consolidated archive if a legacy shard does not contain the run.
        """
        return next(iter(self._list_array_output_candidate_paths(name, shard_key)), None)

    def _list_array_output_candidate_paths(
        self, name: str, shard_key: tuple[int, int] | None
    ) -> list[Path]:
        """Return existing archives that may hold a run's entry, in preference order.

        Without a shard key, only the consolidated archive is a candidate.
        """
        paths: list[Path] = []
        if shard_key is not None:
            submission_idx, run_file_ID = shard_key
            for shard in (
                self._get_array_output_archive_path(name, submission_idx, run_file_ID),
                self._get_legacy_array_output_archive_path(name, run_file_ID),
            ):
                if self._array_output_fs.exists(shard.as_posix()):
                    paths.append(shard)
        consolidated = self._existing_array_output_consolidated_path(name)
        if consolidated is not None:
            paths.append(consolidated)
        return paths

    def _load_array_output_archive(
        self, name: str, path: Path, cache: dict[Path, _ArrayOutputArchive]
    ) -> _ArrayOutputArchive:
        """Load an archive via ``cache``; a missing shard falls back to the consolidated
        archive, which is then cached under the shard path as well."""
        if path not in cache:
            try:
                cache[path] = self._read_array_output_archive(path)
            except FileNotFoundError:
                consolidated = self._existing_array_output_consolidated_path(name)
                if consolidated is None:
                    raise
                if path == consolidated:
                    raise
                if consolidated not in cache:
                    try:
                        cache[consolidated] = self._read_array_output_archive(
                            consolidated
                        )
                    except FileNotFoundError:
                        raise FileNotFoundError(
                            f"No array-output archive for {name!r}: neither {path} "
                            f"nor {consolidated} exists."
                        ) from None
                cache[path] = cache[consolidated]
        return cache[path]

    def _get_array_output_archive_path(
        self, name: str, submission_idx: int, run_file_ID: int
    ) -> Path:
        """Return a Zstandard-compressed NPZ shard path for a run-file.

        Run-file IDs are only unique within a submission, so shards are grouped by
        submission index to keep concurrently running submissions apart. Within a
        submission, run-file IDs use the same quotient/remainder mapping as
        ``base_multi``, with 500 files per directory.
        """
        root = self._get_array_output_root(name)
        if submission_idx < 0:
            raise ValueError(f"Invalid array output submission index: {submission_idx}.")
        if run_file_ID < 0:
            raise ValueError(f"Invalid array output run-file ID: {run_file_ID}.")
        return get_run_multi_chunk_path(
            run_file_ID,
            root / ARRAY_OUTPUT_SUBMISSIONS_DIR / str(submission_idx),
            max_per_dir=500,
        ).with_suffix(".npz.zst")

    def _get_legacy_array_output_archive_path(self, name: str, run_file_ID: int) -> Path:
        """Return the pre-submission-index shard path; used only for reading."""
        root = self._get_array_output_root(name)
        if run_file_ID < 0:
            raise ValueError(f"Invalid array output run-file ID: {run_file_ID}.")
        return get_run_multi_chunk_path(run_file_ID, root, max_per_dir=500).with_suffix(
            ".npz.zst"
        )

    @staticmethod
    def _get_array_output_shard_key(EAR: ElementActionRun) -> tuple[int, int] | None:
        """Return the run's ``(submission_idx, run_file_ID)``, if submitted."""
        if EAR.submission_idx is None or EAR.run_file_ID is None:
            return None
        return EAR.submission_idx, EAR.run_file_ID

    def _list_member_array_output_archive_paths(
        self, output_name: str | None = None
    ) -> list[Path]:
        root = (Path(self._store.path) / "parameters" / "array_outputs").as_posix()
        if output_name is None:
            pattern = f"{root}/*/.members/*/*/*.zip"
            consolidated_pattern = f"{root}/*/.members/consolidated.zip"
        else:
            output_root = (
                Path(self._store.path)
                / "parameters"
                / "array_outputs"
                / output_name
                / ".members"
            ).as_posix()
            pattern = f"{output_root}/*/*/*.zip"
            consolidated_pattern = f"{output_root}/consolidated.zip"
        paths = {Path(path) for path in self._array_output_fs.glob(pattern)}
        paths.update(
            Path(path) for path in self._array_output_fs.glob(consolidated_pattern)
        )
        return sorted(paths)

    def _list_member_array_output_shard_paths(self, output_name: str) -> list[Path]:
        root = (
            Path(self._store.path)
            / "parameters"
            / "array_outputs"
            / output_name
            / ".members"
        ).as_posix()
        return sorted(
            Path(path) for path in self._array_output_fs.glob(f"{root}/*/*/*.zip")
        )

    def _list_member_array_output_roots(self) -> set[str]:
        roots = set()
        for path in self._list_member_array_output_archive_paths():
            index = read_member_array_output_index(self._array_output_fs, path.as_posix())
            roots.add(index["output_name"])
        return roots

    def _get_member_array_output_root(self, name: str) -> str | None:
        name = name.removeprefix("outputs.")
        matches = [
            root
            for root in self._list_member_array_output_roots()
            if name == root or name.startswith(f"{root}.")
        ]
        return max(matches, key=len) if matches else None

    def _save_array_output(self, EAR: ElementActionRun, name: str, value: Any) -> None:
        """Append array data and EAR metadata to a Zstandard-compressed NPZ archive."""
        self._save_array_output_entries(EAR, name, [(None, np.asarray(value))])

    def _save_array_output_entries(
        self,
        EAR: ElementActionRun,
        name: str,
        entries: Sequence[tuple[int | None, np.ndarray]],
    ) -> None:
        """Append a producing run's arrays in one write per logical sub-parameter."""
        if not entries:
            raise ValueError(f"No entries supplied for array output {name!r}.")
        shard_key = self._get_array_output_shard_key(EAR)
        if shard_key is None:
            raise ValueError(
                f"Cannot save array output {name!r}: EAR {EAR.id_} has no submission "
                "index or run_file_ID."
            )
        archive_path = self._get_array_output_archive_path(name, *shard_key)
        archive_path.parent.mkdir(parents=True, exist_ok=True)

        metadata_values = {
            "task_insert_ID": EAR.task.insert_ID,
            "task_idx": EAR.task.index,
            "element_idx": EAR.element.index,
            "element_ID": EAR.element.id_,
            "iteration_idx": EAR.element_iteration.index,
            "iteration_ID": EAR.element_iteration.id_,
            "action_idx": EAR.element_action.action_idx,
            "run_idx": EAR.index,
            "run_ID": EAR.id_,
        }

        dtype = entries[0][1].dtype
        ndim = entries[0][1].ndim
        for _, value in entries:
            if value.dtype.hasobject:
                raise TypeError(
                    f"Array output {name!r} has object dtype, which cannot be "
                    "stored without pickle."
                )
            dtype = _resolve_array_output_dtype(
                name, dtype, value.dtype, action="append to"
            )
            if value.ndim != ndim:
                raise ValueError(
                    f"Array output {name!r} has different dimensionality across members."
                )
        shapes = np.asarray([value.shape for _, value in entries], dtype=np.int32)
        max_shape = tuple(int(dim) for dim in shapes.max(axis=0))
        data = np.zeros((len(entries), *max_shape), dtype=dtype)
        for idx, (_, value) in enumerate(entries):
            value_index: tuple[int | slice, ...] = (
                idx,
                *(slice(0, dim) for dim in value.shape),
            )
            data[value_index] = value
        stored_metadata = {
            key: np.full(len(entries), metadata_value, dtype=np.int64)
            for key, metadata_value in metadata_values.items()
        }
        member_indices = (
            np.asarray(
                [idx if idx is not None else -1 for idx, _ in entries], dtype=np.int64
            )
            if any(idx is not None for idx, _ in entries)
            else None
        )
        archive = _ArrayOutputArchive(
            data=data,
            shape=shapes if not np.all(shapes == shapes[0]) else None,
            member_idx=member_indices,
            **stored_metadata,
        )
        archives = [archive]
        if archive_path.exists():
            previous = self._read_array_output_archive(archive_path)
            _resolve_array_output_dtype(
                name, previous.data.dtype, dtype, action="append to"
            )
            archives.insert(0, previous)
        archive_data = self._merge_array_output_archives(name, archives)
        buffer = BytesIO()
        np.savez(buffer, allow_pickle=False, **archive_data)
        atomic_write(
            archive_path, zstd.ZstdCompressor(level=1).compress(buffer.getvalue())
        )

    def _get_member_array_output_archive_path(
        self, output_name: str, submission_idx: int, run_file_ID: int
    ) -> Path:
        """Return the member-output archive for one execution shard.

        Run-file IDs are only unique within a submission, so shards are grouped by
        submission index to keep concurrently running submissions apart.
        """
        if submission_idx < 0:
            raise ValueError(f"Invalid array output submission index: {submission_idx}.")
        if run_file_ID < 0:
            raise ValueError(f"Invalid array output run-file ID: {run_file_ID}.")
        root = self._get_array_output_root(output_name) / ".members" / str(submission_idx)
        return get_run_multi_chunk_path(run_file_ID, root, max_per_dir=500).with_suffix(
            ".zip"
        )

    def _get_member_array_output_consolidated_path(self, output_name: str) -> Path:
        return self._get_array_output_root(output_name) / ".members" / "consolidated.zip"

    def _save_member_array_output(
        self,
        EAR: ElementActionRun,
        output_name: str,
        entries: dict[str, list[tuple[int | None, np.ndarray]]],
    ) -> None:
        """Store each output member in its producing run-file shard."""
        shard_key = self._get_array_output_shard_key(EAR)
        if shard_key is None:
            raise ValueError(
                f"Cannot save member arrays for EAR {EAR.id_}: it has no submission "
                "index or run_file_ID."
            )
        members: dict[int, dict[str, np.ndarray]] = defaultdict(dict)
        for name, values in entries.items():
            for member_idx, value in values:
                record_idx = -1 if member_idx is None else member_idx
                if name in members[record_idx]:
                    raise ValueError(
                        f"Duplicate array output {name!r} for member {record_idx} "
                        f"of EAR {EAR.id_}."
                    )
                members[record_idx][name] = value
        metadata = {
            "task_insert_ID": EAR.task.insert_ID,
            "task_idx": EAR.task.index,
            "element_idx": EAR.element.index,
            "element_ID": EAR.element.id_,
            "iteration_idx": EAR.element_iteration.index,
            "iteration_ID": EAR.element_iteration.id_,
            "action_idx": EAR.element_action.action_idx,
            "run_idx": EAR.index,
        }
        write_member_array_output_archive(
            self._get_member_array_output_archive_path(output_name, *shard_key),
            output_name,
            EAR.id_,
            shard_key[1],
            metadata,
            dict(members),
        )

    def _read_member_array_output_record(
        self,
        output_name: str,
        run_ID: int,
        shard_key: tuple[int, int],
        member_idx: int,
    ) -> dict[str, np.ndarray] | None:
        """Read a member record from a live shard or consolidated archive."""
        shard = self._get_member_array_output_archive_path(output_name, *shard_key)
        consolidated = self._get_member_array_output_consolidated_path(output_name)
        paths = [
            path
            for path in (shard, consolidated)
            if self._array_output_fs.exists(path.as_posix())
        ]
        for archive_path in paths:
            index = read_member_array_output_index(
                self._array_output_fs, archive_path.as_posix()
            )
            if index["output_name"] != output_name:
                raise ValueError(
                    f"Member-array archive {archive_path} belongs to "
                    f"{index['output_name']!r}, not {output_name!r}."
                )
            try:
                return read_member_array_output_record(
                    self._array_output_fs,
                    archive_path.as_posix(),
                    run_ID,
                    member_idx,
                    index=index,
                )
            except KeyError:
                continue
        return None

    def _get_member_array_output_rows(
        self,
        name: str,
        run_IDs: Sequence[int] | None,
        *,
        member_idx: int | None,
        output_shards: dict[int, tuple[str, tuple[int, int]]] | None = None,
    ) -> list[tuple[np.ndarray, dict[str, int], int]]:
        """Return matching array rows from member bundles, if any."""
        name = name.removeprefix("outputs.")
        archive_paths: list[Path]
        if run_IDs is None:
            archive_paths = self._list_member_array_output_archive_paths()
        else:
            archive_paths = []
            for run_ID in dict.fromkeys(run_IDs):
                output_shard = (output_shards or {}).get(run_ID)
                if output_shard is None:
                    continue
                output_root, shard_key = output_shard
                shard = self._get_member_array_output_archive_path(
                    output_root, *shard_key
                )
                if self._array_output_fs.exists(shard.as_posix()):
                    archive_paths.append(shard)
                consolidated = self._get_member_array_output_consolidated_path(
                    output_root
                )
                if self._array_output_fs.exists(consolidated.as_posix()):
                    archive_paths.append(consolidated)
            archive_paths = list(dict.fromkeys(archive_paths))
        archive_paths.sort(key=lambda path: path.name == ARRAY_OUTPUT_CONSOLIDATED_NAME)
        shadowed_run_IDs = {
            record["run_ID"]
            for path in archive_paths
            if path.name != ARRAY_OUTPUT_CONSOLIDATED_NAME
            for record in read_member_array_output_index(
                self._array_output_fs, path.as_posix()
            )["records"]
        }

        rows_by_run: dict[int, list[tuple[np.ndarray, dict[str, int], int]]] = (
            defaultdict(list)
        )
        seen: set[tuple[int, int]] = set()
        for path in archive_paths:
            index = read_member_array_output_index(self._array_output_fs, path.as_posix())
            schema_positions = (
                {
                    schema_id: {array_path: idx for idx, array_path in enumerate(paths)}
                    for schema_id, paths in index["schemas"].items()
                }
                if index["version"] == 1
                else None
            )
            matching_records = []
            for record in index["records"]:
                if (
                    (
                        path.name == ARRAY_OUTPUT_CONSOLIDATED_NAME
                        and record["run_ID"] in shadowed_run_IDs
                    )
                    or not member_array_output_record_has_array(
                        index,
                        record,
                        name,
                        schema_positions=schema_positions,
                    )
                    or (run_IDs is not None and record["run_ID"] not in run_IDs)
                    or (member_idx is not None and record["member_idx"] != member_idx)
                ):
                    continue
                key = record["run_ID"], record["member_idx"]
                if key in seen:
                    raise ValueError(f"Duplicate member-array record {key} for {name!r}.")
                seen.add(key)
                matching_records.append(record)
            arrays_by_key = read_member_array_output_records(
                self._array_output_fs,
                path.as_posix(),
                [(record["run_ID"], record["member_idx"]) for record in matching_records],
                index=index,
                name=name,
            )
            for record in matching_records:
                key = record["run_ID"], record["member_idx"]
                arrays = arrays_by_key[key]
                metadata = dict(record["metadata"])
                metadata["run_ID"] = record["run_ID"]
                rows_by_run[record["run_ID"]].append(
                    (arrays[name], metadata, record["member_idx"])
                )
        if run_IDs is None:
            return [row for run_rows in rows_by_run.values() for row in run_rows]
        return [row for run_ID in run_IDs for row in rows_by_run.get(run_ID, [])]

    @TimeIt.decorator
    def get_array_output(
        self, name: str, run_IDs: int | Iterable[int] | None = None, *, sort: bool = True
    ) -> ArrayOutput:
        """Read a saved array output for one run ID or an iterable of run IDs.

        Return an :class:`ArrayOutput` with data and all per-run metadata selected
        including repeated IDs. By default, sort lexicographically by task insert ID,
        element index, iteration index, action index, run index, then member index.
        Equal keys retain their requested order. With ``sort=False``, preserve the
        requested order. Data,
        metadata, and shapes are reordered together. For a scalar ID, ``data`` is that
        run's array for ordinary outputs. Member outputs retain their leading member
        axis even for a scalar run ID, with original indices in ``member_idx``.
        For multiple entries, data is stacked when no shape metadata is present
        and all shapes match, otherwise it is a list. Sparse sub-parameters contain
        only members that supplied that array.

        New Zarr array outputs are stored as indexed per-run records in
        ``.members`` archives, optionally merged into one ``consolidated.zip`` per
        output by :meth:`consolidate_array_outputs`. Reads can select one array path
        without loading unrelated large arrays. Existing per-path NPZ/Zstandard
        archives and version-1 member archives remain readable and are migrated when
        consolidated.
        With ``run_IDs=None``, include every saved run for this output, across tasks
        and iterations. With ``sort=False``, archives are visited in path order.
        """
        return self._get_array_output(name, run_IDs, sort=sort)

    def _get_array_output(
        self,
        name: str,
        run_IDs: int | Iterable[int] | None = None,
        *,
        sort: bool = True,
        run: ElementActionRun | None = None,
        member_idx: int | None = None,
        resolved_path: Path | None = None,
    ) -> ArrayOutput:
        """Read arrays, optionally reusing a resolved run and selecting one member."""
        loaded_archives: dict[Path, _ArrayOutputArchive] = {}
        run_files: list[tuple[int, Path, tuple[int, int] | None]]
        if run_IDs is None:
            is_single_run = False
            run_files = []
            for archive_path in self._list_array_output_archive_paths(name):
                archive = self._read_array_output_archive(archive_path)
                loaded_archives[archive_path] = archive
                run_files.extend(
                    (int(run_ID), archive_path, None)
                    for run_ID in dict.fromkeys(archive.run_ID)
                )
        elif isinstance(run_IDs, (int, np.integer)):
            is_single_run = True
            requested_run_IDs = [int(cast(int, run_IDs))]
            EAR = run if run is not None else self.get_EARs_from_IDs(requested_run_IDs[0])
            EARs: list[ElementActionRun] = [cast(ElementActionRun, EAR)]
        else:
            is_single_run = False
            requested_run_IDs = [int(run_ID) for run_ID in cast("Iterable[int]", run_IDs)]
            EAR_result_list = cast(
                list[ElementActionRun], self.get_EARs_from_IDs(requested_run_IDs)
            )
            EARs_by_ID = {EAR.id_: EAR for EAR in EAR_result_list}
            EARs = [EARs_by_ID[run_ID] for run_ID in requested_run_IDs]

        if run_IDs is not None:
            run_files = []
            for run_ID, EAR in zip(requested_run_IDs, EARs):
                shard_key = self._get_array_output_shard_key(EAR)
                if shard_key is None:
                    raise ValueError(
                        f"Cannot read array output {name!r}: EAR {run_ID} has no "
                        "submission index or run_file_ID."
                    )
                # the existing shard path, or the new shard path, from which loading
                # falls back to the consolidated archive:
                run_files.append(
                    (
                        run_ID,
                        (
                            resolved_path
                            or self._resolve_array_output_archive_path(name, shard_key)
                            or self._get_array_output_archive_path(name, *shard_key)
                        ),
                        shard_key,
                    )
                )
        member_output_shards = {}
        if run_IDs is not None:
            requested_name = name.removeprefix("outputs.")
            for EAR in EARs:
                output_roots = []
                for output in getattr(EAR, "data_idx", {}):
                    if not output.startswith("outputs."):
                        continue
                    output_root = output.removeprefix("outputs.")
                    if requested_name == output_root or requested_name.startswith(
                        f"{output_root}."
                    ):
                        output_roots.append(output_root)
                shard_key = self._get_array_output_shard_key(EAR)
                if output_roots and shard_key is not None:
                    member_output_shards[EAR.id_] = (
                        max(output_roots, key=len),
                        shard_key,
                    )
        member_rows = self._get_member_array_output_rows(
            name,
            None if run_IDs is None else requested_run_IDs,
            member_idx=member_idx,
            output_shards=member_output_shards,
        )
        if not run_files and not member_rows:
            raise ValueError(f"No saved runs selected for array output {name!r}.")
        output_arrays: list[np.ndarray] = []
        metadata: dict[str, list[np.ndarray]] = {
            field.name: []
            for field in fields(ArrayOutput)
            if field.name not in {"name", "data", "shape", "member_idx"}
        }
        output_shapes: list[tuple[int, ...]] = []
        has_shape_metadata = len({value.shape for value, _, _ in member_rows}) > 1
        has_member_metadata = any(
            record_member_idx >= 0 for _, _, record_member_idx in member_rows
        )
        member_indices: list[int] = []
        member_run_IDs = {record["run_ID"] for _, record, _ in member_rows}
        # Chunked-archive entries are filled in after the loop, grouped by chunk, so
        # each chunk is decompressed once however the requested rows are interleaved:
        pending_chunked: dict[
            int, tuple[ChunkedArray, np.ndarray | None, list[int], list[int]]
        ] = {}

        def trim_entry(
            entry: np.ndarray, shapes: np.ndarray | None, archive_idx: int
        ) -> tuple[np.ndarray, tuple[int, ...]]:
            if shapes is None:
                return entry, entry.shape
            array_shape = tuple(int(dim) for dim in shapes[archive_idx])
            return (
                np.array(entry[tuple(slice(0, dim) for dim in array_shape)]),
                array_shape,
            )

        for value, record_metadata, record_member_idx in member_rows:
            output_arrays.append(value)
            output_shapes.append(value.shape)
            member_indices.append(record_member_idx)
            for key, values in metadata.items():
                metadata[key].append(np.asarray([record_metadata[key]], dtype=np.uint32))
        with ExitStack() as readers:
            opened_archives: set[int] = set()
            for run_ID, archive_path, shard_key in run_files:
                if run_ID in member_run_IDs:
                    continue
                try:
                    archive = self._load_array_output_archive(
                        name, archive_path, loaded_archives
                    )
                except FileNotFoundError:
                    if run_ID in member_run_IDs:
                        continue
                    raise
                if not np.any(archive.run_ID == run_ID):
                    # the run may be in another candidate archive: legacy shard IDs are
                    # reused across submissions, and a run-file's runs may be split
                    # between legacy and submission-indexed shards after an upgrade:
                    for candidate in self._list_array_output_candidate_paths(
                        name, shard_key
                    ):
                        if candidate == archive_path:
                            continue
                        archive = self._load_array_output_archive(
                            name, candidate, loaded_archives
                        )
                        if np.any(archive.run_ID == run_ID):
                            break
                    if run_ID in member_run_IDs and not np.any(archive.run_ID == run_ID):
                        continue
                data, shapes = archive.data, archive.shape
                if isinstance(data, ChunkedArray) and id(data) not in opened_archives:
                    readers.enter_context(data.reading())
                    opened_archives.add(id(data))
                has_shape_metadata |= shapes is not None
                has_member_metadata |= archive.member_idx is not None
                if isinstance(data, ChunkedArray):
                    start, stop = np.searchsorted(
                        archive.run_ID, run_ID, side="left"
                    ), np.searchsorted(archive.run_ID, run_ID, side="right")
                    matching_indices = np.arange(start, stop)
                else:
                    matching_indices = np.flatnonzero(archive.run_ID == run_ID)
                if not len(matching_indices) or (
                    archive.member_idx is None and len(matching_indices) != 1
                ):
                    raise ValueError(
                        f"Expected one entry for run ID {run_ID} in array-output archive "
                        f"for {name!r}, found {len(matching_indices)}."
                    )

                if archive.member_idx is not None:
                    if member_idx is not None:
                        matching_indices = matching_indices[
                            archive.member_idx[matching_indices] == member_idx
                        ]
                        if not len(matching_indices):
                            raise ValueError(
                                f"Missing member {member_idx} for array output {name!r} "
                                f"of EAR {run_ID}."
                            )
                    selected_members = archive.member_idx[matching_indices]
                    if len(np.unique(selected_members)) != len(selected_members):
                        raise ValueError(
                            f"Duplicate member indices for run ID {run_ID} in "
                            f"array output {name!r}."
                        )
                    matching_indices = matching_indices[
                        np.argsort(selected_members, kind="stable")
                    ]
                for archive_idx in matching_indices:
                    if isinstance(data, ChunkedArray):
                        pending = pending_chunked.setdefault(
                            id(data), (data, shapes, [], [])
                        )
                        pending[2].append(len(output_arrays))
                        pending[3].append(int(archive_idx))
                        output_arrays.append(np.empty(0))  # placeholder
                        output_shapes.append(())
                    else:
                        entry, array_shape = trim_entry(
                            np.array(data[archive_idx]), shapes, int(archive_idx)
                        )
                        output_arrays.append(entry)
                        output_shapes.append(array_shape)
                    member_indices.append(
                        int(archive.member_idx[archive_idx])
                        if archive.member_idx is not None
                        else -1
                    )
                    for key, values in metadata.items():
                        values.append(
                            getattr(archive, key)[archive_idx : archive_idx + 1]
                        )
            for (
                chunked,
                chunked_shapes,
                positions,
                archive_indices,
            ) in pending_chunked.values():
                for position, pending_archive_idx, entry in zip(
                    positions, archive_indices, chunked.take(archive_indices)
                ):
                    output_arrays[position], output_shapes[position] = trim_entry(
                        entry, chunked_shapes, pending_archive_idx
                    )

        combined_metadata = {
            key: np.concatenate(values) for key, values in metadata.items()
        }
        members = np.asarray(member_indices, dtype=np.int64)
        if sort and not is_single_run:
            order = np.lexsort(
                tuple(
                    members if key == "member_idx" else combined_metadata[key]
                    for key in (
                        "member_idx",
                        "run_idx",
                        "action_idx",
                        "iteration_idx",
                        "element_idx",
                        "task_insert_ID",
                    )
                )
            )
            output_arrays = [output_arrays[idx] for idx in order]
            output_shapes = [output_shapes[idx] for idx in order]
            members = members[order]
            combined_metadata = {
                key: values[order] for key, values in combined_metadata.items()
            }

        result_data: np.ndarray | list[np.ndarray]
        if is_single_run and not has_member_metadata:
            result_data = output_arrays[0]
        elif not has_shape_metadata and all(
            array.shape == output_arrays[0].shape for array in output_arrays[1:]
        ):
            result_data = np.stack(output_arrays)
        else:
            result_data = output_arrays
        return ArrayOutput(
            name=name.removeprefix("outputs."),
            data=result_data,
            **combined_metadata,
            shape=(
                np.asarray(output_shapes, dtype=np.int32) if has_shape_metadata else None
            ),
            member_idx=members if has_member_metadata else None,
        )

    def export_array_output(
        self,
        name: str,
        run_IDs: int | Iterable[int] | None = None,
        path: str | Path | None = None,
        *,
        sort: bool = True,
        overwrite: bool = False,
    ) -> Path:
        """Export the selected array output to a single NumPy ``.npy`` file.

        Selection, sorting, and scalar-run shape follow :meth:`get_array_output`.
        List-backed results are stacked if all selected shapes match; otherwise
        raise ValueError before writing. Write to exactly ``path`` (no automatic
        suffix) and return that path. ``path`` is required; omit ``run_IDs`` to
        export every saved run. Existing files raise FileExistsError unless
        ``overwrite=True``.
        """
        if path is None:
            raise TypeError("export_array_output requires an output path.")
        if not overwrite and Path(path).exists():
            raise FileExistsError(f"Export destination already exists: {path}")
        output = self.get_array_output(name, run_IDs, sort=sort)
        return self._export_array_output(output, path, overwrite=overwrite)

    @staticmethod
    def _export_array_output(
        output: ArrayOutput, path: str | Path, *, overwrite: bool = False
    ) -> Path:
        destination = Path(path)
        if not overwrite and destination.exists():
            raise FileExistsError(f"Export destination already exists: {path}")
        data = output.data
        if isinstance(data, list):
            if not data or any(array.shape != data[0].shape for array in data[1:]):
                raise ValueError(
                    f"Cannot export array output {output.name!r}: "
                    "selected array shapes are inconsistent or empty."
                )
            data = np.stack(data)
        buffer = BytesIO()
        np.save(buffer, data, allow_pickle=False)
        if overwrite:
            atomic_write(destination, buffer.getvalue())
        else:
            with destination.open("xb") as stream:
                stream.write(buffer.getvalue())
        return destination

    @TimeIt.decorator
    def consolidate_array_outputs(
        self,
        names: str | Iterable[str] | None = None,
        *,
        status: bool = True,
        temp_dir: str | Path | None = None,
    ) -> dict[str, Path]:
        """Merge each output's shard archives into one indexed ``consolidated.zip``.

        For every selected output, all shard archives
        (``.submissions/<submission>/<shard>/<file>.npz.zst``, plus any legacy
        ``<shard>/<file>.npz.zst``) and
        any existing consolidated archive are merged, sorted by run ID, written
        atomically to ``parameters/array_outputs/<name>/consolidated.zip``, verified
        one chunk at a time, and only then are the shard files removed. Runs saved later go to
        new shard archives, so consolidation may be repeated to fold them in. Readers
        (:meth:`get_array_output`, parameter decoding) handle both forms transparently.
        Mixed shapes are stored in independently compressed chunks without global
        padding, targeting 16 MiB per chunk (larger entries get their own chunk).
        Existing NPZ/Zstandard archives remain readable and are migrated on
        consolidation, including when no new shards exist. A metadata pass is
        followed by a payload pass, opening one source at a time and buffering at
        most 32 MiB of shape chunks, plus source entries and metadata. Legacy NPZs
        spill to temporary disk above 8 MiB; nonstandard compressed/Fortran NPYs
        can still load one source array. Older hpcflow
        versions cannot read the indexed format.

        Parameters
        ----------
        names
            Output name(s) to consolidate (``outputs.`` prefix optional). ``None``
            consolidates every output with array archives. Masked-array mask archives
            (``<name>.__mask__``) are consolidated with their data.
        status
            Show a live status while consolidating.
        temp_dir
            Existing directory for source NPZ buffers that spill to disk. ``None``
            uses a unique subdirectory of ``parameters/array_outputs/.tmp/``.
            Each output's temporary subdirectory is removed on success or failure;
            the empty ``.tmp`` parent is retained for concurrent operations.
            The replacement archive remains
            beside its destination so the final rename stays atomic.

        Returns
        -------
        Mapping from output name to its consolidated archive path. Outputs that had
        nothing to consolidate (already consolidated) map to the existing path.

        Raises
        ------
        TypeError
            If the store is read-only (e.g. a zipped workflow), or shards of one output
            have different dtypes.
        ValueError
            If a named output has no archives, shards differ in dimensionality, or a
            a run/member pair appears more than once.
        """
        if not self._store._features.edit:
            raise TypeError(
                "Consolidating array outputs requires an editable workflow store; "
                "unzip the workflow first."
            )
        if temp_dir is not None:
            temp_dir = Path(temp_dir).expanduser().resolve(strict=True)
            if not temp_dir.is_dir():
                raise NotADirectoryError(
                    f"Temporary directory is not a directory: {temp_dir}"
                )
        if names is None:
            selected = self._list_array_output_names(include_internal=True)
        else:
            requested = [names] if isinstance(names, str) else list(names)
            selected = []
            for name in requested:
                name = name.removeprefix("outputs.")
                if (
                    not self._list_array_output_archive_paths(name)
                    and self._get_member_array_output_root(name) is None
                ):
                    raise ValueError(f"No array-output archives found for {name!r}.")
                selected.append(name)
                mask_name = f"{name}.{ARRAY_OUTPUT_MASK_SUFFIX}"
                if self._list_array_output_archive_paths(mask_name):
                    selected.append(mask_name)
            selected = list(dict.fromkeys(selected))

        results: dict[str, Path] = {}
        member_roots = self._list_member_array_output_roots()
        selected_member_roots = {
            root
            for root in member_roots
            if any(name == root or name.startswith(f"{root}.") for name in selected)
        }
        status_context: AbstractContextManager[Status] | AbstractContextManager[None] = (
            rich.console.Console().status("Consolidating array outputs...")
            if status
            else nullcontext()
        )
        with status_context as status_obj:
            for root in sorted(selected_member_roots):
                if status_obj is not None:
                    status_obj.update(f"Consolidating array output {root!r}...")
                path = self._consolidate_member_array_output(root)
                if path is not None:
                    results.update(
                        {
                            name: path
                            for name in selected
                            if name == root or name.startswith(f"{root}.")
                        }
                    )
            for name in selected:
                if status_obj is not None:
                    status_obj.update(f"Consolidating array output {name!r}...")
                path = self._consolidate_array_output(name, temp_dir=temp_dir)
                if path is not None:
                    results[name] = path
        return results

    def _consolidate_member_array_output(self, output_name: str) -> Path | None:
        """Consolidate per-run member bundles for one output parameter."""
        shards = self._list_member_array_output_shard_paths(output_name)
        destination = self._get_member_array_output_consolidated_path(output_name)
        existing = (
            destination if self._array_output_fs.exists(destination.as_posix()) else None
        )
        if not shards and existing is None:
            return None
        if not shards:
            return existing
        sources = ([existing] if existing is not None else []) + shards
        consolidate_member_array_output_archives(
            self._array_output_fs, sources, destination, output_name
        )
        for shard in shards:
            self._array_output_fs.rm(shard.as_posix())
        return destination

    def _consolidate_array_output(
        self, name: str, *, temp_dir: str | Path | None = None
    ) -> Path | None:
        """Consolidate one output; return the archive path, or None if no archives."""
        shard_paths = self._list_array_output_shard_paths(name)
        consolidated_path = self._get_array_output_consolidated_path(name)
        existing = self._existing_array_output_consolidated_path(name)
        if not shard_paths and (existing is None or existing == consolidated_path):
            return existing

        scratch_root = (
            Path(temp_dir)
            if temp_dir is not None
            else Path(self._store.path) / "parameters" / "array_outputs" / ".tmp"
        )
        if temp_dir is None:
            scratch_root.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(
            prefix="consolidate-", dir=str(scratch_root)
        ) as operation_temp_dir:
            # existing consolidated data first, then shards in path order:
            sources = ([existing] if existing is not None else []) + shard_paths
            plans: list[tuple[dict[str, np.ndarray], np.ndarray, np.dtype]] = []
            merged_dtype: np.dtype | None = None
            ndim = None
            # Pass one keeps only metadata, shapes and dtypes, never source payloads.
            for path in sources:
                with open_array_output_source(
                    self._array_output_fs, path, temp_dir=operation_temp_dir
                ) as source:
                    if ndim is not None and ndim != source.shapes.shape[1]:
                        raise ValueError(
                            f"Cannot consolidate array output {name!r}: archives have different dimensionality."
                        )
                    ndim = source.shapes.shape[1]
                    merged_dtype = (
                        source.dtype
                        if merged_dtype is None
                        else _resolve_array_output_dtype(
                            name, merged_dtype, source.dtype, action="consolidate"
                        )
                    )
                    plans.append(
                        (
                            normalize_metadata(source.metadata, name),
                            source.shapes.copy(),
                            source.dtype,
                        )
                    )
            assert merged_dtype is not None
            metadata = {
                key: np.concatenate([plan[0][key] for plan in plans])
                for key in plans[0][0]
                if key != "member_idx"
            }
            has_members = any("member_idx" in plan[0] for plan in plans)
            members = np.concatenate(
                [
                    plan[0].get(
                        "member_idx", np.full(len(plan[0]["run_ID"]), -1, dtype=np.int64)
                    )
                    for plan in plans
                ]
            )
            order = np.lexsort((members, metadata["run_ID"]))
            runs = metadata["run_ID"][order]
            sorted_members = members[order]
            duplicate = (runs[1:] == runs[:-1]) & (
                sorted_members[1:] == sorted_members[:-1]
            )
            if np.any(duplicate):
                raise ValueError(
                    f"Cannot consolidate array output {name!r}: run/member pairs appear more than once."
                )
            expected_count = len(order)
            destination_indices = np.empty(expected_count, dtype=np.int64)
            destination_indices[order] = np.arange(expected_count)
            metadata = {key: values[order] for key, values in metadata.items()}
            if has_members:
                metadata["member_idx"] = sorted_members
            shapes = np.concatenate([plan[1] for plan in plans], axis=0)[order]

            def entries() -> Generator[tuple[int, np.ndarray], None, None]:
                offset = 0
                for path, (saved_metadata, saved_shapes, saved_dtype) in zip(
                    sources, plans
                ):
                    with open_array_output_source(
                        self._array_output_fs, path, temp_dir=operation_temp_dir
                    ) as source:
                        current = normalize_metadata(source.metadata, name)
                        if (
                            current.keys() != saved_metadata.keys()
                            or source.dtype != saved_dtype
                            or not np.array_equal(source.shapes, saved_shapes)
                            or any(
                                not np.array_equal(current[key], value)
                                for key, value in saved_metadata.items()
                            )
                        ):
                            raise RuntimeError(
                                f"Array-output source {path} changed during consolidation."
                            )
                        for source_index in source.entry_order:
                            index = int(source_index)
                            yield int(destination_indices[offset + index]), source[index]
                    offset += len(saved_shapes)

            # Stream independently compressed chunks into an atomic replacement file.
            partial_path = consolidated_path.with_name(
                f"{consolidated_path.name}.{uuid4().hex}.partial"
            )
            try:
                with closing(entries()) as source_entries:
                    write_streamed_array_output(
                        partial_path, metadata, merged_dtype, shapes, source_entries
                    )
                # Verify the index and every chunk before replacing an existing archive.
                verified = self._read_array_output_archive(partial_path)
                if len(verified.run_ID) != expected_count:
                    raise RuntimeError(
                        f"Consolidated archive for {name!r} holds {len(verified.run_ID)} "
                        f"entries; expected {expected_count}. Shard archives were left intact."
                    )
                assert isinstance(verified.data, ChunkedArray)
                verified.data.verify()
                with partial_path.open("r+b") as destination:
                    os.fsync(destination.fileno())
                os.replace(partial_path, consolidated_path)
                if hasattr(os, "O_DIRECTORY"):
                    directory_fd = os.open(consolidated_path.parent, os.O_DIRECTORY)
                    try:
                        os.fsync(directory_fd)
                    finally:
                        os.close(directory_fd)
            finally:
                partial_path.unlink(missing_ok=True)

            if existing is not None and existing != consolidated_path:
                existing.unlink()
            output_root = self._get_array_output_root(name)
            for shard_path in shard_paths:
                shard_path.unlink()
                # remove shard directories (including submission groups) once empty:
                directory = shard_path.parent
                while directory != output_root and directory.is_relative_to(output_root):
                    try:
                        directory.rmdir()
                    except OSError:
                        break
                    directory = directory.parent
            return consolidated_path

    @staticmethod
    def _merge_array_output_archives(
        name: str,
        archives: Sequence[_ArrayOutputArchive],
        *,
        group_by_shape: bool = False,
    ) -> dict[str, np.ndarray]:
        """Merge archives into NPZ contents, sorted by run ID then member index.

        Shards use padding. Consolidation groups entries by their original shapes,
        trimming any padding inherited from older archives.
        """
        # widen fixed-width strings across archives; reject other dtype mismatches:
        merged_dtype = archives[0].data.dtype
        for archive in archives[1:]:
            merged_dtype = _resolve_array_output_dtype(
                name, merged_dtype, archive.data.dtype, action="consolidate"
            )
        ndims = {archive.data.ndim for archive in archives}
        if len(ndims) > 1:
            raise ValueError(
                f"Cannot consolidate array output {name!r}: archives have different "
                f"dimensionality: {sorted(ndim - 1 for ndim in ndims)}."
            )
        ndim = archives[0].data.ndim - 1
        total = sum(len(archive.run_ID) for archive in archives)

        shapes = np.concatenate(
            [
                (
                    archive.shape
                    if archive.shape is not None
                    else np.broadcast_to(
                        np.asarray(
                            cast("np.ndarray | ChunkedArray", archive.data).shape[1:],
                            dtype=np.int32,
                        ),
                        (len(archive.run_ID), ndim),
                    )
                )
                for archive in archives
            ],
            axis=0,
        ).astype(np.int32)
        metadata_names = [
            field.name
            for field in fields(_ArrayOutputArchive)
            if field.name not in {"data", "shape", "member_idx"}
        ]
        metadata = {
            key: np.concatenate([getattr(archive, key) for archive in archives])
            for key in metadata_names
        }
        # IDs and indices are nonnegative; normalize legacy signed metadata here
        # so both shard writes and consolidation use the full uint32 range.
        for key, values in metadata.items():
            if values.dtype.kind not in "iu":
                raise TypeError(
                    f"Array output {name!r} metadata {key!r} must be integers."
                )
            if values.size and (
                int(values.min()) < 0 or int(values.max()) > np.iinfo(np.uint32).max
            ):
                raise OverflowError(
                    f"Array output {name!r} metadata {key!r} is outside the uint32 "
                    "range [0, 4294967295]."
                )
            metadata[key] = values.astype(np.uint32, copy=False)
        run_IDs = metadata["run_ID"]
        has_members = any(archive.member_idx is not None for archive in archives)
        member_indices = np.concatenate(
            [
                (
                    archive.member_idx
                    if archive.member_idx is not None
                    else np.full(len(archive.run_ID), -1, dtype=np.int64)
                )
                for archive in archives
            ]
        )
        keys = np.column_stack((run_IDs, member_indices))
        unique_IDs, counts = np.unique(keys, axis=0, return_counts=True)
        if np.any(counts > 1):
            duplicates = unique_IDs[counts > 1]
            if not has_members:
                raise ValueError(
                    f"Cannot consolidate array output {name!r}: run IDs appear more than "
                    f"once: {duplicates[:, 0].tolist()}."
                )
            raise ValueError(
                f"Cannot consolidate array output {name!r}: run IDs appear more than "
                f"once for the same member: {duplicates.tolist()}."
            )
        order = np.lexsort((member_indices, run_IDs))
        merged: dict[str, np.ndarray] = {
            key: values[order] for key, values in metadata.items()
        }
        shapes = shapes[order]
        entries = [
            (archive, index)
            for archive in archives
            for index in range(len(archive.run_ID))
        ]
        if group_by_shape and not np.all(shapes == shapes[0]):
            group_shapes, group_indices, group_counts = np.unique(
                shapes, axis=0, return_inverse=True, return_counts=True
            )
            groups = [
                np.empty((int(count), *(int(dim) for dim in shape)), dtype=merged_dtype)
                for shape, count in zip(group_shapes, group_counts)
            ]
            row_indices = np.empty(total, dtype=np.int64)
            next_rows = np.zeros(len(groups), dtype=np.int64)
            for dest_idx, source_idx in enumerate(order):
                group = int(group_indices[dest_idx])
                row = int(next_rows[group])
                archive, index = entries[source_idx]
                slices = tuple(slice(0, int(dim)) for dim in shapes[dest_idx])
                groups[group][row] = archive.data[index][slices]
                row_indices[dest_idx] = row
                next_rows[group] += 1
            merged.update({f"data_{index}": data for index, data in enumerate(groups)})
            merged["group_idx"] = group_indices.astype(np.int64)
            merged["row_idx"] = row_indices
        else:
            max_shape = tuple(int(dim) for dim in shapes.max(axis=0))
            data = np.zeros((total, *max_shape), dtype=merged_dtype)
            for dest_idx, source_idx in enumerate(order):
                archive, index = entries[source_idx]
                shape = shapes[dest_idx]
                slices = tuple(slice(0, int(dim)) for dim in shape)
                data_index: tuple[int | slice, ...] = (dest_idx, *slices)
                data[data_index] = archive.data[index][slices]
            merged["data"] = data
        if not np.all(shapes == shapes[0]):
            merged["shape"] = shapes
        if has_members:
            merged["member_idx"] = member_indices[order]
        return merged

    @TimeIt.decorator
    def _read_array_output_archive(self, path: Path) -> _ArrayOutputArchive:
        """Decompress, load, and validate an array-output NPZ archive."""
        if not path.name.endswith(".npz.zst"):
            data, arrays, shapes = read_chunked_array_output(
                self._array_output_fs, path.as_posix()
            )
            return _ArrayOutputArchive(data=data, shape=shapes, **arrays)
        compressed = self._store.get_binary_file(path)
        with _ArrayOutputBuffer(max_size=8 * 1024**2) as buffer:
            zstd.ZstdDecompressor().copy_stream(BytesIO(compressed), buffer)
            del compressed
            buffer.seek(0)
            with np.load(buffer, allow_pickle=False) as archive:
                return self._load_array_output_npz(path, archive)

    @staticmethod
    def _load_array_output_npz(path: Path, archive: Any) -> _ArrayOutputArchive:
        """Read either legacy padded data or shape groups from an open NPZ."""
        required_names = [
            field.name
            for field in fields(_ArrayOutputArchive)
            if field.name not in {"data", "shape", "member_idx"}
        ]
        if not all(name in archive.files for name in required_names):
            raise ValueError(f"Array-output archive {path} has an unsupported format.")

        arrays = {name: archive[name] for name in required_names}
        run_ids = arrays["run_ID"]
        if run_ids.ndim != 1:
            raise ValueError(
                f"Array-output archive {path} has invalid data or run_ID dimensions."
            )
        shapes = archive["shape"] if "shape" in archive.files else None
        members = archive["member_idx"] if "member_idx" in archive.files else None
        data: np.ndarray | _ShapeGroupedArray
        if "data" in archive.files:
            data = archive["data"]
        else:
            group_names = [name for name in archive.files if name.startswith("data_")]
            if (
                not group_names
                or set(group_names) != {f"data_{i}" for i in range(len(group_names))}
                or "group_idx" not in archive.files
                or "row_idx" not in archive.files
                or shapes is None
            ):
                raise ValueError(f"Array-output archive {path} has invalid shape groups.")
            groups = tuple(archive[f"data_{i}"] for i in range(len(group_names)))
            group_idx, row_idx = archive["group_idx"], archive["row_idx"]
            if (
                group_idx.shape != run_ids.shape
                or row_idx.shape != run_ids.shape
                or group_idx.dtype.kind not in "iu"
                or row_idx.dtype.kind not in "iu"
                or np.any(group_idx < 0)
                or np.any(group_idx >= len(groups))
                or any(group.ndim < 1 for group in groups)
                or len({group.ndim for group in groups}) != 1
                or len({group.dtype for group in groups}) != 1
                or shapes.shape != (len(run_ids), groups[0].ndim - 1)
            ):
                raise ValueError(f"Array-output archive {path} has invalid shape groups.")
            for index, group in enumerate(groups):
                rows = row_idx[group_idx == index]
                if (
                    len(rows) != len(group)
                    or not np.array_equal(np.sort(rows), np.arange(len(group)))
                    or np.any(shapes[group_idx == index] != group.shape[1:])
                ):
                    raise ValueError(
                        f"Array-output archive {path} has invalid shape groups."
                    )
            data = _ShapeGroupedArray(groups, group_idx, row_idx)
        if data.ndim < 1 or run_ids.ndim != 1:
            raise ValueError(
                f"Array-output archive {path} has invalid data or run_ID dimensions."
            )
        if len(data) != len(run_ids):
            raise ValueError(
                f"Array-output archive {path} has mismatched data and run_ID lengths."
            )
        for name, metadata in arrays.items():
            if name != "data" and (metadata.ndim != 1 or len(metadata) != len(data)):
                raise ValueError(
                    f"Array-output archive {path} has invalid {name} metadata."
                )
        if shapes is not None and (
            shapes.shape != (len(data), data.ndim - 1)
            or np.any(shapes < 0)
            or (isinstance(data, np.ndarray) and np.any(shapes > data.shape[1:]))
        ):
            raise ValueError(f"Array-output archive {path} has invalid shape metadata.")
        if members is not None and (
            members.shape != (len(data),)
            or members.dtype.kind not in "iu"
            or np.any(members < -1)
        ):
            raise ValueError(
                f"Array-output archive {path} has invalid member_idx metadata."
            )
        return _ArrayOutputArchive(data=data, **arrays, shape=shapes, member_idx=members)

    def show_runs(
        self,
        state: EARStatus | str | None = None,
        *,
        task_idx: IndexFilter = None,
        task_id: IndexFilter = None,
        task_name: str | Sequence[str] | None = None,
        element_idx: IndexFilter = None,
        iteration_idx: IndexFilter = None,
        action_idx: IndexFilter = None,
        run_id: IndexFilter = None,
        run_idx: IndexFilter = None,
        columns: str | Sequence[str] | None = None,
    ) -> None:
        """Print individual action runs, optionally filtered by engine state.

        Parameters
        ----------
        state : EARStatus or str, optional
            An engine state or its case-insensitive name, such as ``error``.
            Omit to show all runs. Invalid names raise ValueError.
        task_idx, task_id, element_idx, iteration_idx, action_idx, run_id, run_idx
            Optional non-negative index/ID selections: an integer, integer sequence,
            or comma-separated indices and inclusive ranges such as ``0,2-5``.
            Combine coordinates with AND. Task indices are positions in workflow
            order; task IDs are stable insertion IDs. Run IDs are global, while
            run indices identify per-action attempts. Other indices are zero-based.
        task_name
            Exact task unique name(s), comma-separated or a sequence.
        columns
            Ordered column identifiers, comma-separated or a sequence. ``all``
            selects every column. Optional fields include host, start, end, duration,
            and array_idx (zero-based scheduler array item; absent for serial jobs).
            end_size and end_size_bytes sum regular-file sizes in snapshot_end,
            using readable units or exact bytes without scanning the run directory.
            Datetimes use show_timezone. Running durations use the current time.

        Notes
        -----
        Include all attempts across iterations and submissions, so failed runs
        remain inspectable after successful retries. Display run IDs, task and
        element coordinates, action short names, attempt/submission/jobscript indices,
        states, and exit codes.
        Read workflow data without querying schedulers or updating monitoring files.
        """
        from ..monitoring.runs import show_runs

        show_runs(
            self,
            state,
            task_idx=task_idx,
            task_id=task_id,
            task_name=task_name,
            element_idx=element_idx,
            iteration_idx=iteration_idx,
            action_idx=action_idx,
            run_id=run_id,
            run_idx=run_idx,
            columns=columns,
        )

    def show_environment_versions(
        self,
        *,
        submission_idx: int | None = None,
        jobscript_idx: int | None = None,
        environment: str | None = None,
        run_id: int | None = None,
        distributions: bool = False,
        packages: str | Sequence[str] | None = None,
        check_provisioning: bool = False,
        as_json: bool = False,
    ) -> None:
        """Print runtime Python environment inventories recorded for submissions.

        Inventories exist only for submissions created with
        ``record_env_versions=True``. By default, print one row per
        jobscript observation of an environment. Set ``distributions=True``, or give
        ``packages`` (comma-separated names or shell-style patterns), to list the
        distributions in each distinct selected inventory with their installation
        source. ``run_id`` selects the observation of that run's environment by its
        jobscript and cannot be combined with the other selectors. ``as_json``
        prints the selected observations and inventories as JSON. Set
        ``check_provisioning`` to compare packages with saved provisioning locks and
        source records.
        """
        from ..monitoring.environment_versions import show_environment_versions

        show_environment_versions(
            self,
            submission_idx=submission_idx,
            jobscript_idx=jobscript_idx,
            environment=environment,
            run_id=run_id,
            distributions=distributions,
            packages=packages,
            check_provisioning=check_provisioning,
            as_json=as_json,
        )

    def show_all_EAR_statuses(self) -> None:
        """
        Print a description of the status of every element action run in
        the workflow.
        """
        print(
            f"{'task':8s} {'element':8s} {'iteration':8s} {'action':8s} "
            f"{'run':8s} {'sub.':8s} {'exitcode':8s} {'success':8s} {'skip':8s}"
        )
        for task in self.tasks:
            for element in task.elements[:]:
                for iter_idx, iteration in enumerate(element.iterations):
                    for act_idx, action_runs in iteration.actions.items():
                        for run_idx, EAR in enumerate(action_runs.runs):
                            suc = EAR.success if EAR.success is not None else "-"
                            if EAR.exit_code is not None:
                                exc = f"{EAR.exit_code:^8d}"
                            else:
                                exc = f"{'-':^8}"
                            print(
                                f"{task.insert_ID:^8d} {element.index:^8d} "
                                f"{iter_idx:^8d} {act_idx:^8d} {run_idx:^8d} "
                                f"{EAR.status.name.lower():^8s}"
                                f"{exc}"
                                f"{suc:^8}"
                                f"{EAR.skip:^8}"
                            )

    def _resolve_input_source_task_reference(
        self, input_source: InputSource, new_task_name: str
    ) -> None:
        """Normalise the input source task reference to an integer task insert ID, and
        convert a source to a local type, if required."""

        # TODO: test thoroughly!

        if isinstance(input_source.task_ref, str):
            if input_source.task_ref == new_task_name:
                if input_source.task_source_type is self._app.TaskSourceType.OUTPUT:
                    raise InvalidInputSourceTaskReference(input_source)
                warn(
                    f"Changing input source {input_source.to_string()!r} to a local "
                    f"type, since the input source task reference refers to its own "
                    f"task."
                )
                # TODO: add an InputSource source_type setter to reset
                # task_ref/source_type?
                input_source.source_type = self._app.InputSourceType.LOCAL
                input_source.task_ref = None
                input_source.task_source_type = None
            else:
                try:
                    uniq_names_cur = self.get_task_unique_names(map_to_insert_ID=True)
                    input_source.task_ref = uniq_names_cur[input_source.task_ref]
                except KeyError:
                    raise InvalidInputSourceTaskReference(
                        input_source, task_ref=input_source.task_ref
                    )

    @TimeIt.decorator
    def get_all_submission_run_IDs(self) -> Iterable[int]:
        """
        Get the run IDs of all submissions.
        """
        self._app.persistence_logger.debug("Workflow.get_all_submission_run_IDs")
        for sub in self.submissions:
            yield from sub.all_EAR_IDs

    def rechunk_runs(
        self,
        chunk_size: int | tuple[int, ...] | None = None,
        backup: bool = True,
        status: bool = True,
    ):
        """
        Reorganise the stored data chunks for EARs to be more efficient.
        """
        self._store.rechunk_runs(chunk_size=chunk_size, backup=backup, status=status)

    def rechunk_parameter_base(
        self,
        chunk_size: int | tuple[int, ...] | None = None,
        backup: bool = True,
        status: bool = True,
    ):
        """
        Reorganise the stored data chunks for parameters to be more efficient.
        """
        self._store.rechunk_parameter_base(
            chunk_size=chunk_size, backup=backup, status=status
        )

    def rechunk(
        self,
        chunk_size: int | tuple[int, ...] | None = None,
        backup: bool = True,
        status: bool = True,
    ):
        """
        Rechunk metadata/runs and parameters/base arrays, making them more efficient.
        """
        self.rechunk_runs(chunk_size=chunk_size, backup=backup, status=status)
        self.rechunk_parameter_base(chunk_size=chunk_size, backup=backup, status=status)

    @TimeIt.decorator
    def get_run_directories(
        self,
        run_ids: list[int] | None = None,
        dir_indices_arr: np.ndarray | None = None,
    ) -> list[Path | None]:
        """Resolve working directories using each run's ``scratch`` resource.

        No directories are created. If ``dir_indices_arr`` is supplied, its rows must
        correspond to ``run_ids`` (or the first runs, if ``run_ids`` is omitted).
        """

        @TimeIt.decorator
        def _get_depth_dirs(
            item_idx: int,
            max_per_dir: int,
            max_depth: int | np.unsignedinteger,
            depth_idx_cache: dict[tuple[int, int], NDArray],
            prefix: str,
        ) -> list[str]:
            dirs = []
            max_avail_items = max_per_dir ** int(max_depth)
            for depth_i in range(1, max_depth):
                tot_items_per_level = int(max_avail_items / max_per_dir**depth_i)
                key = (max_avail_items, tot_items_per_level)
                if (depth_idx := depth_idx_cache.get(key)) is None:
                    depth_idx = np.repeat(
                        np.arange(max_avail_items / tot_items_per_level, dtype=int),
                        tot_items_per_level,
                    )
                    depth_idx_cache[key] = depth_idx
                idx_i = cast("NDArray", depth_idx)[item_idx]
                start_idx = idx_i * tot_items_per_level
                end_idx = start_idx + tot_items_per_level - 1
                dirs.append(f"{prefix}_{start_idx}-{end_idx}")
            return dirs

        if dir_indices_arr is None:  # TODO: document behaviour!
            dir_indices_arr = self._store.get_dirs_array()
            if run_ids is not None:
                dir_indices_arr = dir_indices_arr[run_ids]

        # TODO: make these configurable so easier to test!
        MAX_ELEMS_PER_DIR = 1000  # TODO: configurable (add `workflow_defaults` to Config)
        MAX_ITERS_PER_DIR = 1000

        runs = self.get_EARs_from_IDs(
            run_ids if run_ids is not None else range(len(dir_indices_arr))
        )
        if len(runs) != len(dir_indices_arr):
            raise ValueError("Directory indices must have one row per run ID.")

        # a fill value means no sub directory should be created
        T_FILL, E_FILL, I_FILL, A_FILL, R_FILL, _, _ = RUN_DIR_ARR_FILL

        depth_idx_cache: dict[tuple[int, int], NDArray] = (
            {}
        )  # keys are (max_avail, tot_elems_per_dir_level)

        # format run directories:
        dirs = []
        for run, dir_data in zip(runs, dir_indices_arr):

            # TODO: retrieve task,element,iteration,action,run dir formats from
            # (t_iID, act_idx) combo (cached)?

            t_iID, e_idx, i_idx, _, r_idx, e_depth, i_depth = dir_data
            path_args = []

            if t_iID != T_FILL:
                path_args.append(f"t_{t_iID}")

            if e_idx != E_FILL:
                if e_depth > 1:
                    path_args.extend(
                        _get_depth_dirs(
                            item_idx=e_idx,
                            max_per_dir=MAX_ELEMS_PER_DIR,
                            max_depth=e_depth,
                            depth_idx_cache=depth_idx_cache,
                            prefix="e",
                        )
                    )
                path_args.append(f"e_{e_idx}")

            if i_idx != I_FILL:
                if i_depth > 1:
                    path_args.extend(
                        _get_depth_dirs(
                            item_idx=i_idx,
                            max_per_dir=MAX_ITERS_PER_DIR,
                            max_depth=i_depth,
                            depth_idx_cache=depth_idx_cache,
                            prefix="i",
                        )
                    )
                path_args.append(f"i_{i_idx}")

            if r_idx != R_FILL:
                path_args.append(f"r_{r_idx}")

            if path_args or e_depth == 1:
                exec_path = self._get_run_execution_path(run)
                run_dir = exec_path.joinpath(*path_args)
            else:
                run_dir = None

            dirs.append(run_dir)

        return dirs

    @TimeIt.decorator
    def get_scheduler_job_IDs(self) -> tuple[str, ...]:
        """Return jobscript scheduler job IDs from all submissions of this workflow."""
        return tuple(
            IDs_j for sub_i in self.submissions for IDs_j in sub_i.get_scheduler_job_IDs()
        )

    @TimeIt.decorator
    def get_process_IDs(self) -> tuple[int, ...]:
        """Return jobscript process IDs from all submissions of this workflow."""
        return tuple(
            IDs_j for sub_i in self.submissions for IDs_j in sub_i.get_process_IDs()
        )

    @TimeIt.decorator
    def list_jobscripts(
        self,
        sub_idx: int = 0,
        max_js: int | None = None,
        jobscripts: list[int] | None = None,
        width: int | None = None,
    ) -> None:
        """Print a table listing jobscripts and associated information from the specified
        submission.

        Parameters
        ----------
        sub_idx
            The submission index whose jobscripts are to be displayed.
        max_js
            Maximum jobscript index to display. This cannot be specified with `jobscripts`.
        jobscripts
            A list of jobscripts to display. This cannot be specified with `max_js`.
        width
            Width in characters of the printed table.
        """

        with self._store.cached_load():

            if max_js is not None and jobscripts is not None:
                raise ValueError("Do not specify both `max_js` and `jobscripts`.")

            loop_names = [i.name for i in self.loops][::-1]
            loop_names_panel: rich.panel.Panel | str = ""
            if loop_names:
                loop_names_panel = rich.panel.Panel(
                    "\n".join(f"{idx}: {i}" for idx, i in enumerate(loop_names)),
                    title="[b]Loops[/b]",
                    title_align="left",
                    box=rich.box.SIMPLE,
                )

            table = rich.table.Table(width=width)

            table.add_column("Jobscript", justify="right", style="cyan", no_wrap=True)
            table.add_column("Acts, Elms", justify="right", style="green")
            table.add_column("Deps.", style="orange3")
            table.add_column("Tasks", overflow="fold")
            table.add_column("Loops")

            sub_js = self.submissions[sub_idx].jobscripts
            max_js = max_js if max_js is not None else len(sub_js)
            for js in sub_js:
                if jobscripts is not None and js.index not in jobscripts:
                    continue
                if js.index > max_js:
                    break
                for blk in js.blocks:
                    blk_task_actions = blk.task_actions
                    num_actions = blk_task_actions.shape[0]

                    if blk.index == 0:
                        c1 = f"{js.index} - {blk.index}"
                    else:
                        c1 = f"{blk.index}"
                    c3 = f"{num_actions}, {blk.num_elements}"

                    deps = "; ".join(f"{int(i[0]),int(i[1])}" for i in blk.dependencies)

                    for blk_t_idx, t_iID in enumerate(blk.task_insert_IDs):
                        loop_idx = [
                            blk.task_loop_idx[blk_t_idx].get(loop_name_i, "-")
                            for loop_name_i in loop_names
                        ]
                        c2 = self.tasks.get(insert_ID=t_iID).unique_name

                        if blk_t_idx > 0:
                            c1 = ""
                            c3 = ""
                            deps = ""

                        table.add_row(
                            c1, c3, deps, c2, (" | ".join(f"{i}" for i in loop_idx))
                        )

                table.add_section()

        group = rich.console.Group(
            rich.text.Text(f"Workflow: {self.name}"),
            rich.text.Text(f"Submission: {sub_idx}" + ("\n" if loop_names_panel else "")),
            loop_names_panel,
            table,
        )
        rich_print(group)

    def list_task_jobscripts(
        self,
        sub_idx: int = 0,
        task_names: list[str] | None = None,
        max_js: int | None = None,
        width: int | None = None,
    ):
        """Print a table listing the jobscripts associated with the specified (or all)
        tasks for the specified submission.

        Parameters
        ----------
        sub_idx
            The submission index whose jobscripts are to be displayed.
        task_names
            List of sub-strings to match to task names. Only matching task names will be
            included.
        max_js
            Maximum jobscript index to display.
        width
            Width in characters of the printed table.
        """

        with self._store.cached_load():
            loop_names = [i.name for i in self.loops][::-1]
            loop_names_panel: rich.panel.Panel | str = ""
            if loop_names:
                loop_names_panel = rich.panel.Panel(
                    "\n".join(f"{idx}: {i}" for idx, i in enumerate(loop_names)),
                    title="[b]Loops[/b]",
                    title_align="left",
                    box=rich.box.SIMPLE,
                )

            sub_js = self.submissions[sub_idx].jobscripts
            all_task_names = {i.insert_ID: i.unique_name for i in self.tasks}

            # filter task names by those matching the specified names
            matched = all_task_names
            if task_names:
                matched = {
                    k: v
                    for k, v in all_task_names.items()
                    if any(i in v for i in task_names)
                }

            task_jobscripts = defaultdict(list)
            for js in sub_js:
                if max_js is not None and js.index > max_js:
                    break
                for blk in js.blocks:
                    for blk_t_idx, i in enumerate(blk.task_insert_IDs):
                        if i in matched:
                            loop_idx = [
                                blk.task_loop_idx[blk_t_idx].get(loop_name_i, "-")
                                for loop_name_i in loop_names
                            ]
                            task_jobscripts[i].append((js.index, blk.index, loop_idx))

            table = rich.table.Table(width=width)
            table.add_column("Task")
            table.add_column("Jobscripts", style="cyan", no_wrap=True)
            table.add_column("Loops")
            for insert_ID_i, jobscripts_i in task_jobscripts.items():
                for idx, js_j in enumerate(jobscripts_i):
                    js_idx, blk_idx, loop_idx = js_j
                    table.add_row(
                        matched[insert_ID_i] if idx == 0 else "",
                        f"({js_idx}, {blk_idx})",
                        (" | ".join(f"{i}" for i in loop_idx)),
                    )
                table.add_section()

        group = rich.console.Group(
            rich.text.Text(f"Workflow: {self.name}"),
            rich.text.Text(f"Submission: {sub_idx}" + ("\n" if loop_names_panel else "")),
            loop_names_panel,
            table,
        )
        rich_print(group)

    def get_text_file(self, path: str | Path) -> str:
        """Retrieve the contents of a text file stored within the workflow."""
        return self._store.get_text_file(path)


@dataclass
class WorkflowBlueprint:
    """Pre-built workflow templates that are simpler to parameterise.
    (For example, fitting workflows.)"""

    #: The template inside this blueprint.
    workflow_template: WorkflowTemplate
