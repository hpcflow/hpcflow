"""Inspect runtime Python environment inventories recorded for submissions."""

from __future__ import annotations

from dataclasses import dataclass
from fnmatch import fnmatchcase
import json
import re
from typing import TYPE_CHECKING, Any

from rich import box
from rich.console import Console
from rich.markup import escape
from rich.table import Table

from hpcflow.sdk.submission.environment_versions import environment_identity

if TYPE_CHECKING:
    from collections.abc import Sequence

    from hpcflow.sdk.core.workflow import Workflow

_MISSING = "\u2014"


@dataclass(frozen=True)
class EnvironmentVersionObservation:
    """One jobscript's observation of one environment, with its inventory if captured."""

    submission: int
    jobscript: int
    array: bool
    name: str
    specifiers: dict[str, Any]
    status: str
    captured_at: str | None
    fingerprint: str | None
    error: str | None
    inventory: dict[str, Any] | None

    @property
    def label(self) -> str:
        if not self.specifiers:
            return self.name
        details = ", ".join(f"{key}={value}" for key, value in self.specifiers.items())
        return f"{self.name} ({details})"


def _canonical(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).casefold()


def _package_patterns(packages: str | Sequence[str] | None) -> list[str] | None:
    if packages is None:
        return None
    items = packages.split(",") if isinstance(packages, str) else list(packages)
    patterns = [_canonical(item.strip()) for item in items if item.strip()]
    if not patterns:
        raise ValueError("Provide at least one package name or pattern.")
    return patterns


def _filter_distributions(
    distributions: list[dict[str, Any]], patterns: list[str] | None
) -> list[dict[str, Any]]:
    if patterns is None:
        return distributions
    return [
        item
        for item in distributions
        if any(fnmatchcase(_canonical(item["name"]), pattern) for pattern in patterns)
    ]


def describe_source(provenance: dict[str, Any] | None) -> str:
    """Summarise a distribution's installation origin for display."""
    if not provenance:
        return _MISSING
    kind = provenance.get("type")
    commit = provenance.get("commit_id")
    revision = commit[:12] if commit else "unknown commit"
    if kind == "git":
        return f"git {revision}"
    if kind == "editable":
        dirty = provenance.get("dirty")
        state = (
            ", dirty"
            if dirty is True
            else "" if dirty is False else ", dirty state unknown"
        )
        return f"editable ({revision}{state})"
    return f"unknown ({provenance.get('reason', 'unrecognised metadata')})"


def _run_selection(workflow: Workflow, run_id: int) -> tuple[int, int, str]:
    try:
        run = workflow.get_EARs_from_IDs(run_id)
    except (IndexError, KeyError):
        raise ValueError(f"No run with ID {run_id}.") from None
    if run.submission_idx is None:
        raise ValueError(f"Run {run_id} has not been submitted.")
    submission = workflow.submissions[run.submission_idx]
    for jobscript in submission.jobscripts:
        if run_id in jobscript.all_EAR_IDs:
            break
    else:
        raise ValueError(f"Run {run_id} is not in a jobscript of its submission.")
    environment = submission.environments.get(**run.env_spec)
    return submission.index, jobscript.index, environment_identity(environment)


def collect_environment_versions(
    workflow: Workflow,
    *,
    submission_idx: int | None = None,
    jobscript_idx: int | None = None,
    environment: str | None = None,
    run_id: int | None = None,
) -> list[EnvironmentVersionObservation]:
    """Select recorded observations, joined with their deduplicated inventories.

    A run selects the observation of its environment by the jobscript that ran it;
    it cannot be combined with other selectors. Environment names match equivalent
    spellings, such as with or without the application's environment-name suffix.
    """
    identity = None
    if run_id is not None:
        if any(item is not None for item in (submission_idx, jobscript_idx, environment)):
            raise ValueError(
                "A run ID cannot be combined with submission, jobscript or "
                "environment selection."
            )
        submission_idx, jobscript_idx, identity = _run_selection(workflow, run_id)
    if submission_idx is not None and not 0 <= submission_idx < len(workflow.submissions):
        raise ValueError(f"No submission with index {submission_idx}.")
    app = workflow._app
    wanted_name = app.canonical_environment_name(environment) if environment else None
    submissions = (
        [workflow.submissions[submission_idx]]
        if submission_idx is not None
        else workflow.submissions
    )
    selected: list[EnvironmentVersionObservation] = []
    for submission in submissions:
        if not submission.record_environment_versions:
            continue
        data = submission.environment_versions
        for js_idx, observations in sorted(data["jobscripts"].items()):
            if jobscript_idx is not None and js_idx != jobscript_idx:
                continue
            for key, item in observations.items():
                if identity is not None and key != identity:
                    continue
                if (
                    wanted_name is not None
                    and app.canonical_environment_name(item["name"]) != wanted_name
                ):
                    continue
                fingerprint = item.get("fingerprint")
                selected.append(
                    EnvironmentVersionObservation(
                        submission=submission.index,
                        jobscript=js_idx,
                        array=submission.jobscripts[js_idx].is_array,
                        name=item["name"],
                        specifiers=dict(item.get("specifiers") or {}),
                        status=item.get("status", "unknown"),
                        captured_at=item.get("captured_at"),
                        fingerprint=fingerprint,
                        error=item.get("error"),
                        inventory=data["records"].get(fingerprint),
                    )
                )
    return selected


def environment_versions_data(
    observations: Sequence[EnvironmentVersionObservation],
    packages: str | Sequence[str] | None = None,
) -> dict[str, Any]:
    """JSON-compatible observations plus each distinct (optionally filtered) inventory."""
    patterns = _package_patterns(packages)
    records: dict[str, Any] = {}
    for item in observations:
        if item.fingerprint and item.inventory and item.fingerprint not in records:
            records[item.fingerprint] = {
                **item.inventory,
                "distributions": _filter_distributions(
                    item.inventory["distributions"], patterns
                ),
            }
    return {
        "observations": [
            {
                "submission": item.submission,
                "jobscript": item.jobscript,
                "array": item.array,
                "name": item.name,
                "specifiers": item.specifiers,
                "status": item.status,
                "captured_at": item.captured_at,
                "fingerprint": item.fingerprint,
                "error": item.error,
            }
            for item in observations
        ],
        "records": records,
    }


def _summary_table(observations: Sequence[EnvironmentVersionObservation]) -> Table:
    table = Table(box=box.SQUARE)
    for title in (
        "Sub",
        "JS",
        "Environment",
        "Status",
        "Python",
        "App",
        "Dists",
        "Inventory",
        "Note",
    ):
        table.add_column(title)
    for item in observations:
        inventory = item.inventory or {}
        note = ""
        if item.error:
            note = item.error.strip().splitlines()[-1] if item.error.strip() else ""
        elif item.array:
            note = "sampled from array task 1"
        table.add_row(
            str(item.submission),
            str(item.jobscript),
            escape(item.label),
            item.status,
            escape(inventory.get("python_version") or _MISSING),
            escape(inventory.get("application_version") or _MISSING),
            str(len(inventory["distributions"])) if inventory else _MISSING,
            item.fingerprint[:12] if item.fingerprint else _MISSING,
            escape(note),
        )
    return table


def _print_distributions(
    console: Console,
    observations: Sequence[EnvironmentVersionObservation],
    patterns: list[str] | None,
) -> None:
    groups: dict[str, list[EnvironmentVersionObservation]] = {}
    for item in observations:
        if item.fingerprint and item.inventory:
            groups.setdefault(item.fingerprint, []).append(item)
        else:
            console.print(
                f"[bold]{escape(item.label)}[/bold]: submission {item.submission}, "
                f"jobscript {item.jobscript} - {item.status}"
                + (f": {escape(item.error)}" if item.error else "")
            )
    for fingerprint, items in groups.items():
        inventory = items[0].inventory
        assert inventory is not None
        users = ", ".join(
            f"{escape(item.label)} (submission {item.submission}, jobscript "
            f"{item.jobscript}{', array task 1' if item.array else ''})"
            for item in items
        )
        console.print()
        console.print(f"[bold]Inventory {fingerprint[:12]}[/bold]: {users}")
        console.print(
            f"Python {escape(inventory.get('python_version') or _MISSING)} at "
            f"{escape(inventory.get('python_executable') or _MISSING)}"
        )
        distributions = _filter_distributions(inventory["distributions"], patterns)
        if not distributions:
            console.print("No distributions match the requested packages.")
            continue
        table = Table(box=box.SQUARE)
        for title in ("Name", "Version", "Source"):
            table.add_column(title)
        for distribution in distributions:
            table.add_row(
                escape(distribution["name"]),
                escape(distribution["version"]),
                escape(describe_source(distribution.get("provenance"))),
            )
        console.print(table)


def show_environment_versions(
    workflow: Workflow,
    console: Console | None = None,
    *,
    submission_idx: int | None = None,
    jobscript_idx: int | None = None,
    environment: str | None = None,
    run_id: int | None = None,
    distributions: bool = False,
    packages: str | Sequence[str] | None = None,
    as_json: bool = False,
) -> None:
    """Print recorded runtime environment observations or their distributions.

    By default, show one summary row per jobscript observation. With
    ``distributions`` or ``packages``, list the distributions of each distinct
    selected inventory with their installation source. ``packages`` takes
    comma-separated, case-insensitive names or shell-style patterns.
    """
    console = console or Console()
    patterns = _package_patterns(packages)
    observations = collect_environment_versions(
        workflow,
        submission_idx=submission_idx,
        jobscript_idx=jobscript_idx,
        environment=environment,
        run_id=run_id,
    )
    if as_json:
        console.print(
            json.dumps(environment_versions_data(observations, packages), indent=2),
            markup=False,
            highlight=False,
            soft_wrap=True,
        )
        return
    if not observations:
        if not any(sub.record_environment_versions for sub in workflow.submissions):
            console.print(
                "No runtime environment versions were recorded. Submit with "
                "--record-environment-versions to capture them."
            )
        elif run_id is not None:
            console.print(
                f"No runtime inventory was recorded for the environment of run {run_id}."
            )
        else:
            console.print("No recorded environment versions match the selection.")
        return
    if distributions or patterns is not None:
        _print_distributions(console, observations, patterns)
    else:
        console.print(_summary_table(observations))
