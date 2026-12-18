"""Inspect runtime Python environment inventories recorded for submissions."""

from __future__ import annotations

from dataclasses import dataclass
from fnmatch import fnmatchcase
from hashlib import sha256
import json
import re
from typing import TYPE_CHECKING, AbstractSet, Any

from rich import box
from rich.console import Console
from rich.markup import escape
from rich.table import Table

from hpcflow.sdk.submission.environment_versions import environment_identity
from packaging.markers import Marker, default_environment
from packaging.requirements import Requirement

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
    provisioning: dict[str, Any] | None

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
                environment_definition = submission.environments.get(
                    name=item["name"], **dict(item.get("specifiers") or {})
                )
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
                        provisioning=(
                            dict(environment_definition.provisioning)
                            if environment_definition.provisioning
                            else None
                        ),
                    )
                )
    return selected


def _lock_requirements(
    lock: str, inventory: dict[str, Any]
) -> tuple[dict[str, Requirement], bool]:
    environment: dict[str, str | AbstractSet[str]] = {
        key: value
        for key, value in default_environment().items()
        if isinstance(value, str)
    }
    environment["extra"] = set()
    captured_environment = inventory.get("marker_environment")
    marker_environment_available = isinstance(captured_environment, dict)
    if isinstance(captured_environment, dict):
        for key, value in captured_environment.items():
            if isinstance(key, str) and isinstance(value, str):
                environment[key] = value
    requirements: dict[str, Requirement] = {}
    marker_unknown = False
    for line in lock.splitlines():
        if not line or line[0].isspace():
            continue
        line = line.strip().rstrip("\\").strip()
        if not line or line.startswith("#"):
            continue
        requirement_text = re.split(r"\s+--hash=", line, maxsplit=1)[0].strip()
        requirement = Requirement(requirement_text)
        if requirement.marker:
            if not marker_environment_available:
                marker_unknown = True
                continue
            if not requirement.marker.evaluate(environment):
                continue
        requirements[_canonical(requirement.name)] = requirement
    return requirements, marker_unknown


def compare_provisioning(
    observation: EnvironmentVersionObservation,
) -> dict[str, Any]:
    """Compare recorded package expectations with one captured inventory."""
    provisioning = observation.provisioning
    if not provisioning:
        return {"status": "not-provisioned", "packages": []}
    inventory = observation.inventory
    if not inventory:
        return {"status": "unavailable", "packages": []}
    installation = provisioning.get("installation")
    if not isinstance(installation, dict):
        return {"status": "not-comparable", "packages": []}

    requirements, marker_unknown = _lock_requirements(
        installation.get("requirements_lock") or "", inventory
    )
    expected: dict[str, dict[str, Any]] = {
        name: {"name": requirement.name, "specifier": str(requirement.specifier)}
        for name, requirement in requirements.items()
    }
    for item in installation.get("application_packages", []):
        if isinstance(item, dict) and isinstance(item.get("package"), str):
            name = _canonical(item["package"])
            expected[name] = {
                "name": item["package"],
                "version": item.get("version"),
                "source": item.get("source"),
            }
    editable_sources: dict[str, dict[str, Any]] = {}
    for item in installation.get("editable_sources", []):
        if isinstance(item, dict) and isinstance(item.get("package"), str):
            name = _canonical(item["package"])
            editable_sources[name] = item
            expected.setdefault(name, {"name": item["package"]})

    installed = {
        _canonical(item["name"]): item
        for item in inventory.get("distributions", [])
        if isinstance(item, dict)
        and isinstance(item.get("name"), str)
        and isinstance(item.get("version"), str)
    }
    checks: list[dict[str, Any]] = []
    for name, wanted in expected.items():
        actual = installed.get(name)
        check: dict[str, Any] = {
            "name": wanted["name"],
            "expected": wanted.get("version") or wanted.get("specifier") or "editable",
            "installed": actual.get("version") if actual else None,
            "status": "match",
        }
        if actual is None:
            check["status"] = "missing"
        elif name in requirements:
            requirement = requirements[name]
            if requirement.specifier and not requirement.specifier.contains(
                actual["version"], prereleases=True
            ):
                check["status"] = "version-mismatch"
        elif "version" in wanted and actual["version"] != wanted["version"]:
            check["status"] = "version-mismatch"

        source = editable_sources.get(name)
        if actual is not None and source is not None:
            provenance = actual.get("provenance") or {}
            expected_revision = source.get("revision")
            actual_revision = provenance.get("commit_id")
            if (
                expected_revision
                and actual_revision
                and expected_revision != actual_revision
            ):
                check["status"] = "commit-mismatch"
            elif expected_revision and actual_revision is None:
                check["status"] = "source-unknown"
            elif source.get("dirty") is False and provenance.get("dirty") is True:
                check["status"] = "working-tree-dirty"
            elif source.get("dirty") is True:
                check["status"] = "baseline-dirty"
            elif expected_revision is None:
                check["status"] = "source-unknown"
        elif actual is not None and wanted.get("source") in {"pypi", "wheel"}:
            if (actual.get("provenance") or {}).get("type") in {"git", "editable"}:
                check["status"] = "source-mismatch"
        checks.append(check)

    complete_uv_lock = (
        installation.get("method") == "uv"
        and not installation.get("current_environment")
        and isinstance(installation.get("requirements_lock"), str)
        and not marker_unknown
    )
    if complete_uv_lock:
        for name, actual in installed.items():
            if name not in expected:
                checks.append(
                    {
                        "name": actual["name"],
                        "expected": "not in provisioning record",
                        "installed": actual["version"],
                        "status": "unlocked",
                    }
                )

    checks.sort(key=lambda item: _canonical(item["name"]))
    mismatch_statuses = {
        "missing",
        "version-mismatch",
        "commit-mismatch",
        "working-tree-dirty",
        "source-mismatch",
        "unlocked",
    }
    has_mismatch = any(item["status"] in mismatch_statuses for item in checks)
    has_unknown = (
        any(item["status"] in {"source-unknown", "baseline-dirty"} for item in checks)
        or marker_unknown
    )
    has_expectations = bool(expected)
    comparison = {
        "status": (
            "drift"
            if has_mismatch
            else (
                "partial"
                if has_unknown
                else "matched" if has_expectations else "not-comparable"
            )
        ),
        "packages": checks,
    }
    details = []
    if marker_unknown:
        details.append(
            "The inventory predates captured platform markers; "
            "platform-specific lock entries were not compared."
        )
    for check in checks:
        if check["status"] == "baseline-dirty":
            details.append(
                f"Provisioning recorded editable package {check['name']} with a "
                "dirty working tree, so its baseline revision cannot be compared."
            )
        elif check["status"] == "source-unknown":
            details.append(
                f"The source revision for {check['name']} could not be verified "
                "against provisioning."
            )
    if details:
        comparison["detail"] = " ".join(details)
    return comparison


def environment_versions_data(
    observations: Sequence[EnvironmentVersionObservation],
    packages: str | Sequence[str] | None = None,
    check_provisioning: bool = False,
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
                **(
                    {"provisioning_check": compare_provisioning(item)}
                    if check_provisioning
                    else {}
                ),
            }
            for item in observations
        ],
        "records": records,
    }


def _summary_table(
    observations: Sequence[EnvironmentVersionObservation], check_provisioning: bool
) -> Table:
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
    if check_provisioning:
        table.add_column("Provisioning")
    for item in observations:
        inventory = item.inventory or {}
        note = ""
        if item.error:
            note = item.error.strip().splitlines()[-1] if item.error.strip() else ""
        elif item.array:
            note = "sampled from array task 1"
        if check_provisioning:
            detail = compare_provisioning(item).get("detail")
            if detail:
                note = "; ".join(filter(None, (note, detail)))
        row = [
            str(item.submission),
            str(item.jobscript),
            escape(item.label),
            item.status,
            escape(inventory.get("python_version") or _MISSING),
            escape(inventory.get("application_version") or _MISSING),
            str(len(inventory["distributions"])) if inventory else _MISSING,
            item.fingerprint[:12] if item.fingerprint else _MISSING,
            escape(note),
        ]
        if check_provisioning:
            row.append(compare_provisioning(item)["status"])
        table.add_row(*row)
    return table


def _print_distributions(
    console: Console,
    observations: Sequence[EnvironmentVersionObservation],
    patterns: list[str] | None,
    check_provisioning: bool,
) -> None:
    groups: dict[str, list[EnvironmentVersionObservation]] = {}
    for item in observations:
        if item.fingerprint and item.inventory:
            group = item.fingerprint
            if check_provisioning:
                provisioning = json.dumps(item.provisioning, sort_keys=True, default=str)
                group += sha256(provisioning.encode("utf-8")).hexdigest()
            groups.setdefault(group, []).append(item)
        else:
            console.print(
                f"[bold]{escape(item.label)}[/bold]: submission {item.submission}, "
                f"jobscript {item.jobscript} - {item.status}"
                + (f": {escape(item.error)}" if item.error else "")
            )
    for group, items in groups.items():
        inventory = items[0].inventory
        assert inventory is not None
        fingerprint = items[0].fingerprint
        assert fingerprint is not None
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
        comparison = compare_provisioning(items[0]) if check_provisioning else None
        if comparison is not None:
            console.print(f"Provisioning comparison: {comparison['status']}")
            if comparison.get("detail"):
                console.print(escape(comparison["detail"]))
        comparison_packages = (
            [
                check
                for check in comparison["packages"]
                if patterns is None
                or any(
                    fnmatchcase(_canonical(check["name"]), pattern)
                    for pattern in patterns
                )
            ]
            if comparison
            else []
        )
        if not distributions and not comparison_packages:
            console.print("No distributions match the requested packages.")
            continue
        table = Table(box=box.SQUARE)
        for title in (
            ("Name", "Expected", "Installed", "Source", "Check")
            if check_provisioning
            else ("Name", "Version", "Source")
        ):
            table.add_column(title)
        checks = {_canonical(item["name"]): item for item in comparison_packages}
        for distribution in distributions:
            name = _canonical(distribution["name"])
            if check_provisioning:
                check = checks.get(name)
                table.add_row(
                    escape(distribution["name"]),
                    escape(check["expected"] if check else "—"),
                    escape(distribution["version"]),
                    escape(describe_source(distribution.get("provenance"))),
                    check["status"] if check else "unlocked",
                )
            else:
                table.add_row(
                    escape(distribution["name"]),
                    escape(distribution["version"]),
                    escape(describe_source(distribution.get("provenance"))),
                )
        if comparison:
            for check in comparison_packages:
                if check["status"] == "missing" and (
                    patterns is None
                    or any(
                        fnmatchcase(_canonical(check["name"]), pattern)
                        for pattern in patterns
                    )
                ):
                    table.add_row(
                        escape(check["name"]),
                        escape(check["expected"]),
                        "missing",
                        _MISSING,
                        check["status"],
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
    check_provisioning: bool = False,
    as_json: bool = False,
) -> None:
    """Print recorded runtime environment observations or their distributions.

    By default, show one summary row per jobscript observation. With
    ``distributions`` or ``packages``, list the distributions of each distinct
    selected inventory with their installation source.     ``packages`` takes comma-separated, case-insensitive names or shell-style
    patterns. ``check_provisioning`` compares package versions and sources with
    saved provisioning expectations.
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
            json.dumps(
                environment_versions_data(
                    observations, packages, check_provisioning=check_provisioning
                ),
                indent=2,
            ),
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
        _print_distributions(console, observations, patterns, check_provisioning)
    else:
        console.print(_summary_table(observations, check_provisioning))
