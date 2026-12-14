"""Explicit mutable source overrides for development and checkout-based CI tests."""

from __future__ import annotations

from dataclasses import dataclass
import os
import configparser
import ast
import re
import sys

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib
from pathlib import Path
import shutil
import subprocess
from typing import Any
from collections.abc import Sequence


@dataclass(frozen=True)
class EditableSource:
    package: str
    path: Path

    def identity(self) -> dict[str, str]:
        return {"package": self.package, "path": str(self.path)}

    def provenance(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            **self.identity(),
            "mutable": True,
            "git_root": None,
            "revision": None,
            "dirty": None,
        }
        executable = shutil.which("git")
        if executable is None:
            return result

        def git(*arguments: str) -> str | None:
            try:
                process = subprocess.run(
                    [
                        executable,
                        "-c",
                        f"safe.directory={self.path}",
                        "-C",
                        str(self.path),
                        *arguments,
                    ],
                    env={**os.environ, "GIT_OPTIONAL_LOCKS": "0"},
                    check=False,
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
            except (OSError, subprocess.TimeoutExpired):
                return None
            return process.stdout.strip() if process.returncode == 0 else None

        root = git("rev-parse", "--show-toplevel")
        if root is not None:
            result["git_root"] = root
            result["revision"] = git("rev-parse", "HEAD")
            status = git("status", "--porcelain", "--untracked-files=normal", "--", ".")
            result["dirty"] = bool(status) if status is not None else None
        return result


def project_name(path: Path) -> str:
    """Read distribution identity without executing the project's build backend."""
    name = None
    if (path / "pyproject.toml").is_file():
        with (path / "pyproject.toml").open("rb") as stream:
            data = tomllib.load(stream)
        name = data.get("project", {}).get("name") or data.get("tool", {}).get(
            "poetry", {}
        ).get("name")
    if not name and (path / "setup.cfg").is_file():
        config = configparser.ConfigParser(interpolation=None)
        config.read(path / "setup.cfg", encoding="utf-8")
        name = config.get("metadata", "name", fallback=None)
    if not name and (path / "setup.py").is_file():
        # Legacy projects such as Formable use setup(name="..."). Only accept
        # a single literal identity; never execute setup.py during planning.
        try:
            tree = ast.parse((path / "setup.py").read_text(encoding="utf-8"))
        except SyntaxError as exc:
            raise ValueError(f"Cannot read Python project metadata at {path}") from exc
        names = {
            keyword.value.value
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and (
                isinstance(node.func, ast.Name)
                and node.func.id == "setup"
                or isinstance(node.func, ast.Attribute)
                and node.func.attr == "setup"
            )
            for keyword in node.keywords
            if keyword.arg == "name"
            and isinstance(keyword.value, ast.Constant)
            and isinstance(keyword.value.value, str)
        }
        if len(names) == 1:
            name = names.pop()
    if not isinstance(name, str) or not re.fullmatch(
        r"[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?", name
    ):
        raise ValueError(
            f"Python project at {path} needs a static distribution name in pyproject.toml, setup.cfg or a literal setup(name=...) call."
        )
    return re.sub(r"[-_.]+", "-", name).lower()


def resolve_sources(editable: Sequence[str | Path]) -> tuple[EditableSource, ...]:
    sources: dict[str, EditableSource] = {}
    for requested in editable:
        path = Path(requested).expanduser().resolve(strict=True)
        package = project_name(path)
        if package in sources and sources[package].path != path:
            raise ValueError(
                f"Two different editable sources were supplied for {package}."
            )
        sources[package] = EditableSource(package, path)
    return tuple(sources[key] for key in sorted(sources))
