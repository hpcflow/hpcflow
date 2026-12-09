"""Build-time collection must retain runnable demo source files as data."""

from pathlib import Path
import runpy

import pytest

import hpcflow
from hpcflow.app import app as hf


@pytest.mark.skipif(
    hf.run_time_info.is_frozen, reason="PyInstaller hooks run at build time"
)
def test_hook_collects_demo_python_sources():
    pytest.importorskip("PyInstaller")
    hook = Path(hpcflow.__file__).parent / "__pyinstaller/hook-hpcflow.py"
    data = runpy.run_path(str(hook))["datas"]
    collected = {
        Path(source).name
        for source, destination in data
        if Path(destination).as_posix() == "hpcflow/data/workflows/numbers"
    }
    assert collected >= {
        "numbers.yaml",
        "generate_numbers.py",
        "square_numbers.py",
        "summarise_numbers.py",
    }
