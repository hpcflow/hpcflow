from PyInstaller.utils.hooks import collect_data_files

from hpcflow.sdk import sdk_classes

# most of the modules in `sdk_classes` are imported on-demand via the app object:
hiddenimports = [
    *sdk_classes.values(),
    "hpcflow.sdk.data",
    "hpcflow.data.data_manifests",
    "hpcflow.data.scripts",
    "hpcflow.data.jinja_templates",
    "hpcflow.data.template_components",
    "hpcflow.data.workflows",
    "hpcflow.tests.data",
    "hpcflow.sdk.core.test_utils",
    "hpcflow.sdk.utils.patches",
    "click.testing",
    "requests",  # for GitHub fsspec file system
    "fsspec.implementations.github",  # for GitHub fsspec file system
    "hpcflow.pytest_plugin",
]

datas = (
    collect_data_files("tzdata")
    + collect_data_files("hpcflow.sdk.data")
    + collect_data_files("hpcflow.data.data_manifests")
    + collect_data_files(
        "hpcflow.data.scripts", include_py_files=True, excludes=("**/__pycache__",)
    )
    + collect_data_files(
        "hpcflow.data.jinja_templates",
        include_py_files=True,
        excludes=("**/__pycache__",),
    )
    + collect_data_files("hpcflow.data.template_components")
    + collect_data_files(
        "hpcflow", includes=["data/environments/**/*.yaml", "data/environments/**/*.txt"]
    )
    + collect_data_files(
        "hpcflow.data.workflows", include_py_files=True, excludes=("**/__pycache__",)
    )
    + collect_data_files(
        "hpcflow.tests", include_py_files=True, excludes=("**/__pycache__",)
    )
    + collect_data_files("hpcflow.tests.data")
)
