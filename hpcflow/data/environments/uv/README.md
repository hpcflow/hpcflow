# hpcflow Python environment lock

`python.txt` is the hashed third-party runtime lock for the built-in `python`
environment. The provisioner installs hpcflow itself separately, at the same
version as the submitting installation. The lock covers CPython 3.13; the
catalogue pins the patch release for managed installations.

After changing runtime dependencies, regenerate the lock from the repository
root using uv 0.13.14:

```console
uv pip compile pyproject.toml --python-version 3.13.18 --universal --generate-hashes --no-annotate --no-header -o hpcflow/data/environments/uv/python.txt
```

If the managed Python patch version changes, update it in both the command
and the catalogue. Verify the result by provisioning in a fresh root and
running `hpcflow env check python`. For an unpublished hpcflow version, build
its wheel and pass `--wheel PATH` to `env provision`.
