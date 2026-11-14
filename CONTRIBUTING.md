# Contributing to onedatarestfs

How to change OnedataRESTFS. To use it, start from the [README](README.md).

## Setup

Clone the repo, or your fork of it when you plan a pull request (see
[Submitting a change](#submitting-a-change)). You need GNU make and
[uv](https://docs.astral.sh/uv/), which fetches a Python that fits when you
have none.

The repo takes the client, onedatafilerestclient, from a submodule (see
[The client](#the-client)). The repo's `.gitmodules` names the submodules relative to the
repo's remote, so a clone of the GitHub repo fetches them from GitHub:

```bash
make submodules   # the client, and bamboos and one-env for the tests
make sync         # create the .venv from uv.lock
make lint         # the formatting check, ruff's linter, and mypy
```

In a clone of your fork, the same URLs name forks of the client, `bamboos`, and
`one-env` in your account, and `make submodules` fails without them. In that
case, work without the submodules: with `UV_NO_SOURCES` set, uv 0.9.8 or newer
takes the client from PyPI and rewrites `uv.lock` for that, a change that a
commit leaves out:

```bash
export UV_NO_SOURCES=1   # for every command of the session
make sync
make lint
git restore uv.lock      # before a commit
```

`make format` applies ruff's fixes and formats the code. `make help` lists
every target, the ones a release uses among them.

## The client

OnedataRESTFS is built on
[onedatafilerestclient](https://github.com/onedata/onedatafilerestclient), and
uv installs the client from its submodule (`[tool.uv.sources]` in
`pyproject.toml`), so that the code and the tests run against the client of
the same release. Without the submodule, a command that syncs the environment
(`make sync`, `make lint`, `uv run`) fails unless `UV_NO_SOURCES` is set; with
it, uv takes the client from PyPI, as an installation of the package does.

A change that needs something new in the client goes to the client first.
Once the client has it, a change here moves the submodule to that commit.

## The `fs` namespace

Run Python from a directory other than the repo's root, or with `-I`, which
leaves the current directory out of the path: started in the root, Python
imports the repo's `fs` directory as `fs` and misses PyFilesystem2's.

The package is `fs.onedatarestfs`, a module inside PyFilesystem2's `fs` package.
The repo's `fs` directory holds it and an empty `__init__.py`, which makes the
directory a package of its own. The wheel holds only `fs/onedatarestfs`, so that
an installation doesn't overwrite PyFilesystem2's `fs/__init__.py`. A test that
imports PyFilesystem2 leaves the repo's root out of the path during the import,
as `tests/test_errors.py` does.

## Keeping setuptools below 82

PyFilesystem2 imports `pkg_resources`, which setuptools removed in 82.0.0, so
`setuptools<82` is one of the package's dependencies. After a change to the
dependencies, run `make wheel-check`: it builds the wheel, installs it into a
fresh environment with its dependencies from PyPI, and imports it, so the check
fails when a dependency breaks the import. `make pypi_check`, run before a
release, runs the same check.

## Tests

Only the Onedata team can run the tests: they deploy images from
`docker.onedata.org`, which needs a login. Outside the team, `make lint` is
the check you can run.

The tests run against a live deployment: a Onezone and two Oneproviders, which
[one-env](https://github.com/onedata/one-env) deploys on Kubernetes from the
images that `tests/test_env_config.yaml` names. `ct_run.py`, in the repo's
root, deploys it and runs the tests in the container image
`docker.onedata.org/python_static_analyser:v9`. The tests need:

- a Kubernetes cluster that one-env deploys to, such as a minikube;
- Docker and `kubectl`;
- a `python3` on the `PATH` with `six` and PyYAML: `ct_run.py` and one-env
  run on it, outside the `.venv`;
- the submodules `bamboos`, the team's CI scripts that `ct_run.py` uses, and
  `one-env`, which Setup's `make submodules` fetches.

```bash
make test                    # deploy, run the tests on Python 3.12, remove the deployment
make test TEST_PYTHON=3.10   # the same on another Python
make test-without-clean      # keep the deployment after the tests
./one-env/onenv clean        # remove a deployment that was kept
```

## Python 3.10

OnedataRESTFS runs on Python 3.10 and newer, because Galaxy, which opens
Onedata spaces through OnedataRESTFS, supports Python 3.10; the team's other
Python repos start at 3.12. So the code uses nothing that 3.10 lacks.
`requires-python`, ruff's `target-version`, and mypy's `python_version` in
`pyproject.toml` are 3.10, and the team's CI, a Bamboo plan, runs the tests on
it.

## Versions

The version, `__version__` in `fs/onedatarestfs/__init__.py`, is the Onedata
release's, and so is the lower bound on the client in `pyproject.toml`: a
release sets both, and a change leaves them as they are.

## Submitting a change

OnedataRESTFS is developed in Onedata's internal repository, which GitHub
mirrors. A change from outside the team comes through GitHub:

1. Fork the [repo](https://github.com/onedata/onedatarestfs) and create a
   branch from `develop`.
2. Make your change, and run `make format` and `make lint`.
3. Open a pull request against `develop`.

## Reporting issues

Open an [issue on GitHub](https://github.com/onedata/onedatarestfs/issues) with
what you were doing, what happened instead, the steps to reproduce it, and the
versions of OnedataRESTFS, of Onedata, and of Python.

## License

By contributing you agree that your contributions are licensed under the
[MIT license](LICENSE.txt).
