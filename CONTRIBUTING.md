# Contributing to snotelpy

Thanks for your interest in improving snotelpy! Contributions of all sizes are welcome, including bug reports, documentation fixes, examples, and new features.

## Ways to contribute

- **Report a bug**: something crashes, returns wrong values, or behaves unexpectedly.
- **Suggest a feature**: a new element, network, API endpoint, or analysis helper.
- **Improve the docs**: fix typos, clarify parameters, or add examples to the README or notebooks.
- **Write code**: fix an open issue or add a feature you've discussed in an issue first.

For anything bigger than a small fix, please open an issue before starting work so we can agree on the approach.

## Reporting a bug

Open an issue on [GitHub](https://github.com/tavo7876/snotelpy/issues) and include:

- The exact call you ran (station triplets or HUC, elements, duration, dates)
- The full traceback or the unexpected output
- Your snotelpy version (`python -c "import snotelpy; print(snotelpy.__version__)"`) and Python version
- Your operating system

If the error says `AWDB API request failed with status code 5xx`, the NRCS API may be temporarily down. Check the request in your browser before reporting.

## Development setup

1. **Fork and clone** the repository:

   ```bash
   git clone https://github.com/<your-username>/snotelpy.git
   cd snotelpy
   ```

2. **Create an environment** (Python 3.9+):

   ```bash
   conda create -n snotelpy-dev python=3.11
   conda activate snotelpy-dev
   ```

3. **Install the package in editable mode** along with test tools:

   ```bash
   pip install -e .
   pip install pytest build
   ```

   With `-e`, changes in `src/snotelpy/` take effect immediately without reinstalling.

> **Note on the `src/` layout:** always work from the repository root and import modules through the package name (`import snotelpy.fetch`), never by running a module file directly (`python fetch.py` or `python -m fetch`). Running a module on its own breaks the package's relative imports and raises `ImportError: attempted relative import with no known parent package`.

## Running the tests

Tests live in `tests/`. Shared fixtures (mock API payloads, sample datasets) are in `tests/conftest.py`, and reference JSON responses are in `references/`.

```bash
# Fast unit tests, no network needed (run these while you work)
pytest -m "not integration"

# Full suite, including live calls to the AWDB API (run before opening a PR)
pytest
```

Useful flags: `-x` stops at the first failure, `-v` lists each test, and `-k <name>` runs matching tests only.

### Writing tests

- **Unit tests** mock the network. Patch `requests` *as `snotelpy.fetch` sees it*:

  ```python
  @patch("snotelpy.fetch.requests.get")
  def test_something(mock_get):
      ...
  ```

- **Integration tests** call the live API and must be marked `@pytest.mark.integration`. Assert on structure (station count > 0, variables present), not exact values or counts, since stations are added and data is revised over time.
- **Bug fixes** should come with a regression test that fails before the fix and passes after it.

## Code conventions

- **Docstrings**: NumPy style on all public functions, with `Parameters`, `Returns`, `Raises`, and an example where helpful.
- **Return types**: data-fetching functions return `xarray.Dataset` objects; station metadata returns `pandas.DataFrame` or `geopandas.GeoDataFrame`.
- **Defaults**: use `None` for list or dict defaults and set the real value inside the function. Never use mutable defaults like `stations=[]`.
- **API errors**: route every response through `_check_response()` before calling `.json()`, so users get a clear error message.
- **Plotting**: don't call `plt.show()` inside library functions; return the figure or axes and let the user decide.
- **Module code**: package modules should only define functions. Keep test calls and scratch code out of `src/` and put them in notebooks or tests instead.

## Documentation

The docs site is built with MkDocs Material and `mkdocstrings`, which reads the docstrings directly. To preview locally:

```bash
pip install mkdocs-material "mkdocstrings[python]"
mkdocs serve
```

If you add or change a public function, update its docstring and the function table in the README.

## Changelog

Add a line under `## [Unreleased]` in `CHANGELOG.md` for any user-facing change, grouped under **Added**, **Changed**, **Deprecated**, **Removed**, or **Fixed**. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/).

## Submitting a pull request

1. Create a branch from `main` with a descriptive name:

   ```bash
   git switch -c fix-huc-validation
   ```

2. Make your changes with focused commits and descriptive messages (e.g. `Send hucs param only when a HUC is given`).
3. Run `pytest` and make sure everything passes.
4. Update docstrings, the README, and `CHANGELOG.md` as needed.
5. Push your branch and open a pull request into `main`. Describe what changed and why, and link the related issue.

GitHub Actions runs the test suite on every pull request; it must pass before merging.

## License

By contributing, you agree that your contributions will be licensed under the project's [MIT License](LICENSE).