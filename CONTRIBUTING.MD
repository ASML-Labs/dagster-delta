### Repository layout

This repository is a [uv workspace](https://docs.astral.sh/uv/concepts/projects/workspaces/).
The root is not a package; each library under `libraries/` is versioned and released independently:

- `libraries/dagster-delta`
- `libraries/dagster-unity-catalog-polars`

Shared ruff and pyright configuration lives in the root `pyproject.toml` and is extended by each library.

### Steps to contribute:

1. Install [uv](https://docs.astral.sh/uv/getting-started/installation/). Python 3.11 or newer is required; uv installs it for you if needed.
   The repository's `.python-version` pins local development to Python 3.11, the minimum supported version (CI additionally tests 3.12 to 3.14).
2. Run ```uv sync``` from the repository root to create the shared `.venv` with all libraries and dev dependencies.
3. Linting, formatting and type checking for the whole repository: ```make pre-commit```
4. Run the tests of a library from its directory, the same way CI does, for example:
   ```cd libraries/dagster-delta && uv run pytest```

### Documentation

The documentation site is built with [Zensical](https://zensical.org/) from the `docs/` folder and `mkdocs.yml`.
The API reference is generated from docstrings, so write them in Google style with Markdown code fences.

- Preview with live reload: ```make docs-serve``` (served at http://localhost:8000)
- Build the site: ```make docs-build```

When you change user-facing behaviour, update the relevant page under `docs/` in the same pull request.

The site is versioned with [mike](https://github.com/squidfunk/mike) and published to GitHub Pages from the `gh-pages` branch:

- every push to `main` updates the `dev` version;
- every `dagster_delta-X.Y.Z` release tag deploys version `X.Y` and points `latest` (the default) at it.

To preview the deployed versions with the version selector, fetch the branch and run mike's server:
```git fetch <remote> gh-pages:gh-pages && uv run --group docs mike serve```


### Pull requests

When you have resolved your issue, [open a pull request](https://docs.github.com/en/pull-requests/collaborating-with-pull-requests/proposing-changes-to-your-work-with-pull-requests/creating-a-pull-request-from-a-fork) in the dagster-delta repository.
Please adhere to the following guidelines:

- Start your pull request title with a [conventional commit](https://www.conventionalcommits.org/) tag. (chore, feature, fix)
- Add any relevant information to the description that you think may help others review your code.
- Make sure your branch is [rebased](https://docs.github.com/en/get-started/using-git/about-git-rebase) against the latest version of the `main` branch.
- Make sure all github CI Checks pass.
