# Releasing s3-refcheck

## One-time setup

In the [project's PyPI publishing settings](https://pypi.org/manage/project/s3-refcheck/settings/publishing/),
add a GitHub Trusted Publisher for `nihilmagnum/s3-refcheck`. Use `release.yml`
as the workflow filename and `pypi` as the environment. The GitHub environment
allows tags matching `v*`. No PyPI API token is needed.

## Publish a stable version

1. Run `uv version --bump patch` (or `minor` or `major`). Include both
   `pyproject.toml` and `uv.lock` in the release commit.
2. In [GitHub Releases](https://github.com/nihilmagnum/s3-refcheck/releases/new),
   select that commit and create the tag `vX.Y.Z` matching `uv version --short`.
3. Publish the release. A tag push, a draft or a prerelease will not publish
   the package. The workflow tests the wheel on Python 3.11 and 3.14 before
   uploading it and its source distribution to [PyPI](https://pypi.org/project/s3-refcheck/).

Check the [release workflow](https://github.com/nihilmagnum/s3-refcheck/actions/workflows/release.yml)
and verify the published version on PyPI. Each published version is public
even while the repository is private.
