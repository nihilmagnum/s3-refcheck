# Releasing s3-refcheck

## One-time setup

In the [project's PyPI publishing settings](https://pypi.org/manage/project/s3-refcheck/settings/publishing/),
add a GitHub Trusted Publisher for `nihilmagnum/s3-refcheck`. Use `release.yml`
as the workflow filename and `pypi` as the environment. The GitHub environment
allows tags matching `v*`. No PyPI API token is needed.

When making the repository public, review commit metadata and past Actions
logs for information that should stay private. Enable private vulnerability
reporting in the repository security settings and verify the link in
`SECURITY.md`. Restrict creation, updates and deletion of release tags
matching `v*` to maintainers.

## Publish a stable version

1. If the version has not yet been bumped, run `uv version --bump patch`
   (or `minor` or `major`). Include both `pyproject.toml` and `uv.lock` in
   the release commit. Check `uv audit --locked` and the CI result for the
   exact commit on `main`.
2. In [GitHub Releases](https://github.com/nihilmagnum/s3-refcheck/releases/new),
   select that commit and create the tag `vX.Y.Z` matching `uv version --short`.
3. Publish the release. A tag push, a draft or a prerelease will not publish
   the package. The workflow tests the wheel on Python 3.11 and 3.14 before
   uploading it and its source distribution to [PyPI](https://pypi.org/project/s3-refcheck/).

Check the [release workflow](https://github.com/nihilmagnum/s3-refcheck/actions/workflows/release.yml)
and verify the published version on PyPI. Each published version is public
even while the repository is private.
