# Contributing

Use Python 3.11 or newer and uv. Run these checks from a clone of the repository.

```sh
uv sync --locked --all-extras
uv run pytest -q
uv run ruff check
uv run ruff format --check
uv audit --locked
```

Keep changes focused. For a bug fix, include a test that reproduces the
problem. Use Moto and temporary SQLite databases with synthetic object keys.
For changes to deletion, check which objects survive with both SDKs.

Use [SECURITY.md](SECURITY.md) for private reports. Keep credentials,
database URLs and scan output out of commits, issues and pull requests.
