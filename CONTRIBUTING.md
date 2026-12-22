# Contributing

Thanks for looking at this project. It is a dependency-free Python core, so
setup is just Python 3.11+.

## Run tests

```bash
make test
make demo
make bench
```

## Ground rules

- Standard library only in `src/`; new dependencies need a written reason.
- Every behaviour change needs a test. Aggregation changes must keep the
  brute-force oracle tests green; expression changes must keep the sandbox
  escape tests green.
- Keep the honest-limitations sections in the README accurate: if a mock
  becomes real (or the reverse), say so in the same change.
- Run `make lint` (Ruff when available) before opening a pull request.
