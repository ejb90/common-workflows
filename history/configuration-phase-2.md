# Layered configuration: phase 2

Phase 2 adds explicit named environment inputs to `cfg` using
`value: {$env: VARIABLE_NAME}`. The loader reads only named variables on the
submission host, fails if one is unset, and records the resulting value when
the specification is loaded. Template expressions still expose only `cfg` key
paths and the command-only `shquote` operation. Environment inputs are optional;
fully file-based specifications need none. Values can appear in previews,
scripts and saved runs, so this mechanism is unsuitable for secrets.

An optional `SpecificationMetadata` argument to `load_spec` returns the
effective `cfg` and direct field-to-key references while preserving its existing
two-value return. `conduct --dry-run` includes `cfg` and `config_references`
when a `cfg` section is present. New run snapshots store the same additive
fields alongside the resolved workflow; old snapshots and ordinary no-`cfg`
preview shape remain readable. Resume uses saved values and does not reread
environment variables or YAML files. Per-attempt recapture is phase 3 work.

Verification on 2026-12-21 (macOS, local filesystem):

- 44 focused configuration, specification and database tests pass, including
  reuse of one metadata object across separate loads.
- 42 documentation tests and strict MkDocs build pass.
- Integrated pytest, excluding tests that require unavailable GNU `timeout`:
  594 pass, two deselected. See [phase 1 evidence](configuration-phase-1.md)
  for the full-suite timeout diagnosis.
- Ruff check, Ruff format check and ty check pass.
- Built the wheel, installed it in a fresh Python 3.14 environment outside the
  checkout, and applied its packaged migrations through `Store(create=True)`;
  the database reports Alembic revision `attempts_4`.

- The locked nox matrix passed with the same GNU `timeout` exclusions: Python
  3.12 and 3.13 each had 592 passes, two skips and two deselections; Python
  3.14 had 594 passes and two deselections.

No real-cluster submission or cancellation was performed.
