# Attempt-bound command inputs

The structural workflow and selected YAML layers are loaded once. A `cfg`
leaf declared as `{$env: NAME, bind: attempt}` may be referenced directly
from a Bash command. The loader rejects this reference in scheduler settings,
names, paths, output contracts and other structural fields. Input sources and
working paths remain structural: changing them per attempt would change
staging and reuse evidence for a task with a fixed address.

After a staging claim commits, the submission host captures each named input
once. It renders all command references, including `shquote`, and writes the
effective task and captured input values to the attempt row with `bound=1`
before file staging or scheduler preparation. Recovery reads that saved task
and does not recapture the environment. A retry starts from the run template
and creates a separate binding. The run snapshot retains the declarations and
structural values;
the exact command values and captured inputs live with the attempt. Python
base definitions are loaded once and are not executed again for binding.

Dry runs show provisional `{{attempt:NAME}}` markers, with an
`attempt_inputs` inventory in JSON. The marker is never sent to a compute
node. The v6 SQLite migration adds the bound flag; stores created before
this feature remain readable and retain their prior recovery behavior.

Regression tests cover quoting in actual Bash scripts, changed values across
attempts, duplicate callbacks, interrupted staging, nested Python/YAML
definitions, structural field rejection and simulated Slurm script freezing.
Real-site acceptance remains part of Gate 5.

## Verification on 2026-12-30

The 31 focused configuration and archive restore tests passed on Python 3.12,
3.13 and 3.14 using locked nox environments. The full matrix, with the tests
requiring GNU `timeout` excluded, reached 768 passes, two skips and two
deselections on each version. Eleven simulated Slurm mediation tests failed on
each version because GNU `timeout` is absent on this macOS host; their callback
logs show `timeout: command not found`. The local payload timeout tests fail for
the same reason. This is an environment gap, not real-cluster acceptance.

Ruff lint and format, ty, strict MkDocs and the distribution build passed.
The built wheel was installed into a separate virtual environment, then
created and reopened a run using the packaged v6 migration. A run created and
paused with the committed pre-change source also resumed successfully with
that installed wheel. Dependencies for these checks came from the existing
project environment. Installed-wheel resume of a pre-change simulated Slurm
run remains a release check in `PLAN.md`.
