# Testing Slurm

Use three levels of evidence. Keep their results separate: a simulated client
checks decisions without a scheduler; the Docker cluster checks real Slurm
commands in an isolated environment; an authorised site test checks the target
filesystem, accounting and policy.

| Level | Command | What it establishes |
| --- | --- | --- |
| Local Bash and simulated Slurm | `uv run --locked pytest -v tests/test_workflows.py` | Workflow decisions and file contracts. |
| Isolated Slurm | `bash integration/slurm/run.sh` | Submission, arrays, receipts, accounting, cancellation and timeout in Docker. |
| Authorised site | Follow the [Slurm pilot](slurm.md). | Mounts, credentials, partitions and scheduler behaviour on the target cluster. |

## Run local and isolated checks

Run these commands from the checkout root. The first runs the shared suite twice with local Bash and simulated Slurm. The second runs the same scenarios on a fresh Docker Slurm installation plus scheduler-specific checks. Only the second requires Docker.

```sh
uv run --locked pytest -v tests/test_workflows.py
bash integration/slurm/run.sh
```

The shared cases cover serial file handoff, parallel ALL, ONE and NONE policies, nested joins, failed commands, start-at forks, stop-after and resume, and recovery after interrupted verification. They also check copied directories, links, checksums, changed restart evidence, missing inputs, UTF-8 text across a read boundary, file size, freshness, wrong types and unsafe outputs.

Use pytest filters to shorten the development cycle.

```sh
uv run --locked pytest -v tests/test_workflows.py -k 'parallel and simulated'
bash integration/slurm/run.sh -k 'parallel or recovery' -x
```

Read the backend in each test name, for example `test_serial_file_handoff[slurm]`. Pytest prints each outcome and a final summary. Use `-x` to stop on the first failure and `-s` to see reconciliation reports. The full Docker run includes a real timeout and can take several minutes.

The isolated container is a functional test, not site acceptance. It cannot
establish visibility across a production mount or accounting behaviour under
the target site's configuration.

## Keep Slurm running while editing

Use Docker Desktop in Linux container mode or Docker Engine with at least two CPUs. Start one development cluster, then rerun selected tests as you edit.

```sh
bash integration/slurm/dev.sh up
bash integration/slurm/dev.sh status
bash integration/slurm/dev.sh test -k 'serial or output_failure'
bash integration/slurm/dev.sh test
bash integration/slurm/dev.sh shell
```

Both Docker modes share `common-workflows-slurm:local` and mount `src/`, `tests/` and `examples/` read-only from this checkout. New processes pick up edits immediately. The launchers rebuild only when the image is missing or the dependency files, Dockerfile, Docker ignore file or in-container scripts change. After those changes, recreate the development cluster with `down` and `up` once you have saved your results. Teardown removes unused, untagged project images and retains the named image and build cache. Use only trusted code. The development container has its own controller, worker and accounting database. It uses an internal Docker network with no published ports.

The shell opens as `runner` in `/work`. Try this example **inside the container** with fresh directory names.

```sh
common-workflows conduct /opt/workflows/examples/slurm.yaml --directory demo --shared-directory demo-shared
squeue
common-workflows reconcile demo --apply
common-workflows viz demo --table
```

Repeat `common-workflows reconcile demo --apply` as the jobs finish. The first stage releases a separate reduction. Once the run succeeds, inspect the result and leave the shell.

```sh
cat demo-shared/work/study/total/total.txt
sacct -X --array -o JobID,State,Start,End,ExitCode
exit
```

The total should be **540**. Exiting the shell keeps the container running. Each test invocation prints its own `/work/tests-…` directory. Look under `cases/` for the run databases, shared workspaces, attempt logs and frozen maps. The session also saves `receipts.txt` and an `accounting.txt` snapshot of the cluster, which can include earlier jobs.

From the host you can inspect files without opening a shell. Copy anything you need to keep before teardown.

```sh
bash integration/slurm/dev.sh exec ls -l /work
docker cp common-workflows-slurm-dev:/work/demo-shared ./saved-demo-shared
```

**Removing the cluster cancels any remaining work and deletes its files and accounting history.** Run this from the host when finished.

```sh
bash integration/slurm/dev.sh down
```

## Add a scenario

Add a test in `tests/test_workflows.py` using the `backend` fixture. Leave the workflow scheduler unset so the fixture can select it. Use `backend.run(workflow)` to wait for success, `expected="failed"` or `expected="paused"` for other outcomes, and `backend.work()` for the working tree. Use `backend.submit(workflow)` when you need to inspect an active run. Keep checks specific to the isolated scheduler in `tests/slurm_checks.py` and deterministic scheduler fault injection in `tests/test_slurm_runs.py`.

For a regression that depends on scheduler timing, record the task address,
attempt ID, job ID, frozen array map, receipt and `sacct` observation. Check
the receipt and terminal scheduler state separately: submission alone cannot
establish task success. A missing record remains unresolved until an operator
investigates it.
