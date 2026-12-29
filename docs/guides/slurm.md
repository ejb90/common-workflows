# Slurm pilot

Submit independent tasks as a Slurm array, then combine their results in a separate job. The submission host stores the workflow state in SQLite. Compute nodes run Bash and publish files. Advance the workflow manually with `reconcile --apply` or enable [automatic mediation](#automatic-mediation) before submission.

![Local and Slurm execution return evidence to mediation](../diagrams/scheduler.svg)

!!! warning "Pilot status"
    The adapter has passed isolated single-node Slurm tests. Validation on an authorised site partition remains open. Preview the example offline first. Before submitting, confirm the site's allocation rules, accounting access and shared paths with a small test partition. Only run trusted commands.

## Test locally with Docker

From the checkout root, run `bash integration/slurm/run.sh` to build a disposable Slurm installation and exercise submission, arrays, accounting, cancellation and timeout. This launches real jobs inside the test container. The controller and worker share one filesystem. For an interactive shell and repeated tests against the same controller, follow [Keep Slurm running while editing](slurm-testing.md#keep-slurm-running-while-editing). See `integration/slurm/README.md` for limitations.

## Preview a three-element array

Three samples report 120, 180 and 240 cells. The serial parent waits for all three before releasing `total`, which should produce **540**. Each task inherits the same Slurm profile, including the final reduction. Both previews work without Slurm tools and submit no jobs.

=== "Python"

    Save as `preview.py` and run `uv run python preview.py`. Inspect the resolved steps and resource options without calling `conduct`.

    ```python
    from pathlib import Path

    from common_workflows import Input, Output, SlurmScheduler, Task, Workflow, resolve

    short = SlurmScheduler(
        name="short",
        nodes=1,
        ntasks=1,
        cpus_per_task=1,
        wallclock=300,
        array=True,
        max_array_size=100,
        array_parallelism=2,
    )
    counts = {"first": 120, "second": 180, "third": 240}
    samples = Workflow(
        name="samples",
        mode="parallel",
        max_parallel=3,
        tasks=[
            Task(
                name=name,
                commands=[f"echo {count} > cells.txt"],
                outputs=[Output(path=Path("cells.txt"), min_size=1)],
            )
            for name, count in counts.items()
        ],
    )
    total = Task(
        name="total",
        inputs=[
            Input(
                producer=f"study/samples/{name}",
                source=Path("cells.txt"),
                destination=Path(f"{name}.txt"),
            )
            for name in counts
        ],
        commands=[
            "read -r first < first.txt",
            "read -r second < second.txt",
            "read -r third < third.txt",
            "echo $((first + second + third)) > total.txt",
        ],
        outputs=[Output(path=Path("total.txt"), contains="540")],
    )
    workflow = Workflow(name="study", scheduler=short, tasks=[samples, total])
    steps = resolve(workflow)
    assert len(steps) == 6
    assert all(step.scheduler == short for step in steps.values())
    assert "--time=5" in short.sbatch_args()
    print(*steps, sep="\n")
    print(*short.sbatch_args())
    ```

=== "YAML"

    From the checkout root, preview the supplied `examples/slurm.yaml`.

    ```sh
    uv run common-workflows conduct examples/slurm.yaml --dry-run
    ```

    ```yaml
    --8<-- "examples/slurm.yaml"
    ```

    Look for four task addresses under `slurm` in the JSON preview. Each entry includes the resource arguments and array settings. The `scripts` section shows the commands each task would execute.

The preview shows possible groups in `array_candidates`. For this example, the three addresses appear in index order with `--array=0-2%2`. Actual batches depend on which siblings finish staging and become eligible together. Whether the site accepts the account, partition and resource request is determined at submission. Set `account` and `partition` on the profile if the site requires them. For example, a [YAML override](../examples/yaml.md#change-one-task) can supply them without changing the sample definitions.

## Choose concurrency and resource limits

| Setting | Scope | Effect in this example |
| --- | --- | --- |
| `jobs` or `--jobs` | Submission host | Limits local worker concurrency, including staging and verification. Slurm controls scheduled work. |
| `max_parallel` | Direct children of a parallel workflow | Admits up to three samples together. |
| `max_array_size` | One submission | Up to 100 compatible elements fit in an array. Set this within the site's limit. |
| `array_parallelism` | One array | At most two elements of the three-element array run concurrently, using `--array=0-2%2`. |

Only ready tasks with identical profiles and the same direct parallel parent can share an array. Larger groups split into multiple submissions. Each array gets its own concurrency limit. Set `array=False` in Python or `array: false` in YAML and omit `array_parallelism` to submit tasks individually. The reduction is a single job.

The resources apply **per element**. For example, `nodes=2, ntasks=8, cpus_per_task=3` implies four ranks per node and twelve CPUs per node. Setting `cpus_per_node=8` rejects that request before submission. With `memory_per_cpu_mb=512`, the same layout needs 6,144 MiB per node. Use `max_memory_per_node_mb` and `max_wallclock` to validate against known site limits. These limits come from the profile and are not discovered from the cluster.

For a uniform layout, `ntasks` equals `nodes` times `ntasks_per_node`. Request memory with either `memory_per_cpu_mb` or `memory_per_node_mb` in MiB. Slurm wallclocks round up to whole minutes. The example requests five minutes for each task. Supply the command that launches your program, including `srun` when appropriate.

In a mixed workflow, explicitly assign `BashScheduler()` or a YAML profile with `backend: bash` to local tasks or their parent. These tasks execute on the submission host. Check site policy before running work there.

See the Slurm manuals for [allocation flags](https://slurm.schedmd.com/sbatch.html), [array indices and throttling](https://slurm.schedmd.com/job_array.html), [live states](https://slurm.schedmd.com/squeue.html), [accounting](https://slurm.schedmd.com/sacct.html) and [cancellation](https://slurm.schedmd.com/scancel.html).

## Advance an iterator

In a [mixed search](../examples/cookbook/slurm/iteration.md), assign the
Slurm profile to the iterator and explicitly override it with a Bash profile
for tasks that run locally. Use the two directories below even if only one
task inside the body uses Slurm. The submission host stages each candidate
in the shared workspace and keeps the search history in local SQLite.

After each job finishes, use `reconcile DIRECTORY --apply` on the local
run directory or enable [automatic mediation](#automatic-mediation) before
launch. The host checks for scheduler success, a zero exit receipt and
verified outputs before advancing. If accounting is delayed, wait and
reconcile again. A missing submission acknowledgement requires
[operator review](recovery.md#apply-a-recovery-decision).

Only eligible parallel siblings within the current evaluation can share
an array. A retry keeps the same candidate. The host creates the next
evaluation only after assessing the current measurement. On convergence,
look for `solution.json` under the iterator's shared work directory.

## Prepare two directories

Choose two fresh, non-overlapping directories. Neither may contain the other. The submission host needs `sbatch`, `squeue`, `sacct` and `scancel` on its path. Compute nodes need Bash, the programs used in the payload and access to the shared directory at the **same absolute path**.

| Location | Contents |
| --- | --- |
| Local `local-run/run.sqlite` (default) | Snapshot, states, job IDs and event history. Keep any [custom database location](../concepts/database.md) on a local filesystem on the submission host. |
| Shared `.run-id` | Identifies the run on the shared mount. Keep this file in place so the submission host can check the mount before advancing the run. |
| Shared `work/` | Working directories and the [declared inputs and outputs](files.md). |
| Shared `attempts/<id>/` | Per-attempt payload, standard output, standard error and atomic `exit` receipt. |
| Shared `batches/<token>/` | Submission script, `index.json` mapping indices to attempts, and Slurm logs. |

The index map is fixed before submission. An element can finish ahead of a lower index without changing which sample gets its result. Compute nodes need no access to the SQLite database or the Python package for this example.

## Submit and advance the run

The commands in this section **submit real jobs**. Replace the shared path with a permitted location. Run from a local filesystem on the submission host.

```sh
uv run common-workflows conduct examples/slurm.yaml \
    --directory local-run --shared-directory /shared/project/study-001
uv run common-workflows viz local-run --table
```

For the Python definition above, import `conduct` from `common_workflows` and call `conduct(workflow, directory=Path("local-run"), shared_directory=Path("/shared/project/study-001"))` instead. Use one interface per run.

After successful submission, `conduct` returns with status `running`. The example uses manual reconciliation by default. From the same host, preview the scheduler observations and then apply them.

```sh
uv run common-workflows reconcile local-run
uv run common-workflows reconcile local-run --apply
uv run common-workflows viz local-run --table
```

Repeat the apply step after the samples finish to verify their files and submit `total`. Repeat it after the reduction finishes to verify the final result. Once the run succeeds, read `/shared/project/study-001/work/study/total/total.txt`.

A successful element requires a Slurm `COMPLETED` observation, an exit receipt containing zero and passing output checks. A failed scheduler state such as `TIMEOUT` fails the element. If accounting is delayed, a job that has left the queue can still be unresolved. Wait and reconcile again.

## Automatic mediation

Enable a short callback to let the array release `total` after you log out.
Each element writes its exit receipt and then asks the submission host to
check the run. The wrapper preserves the payload exit code even if the
callback fails. No persistent login-node process is required.

Use this option only where the site allows the compute nodes to reach the
specific submission host and permits a short detached process there. Keep
SQLite local to that host. The receiver's hostname must match the original
submission host, so avoid load-balanced aliases that may select another
machine. Use a trusted command under the same user account and keep the
receiver inaccessible to untrusted callers. The receiver needs the original
run directory, the shared mount and Slurm commands on its non-interactive `PATH`. Compute nodes need GNU
`timeout` and the transport executable. For SSH, confirm non-interactive
authentication and host verification before submitting.

In the Python preview, import `SlurmMediation` and replace the root workflow
assignment with this fragment. Substitute your submission host and the
installed executable's absolute path.

```py
from common_workflows import SlurmMediation

workflow = Workflow(
    name="study",
    scheduler=short,
    tasks=[samples, total],
    mediation=SlurmMediation(
        command=[
            "ssh",
            "-T",
            "-o",
            "BatchMode=yes",
            "submission-host",
            "/absolute/path/common-workflows mediate-slurm",
        ],
        timeout=5,
        follow_up=60,
    ),
)
```

For YAML, merge this fragment into the root workflow or save it as
`mediation.yaml` and pass it after `examples/slurm.yaml` to `conduct`.

```yaml
workflow:
  mediation:
    command:
      - ssh
      - -T
      - -o
      - BatchMode=yes
      - submission-host
      - /absolute/path/common-workflows mediate-slurm
    timeout: 5
    follow_up: 60
```

The wrapper passes `command` as an argument list. A site-specific transport
can forward the same JSON message on standard input to `mediate-slurm`.
It contains `version` set to `1`, the absolute submission-host run path in
`directory`, the `run_id` and the `attempt` ID.

The two time limits serve different purposes.

- `timeout` bounds the transport command on the compute node in seconds. GNU
  `timeout` allows one additional second before forcibly stopping it.
  Leave room for the receipt, callback and shutdown within the allocation.
  For example, on a five-minute task, set the
  [payload timeout](../reference/cli/start.md#limit-time-spent-in-task-commands)
  to `timeout: {reserve: 30, grace: 5}` to stop the payload after 270 seconds.
- `follow_up` sets the window in seconds for observing terminal scheduler
  evidence for a notified attempt. One detached worker per run continues
  polling Slurm and can record terminal evidence while verification, local
  tasks or retries are in progress. It makes a final check before expiring a
  notice and exits when it has no more notices or work to process. The worker
  admits successors under the usual workflow rules. A Slurm task succeeds
  only with terminal scheduler success, a zero receipt and verified outputs.

If the workflow stalls, check `attempts/<id>/callback.log` in the shared
directory for transport errors and `.recovery/mediation.log` in the local
run directory for follow-up activity. A killed job or lost node may leave
no callback at all. If delivery fails or accounting arrives too late, run
`common-workflows reconcile local-run --apply` on the submission host.
An unresolved submission still needs investigation before retrying.

## Retry a failed element

A [task retry](recovery.md#retry-a-failed-task) uses a fresh attempt ID
and workspace. Successful siblings keep their results. Use the original
batch's frozen index map to interpret earlier receipts. A new submission
gets its own mapping. This is separate from requeuing a job in Slurm.
For manual runs, continue to reconcile on the submission host. Resolve
unknown submissions before retrying.

## Run an archive step on Slurm

Give an [archive task](../examples/cookbook/runs/archive-step.md) a Slurm
scheduler profile to run the copy on a compute node. Install
`common_workflows` in the environment used by `python3` on the compute node,
or set `CW_ARCHIVE_PYTHON` in the job environment to the path of a Python
interpreter with that installation. Use the same paths for the producer
workspace and archive destination on the submission host and compute nodes.
The job needs read access to the producer's verified files and write access
to the archive destination.

Archives attached directly with `archive` publish on the submission host
during output verification.

## Inspect Slurm evidence

```sh
uv run common-workflows diagnose local-run
uv run common-workflows diagnose local-run --refresh
uv run common-workflows diagnose local-run --step study/samples/first --refresh -vv
```

The first command works offline. Applied reconciliation saves queue state,
pending reason and nodes when available. An explicit refresh saves additional
accounting evidence for acknowledged jobs, including settled ones. It does
not advance the workflow, verify files, submit jobs or cancel them.

Run a refresh on the submission host. It batches `sacct` queries and keeps
the allocation separate from its batch, external and numbered job steps.
Selecting a task also requests `scontrol` details and, for an active attempt,
a live `sstat` sample when the controller confirms its identity. An array
element can have a different raw job ID. A missing record, identity conflict
or unsupported client can leave a source unavailable. Check the observation
time and last successful query in JSON. Refresh again if step data arrives late.

Compare requested and effective wallclock seconds with the allocation limit
in minutes. Elapsed seconds, allocated CPU seconds and measured CPU use have
different meanings. MaxRSS is a task maximum. Avoid adding step maxima or
combining step usage with allocation totals. Missing measurements are unknown.
The batch exit, derived exit, signal and attempt receipt can disagree. Only
reconciliation applies the success rules above.

## Cancel or investigate

```sh
uv run common-workflows cancel local-run
uv run common-workflows reconcile local-run --apply
uv run common-workflows viz local-run --timeline
```

Cancellation closes admission and requests `scancel` for known active jobs. Continue reconciling until the run reaches a terminal state. A cancellation request can precede confirmation by the scheduler.

If a submission acknowledgement is lost, use the batch token to look up the job name in Slurm. Compare the [CLI report](../cli.md), scheduler records and shared attempt files. Unknown submissions are never resubmitted automatically. Confirm that work has stopped before following the [recovery procedure](recovery.md#apply-a-recovery-decision) to record failure.
