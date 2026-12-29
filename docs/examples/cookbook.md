# Examples

Start with [a serial pipeline](cookbook/serial.md) to pass a file between two tasks,
or [run your first suite](cookbook/suites/first.md) to apply the same workflow
to several models. Workflow patterns show the expected result and equivalent
**Python** and **YAML** tabs. Your language selection follows you between pages.

Run the examples from the checkout root after [setting up the environment](../quickstart.md).
All recipes use local Bash or an offline preview. Choose a fresh run directory
and database file each time a recipe names them explicitly.

<a id="workflow-structure"></a>

## Build a workflow

| Recipe | What you'll do |
| --- | --- |
| [Run a task from Python](first-python.md) | Run a Bash command and verify its output from Python. |
| [Serial pipelines](cookbook/serial.md) | Pass a cell count to the next task under a new filename. |
| [Independent parallel tasks](cookbook/parallel.md) | Run three grids with two active slots. |
| [Nested workflows](cookbook/nested.md) | Mesh and solve independently for each grid. |
| [Collect parallel results](cookbook/join.md) | Wait for two branches and add their cell counts. |
| [Reusable tasks and timeouts](cookbook/reuse.md) | Preview the same task with different time limits. |

<a id="files-and-execution-policies"></a>

## Configure and validate a run

| Recipe | What you'll do |
| --- | --- |
| [Select configuration values](cookbook/configuration.md) | Choose a label and time limit from YAML settings. |
| [Stage and check files](cookbook/file-contracts.md) | Combine matching samples and look for a completion marker at the end. |
| [Output checks and failure](cookbook/checks.md) | Skip publication when a command exits successfully but a convergence marker is missing. |
| [Partial success](cookbook/partial.md) | Keep a useful result after one branch fails. |

See the [file staging and verification guide](../guides/files.md) for more file
contracts, and [YAML specifications](yaml.md#configuration-values) for layer
merging and configuration values.

## Run many cases

[Run a parameter grid](cookbook/grid.md) to vary meshes and seeds together.

### Model suites

[Run your first suite](cookbook/suites/first.md) with three small models in
`examples/models/`. Each tab defines the complete study. Use the Python
helper or preview the YAML selection with `conduct --list-models` before running it.

#### Find and select models

| Recipe | What you'll do |
| --- | --- |
| [Search multiple directories](cookbook/suites/discovery.md) | Inspect two catalogues without launching tasks. Try depth limits, overlapping search roots and exclusions. |
| [Combine names and keywords](cookbook/suites/filters.md) | Keep a baseline alongside fine production models using AND and OR. |

#### Inputs and results

| Recipe | What you'll do |
| --- | --- |
| [External data](cookbook/suites/external.md) | Read a grid from a separate data directory using a mapping in `model.yaml`. |
| [Files between model tasks](cookbook/suites/pipeline.md) | Reuse one producer address and double each model's cell count independently. |
| [Pause and combine results](cookbook/suites/restart.md) | Check two models before resuming the study to compute their total. |

<a id="slurm-arrays"></a>

## Run on Slurm

[Minimise a response](cookbook/slurm/iteration.md) with a Slurm solver and
local analysis inside an iterator.

[Preview a Slurm array](cookbook/slurm/arrays.md) and see how ready
siblings share a submission with a fixed index map.

Use the [Slurm pilot guide](../guides/slurm.md) to prepare a shared workspace,
submit jobs and inspect scheduler evidence.

<a id="run-history-and-recovery"></a>

## Recover or reuse work

| Recipe | What you'll do |
| --- | --- |
| [Pause and resume](cookbook/restart.md) | Check the grid before launching a solve in the same run. |
| [Retry from a checkpoint](cookbook/runs/retry.md) | Continue a failed solver in a fresh workspace and inspect both attempts. |
| [Fork from a verified result](cookbook/runs/fork.md) | Rerun the solver in a new workspace using a previously generated mesh. |
| [Continue a simulation from a result ID](cookbook/runs/results.md) | Advance a checkpoint and append frames across three independent runs. |
| [Archive verified outputs](cookbook/runs/archive.md) | Save a summary and a full backup of the same calculation. |
| [Schedule an archive step](cookbook/runs/archive-step.md) | Archive verified outputs while another task reads them. |
| [Separate SQLite file](cookbook/runs/database.md) | Store run history on a local disk and reopen it through the run directory. |

Use the [run recovery guide](../guides/recovery.md) to choose the right action
for a paused, failed or interrupted run.
