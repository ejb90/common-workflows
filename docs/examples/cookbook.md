# Examples

Choose a recipe by what needs to finish before the next task can start. Each page has **Python** and **YAML** tabs for the same workflow. Switch languages to compare the definitions. Your selection follows you between recipes.

## Arrange the work

| If you need to… | Recipe | Example |
| --- | --- | --- |
| Pass one task’s output to the next | [Serial pipelines](cookbook/serial.md) | Stage a cell count under a new filename |
| Limit how many cases run at once | [Independent parallel tasks](cookbook/parallel.md) | Run three grids with two active slots |
| Let each case advance at its own pace | [Nested workflows](cookbook/nested.md) | Mesh and solve independently for each grid |
| Wait for every case before combining files | [Collect parallel results](cookbook/join.md) | Add cell counts from two branches |

## Control and check a run

| If you need to… | Recipe | Example |
| --- | --- | --- |
| Give one task different time limits | [Reusable tasks and timeouts](cookbook/reuse.md) | Preview a short test and a full run |
| Keep useful results after a failure | [Partial success](cookbook/partial.md) | Select a residual from a successful case |
| Reject incomplete output even after a zero exit | [Output checks and failure](cookbook/checks.md) | Skip publication when a convergence marker is missing |
| Stage matching inputs and check the report | [Stage and check files](cookbook/file-contracts.md) | Combine samples and look for a completion marker at the end |
| Inspect an intermediate file before continuing | [Pause and resume](cookbook/restart.md) | Check the grid before launching a solve |

## Run a recipe

Start from the checkout root with the [quickstart environment](../quickstart.md). Each recipe is independent and uses local Bash. The Python examples choose a fresh directory under `.common-workflows/`. The YAML commands use named directories under `runs/`. For a repeat run, choose a fresh directory and update the inspection commands to match.

See [workflow concepts](../concepts.md) for the rules behind the examples or [YAML composition](yaml.md) to vary a recipe across files.
