# Concepts

A workflow arranges tasks into a tree. The runner stages files, executes commands,
checks outputs and records each run in SQLite.

![From a specification to execution and recorded results](diagrams/overview.svg)

## Basics

- [Steps, tasks, and workflows](concepts/workflows.md) explains serial and parallel groups, reusable definitions and stable step addresses.
- [Tasks and attempts](concepts/tasks.md) covers Bash commands and working directories.
- [Runs and restarts](concepts/restarts.md) distinguishes pausing, retrying and forking.

## Step and run settings

- [Inputs](concepts/inputs.md) explains how files reach a step. [Outputs](concepts/outputs.md) explains how the runner verifies its work.
- [Schedulers](concepts/schedulers.md) covers local execution, Slurm jobs and arrays.
- [Execution policies](concepts/mediation.md) determine which work can start and when a group succeeds.
- [Published results](concepts/results.md) let later runs reuse verified files by ID. [Archives](concepts/archives.md) preserve outputs in a separate location.
- [Run database](concepts/database.md) covers SQLite, which records what happened in each run.

## Workflow helpers

- [Model suites](concepts/suites.md) apply one workflow across selected model directories.
- [Parameter choices](concepts/parameterisation.md) build cases from an explicit list. [Parameter grids](concepts/parameter-spaces.md) combine named axes.

See [Examples](examples/cookbook.md) for complete Python and YAML workflows.
