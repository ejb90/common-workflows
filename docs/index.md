# common-workflows

Use `common_workflows` to run a sequence of Bash tasks, execute independent cases in parallel and collect their results. Describe the steps in Python or YAML. Each run keeps its own working files, logs and execution history so you can inspect a failure or repeat part of the calculation.

[Get started](quickstart.md){ .md-button .md-button--primary }
[Browse the cookbook](examples/cookbook.md){ .md-button }

## Choose a starting point

| Goal | Guide |
| --- | --- |
| Run a case and check the answer | [Quickstart](quickstart.md) |
| Decide which tasks can run together | [Workflow concepts](concepts.md) |
| Compare Python and YAML workflows | [Workflow cookbook](examples/cookbook.md) |
| Change a case without editing the base file | [YAML composition](examples/yaml.md) |
| Pass a result to the next step and check its contents | [Inputs and outputs](guides/files.md) |
| Understand a failed run or repeat the last stage | [Restart and recovery](guides/recovery.md) |
| Find a command or inspect a run as JSON | [Command line](cli.md) |
| Check a function signature or model field | [Python API](reference/index.md) |

## Where workflows run

The local launcher runs Bash processes on a single Linux or macOS host. It uses SQLite on local disk to coordinate callbacks. Keep the launcher running until the workflow finishes or pauses. After an interruption, use [recovery](guides/recovery.md) to check what completed.

!!! warning "Trusted commands"
    A workflow runs with your permissions. Review scripts and input paths before execution, including commands inherited from YAML files. Keep literal credentials out of specifications, scripts and logs.

The current release supports a fixed tree of tasks. Cluster submission, multi-host execution and creating new steps from a running task are outside its scope.
