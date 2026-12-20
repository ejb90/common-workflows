# common-workflows

Part of the Common Tools suite. [common-tools](https://ejb90.github.io/common-tools/) · [common-analysis](https://ejb90.github.io/common-analysis/) · [common-models](https://ejb90.github.io/common-models/) · [common-qa](https://ejb90.github.io/common-qa/) · [common-workflows](https://ejb90.github.io/common-workflows/)

Use `common_workflows` to run a sequence of Bash tasks, execute independent cases in parallel and collect their results. Describe the steps in Python or YAML. Each run keeps its own working files, logs and execution history so you can inspect a failure or repeat part of the calculation.

[Get started](quickstart.md){ .md-button .md-button--primary }
[Browse examples](examples/cookbook.md){ .md-button }

## Choose a starting point

| Goal | Guide |
| --- | --- |
| Run a case and check the answer | [Quickstart](quickstart.md) |
| Decide which tasks can run together | [Workflow concepts](concepts.md) |
| Compare Python and YAML workflows | [Examples](examples/cookbook.md) |
| Run one workflow across a catalogue of models | [Model suite examples](examples/cookbook.md#model-suites) |
| Change a case without editing the base file | [YAML composition](examples/yaml.md) |
| Pass a result to the next step and check its contents | [Inputs and outputs](guides/files.md) |
| Understand a failed run or repeat the last stage | [Restart and recovery](guides/recovery.md) |
| Preview a Slurm array and collect results | [Slurm pilot](guides/slurm.md) |
| Find a command or inspect a run as JSON | [Command line](cli.md) |
| Check a function signature or model field | [Python API](reference/index.md) |

## Where workflows run

The local launcher runs Bash processes on a single Linux or macOS host. It uses SQLite on local disk to coordinate callbacks. Keep the launcher running until the workflow finishes or pauses. After an interruption, use [recovery](guides/recovery.md) to check what completed.

!!! warning "Trusted commands"
    A workflow runs with your permissions. Review scripts and input paths before execution, including commands inherited from YAML files. Keep literal credentials out of specifications, scripts and logs.

The [Slurm pilot](guides/slurm.md) submits jobs and arrays from one host. Compute nodes exchange files through shared storage. Run `reconcile --apply` on the submission host to advance the workflow. This path still needs live cluster validation. Both backends use a fixed tree of steps.
