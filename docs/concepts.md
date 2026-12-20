# Concepts

A workflow arranges tasks and other workflows into a tree. The runner
stages inputs, executes commands, checks outputs and records decisions in a
local SQLite database.

![From a specification to execution and recorded results](diagrams/overview.svg)

| Concept | Read about |
| --- | --- |
| [Workflows](concepts/workflows.md) | Serial and parallel groups, nesting and addresses |
| [Tasks](concepts/tasks.md) | Commands, working directories and attempts |
| [Inputs](concepts/inputs.md) | Staging external files and results from earlier steps |
| [Outputs](concepts/outputs.md) | Completion checks and artifact evidence |
| [Archives](concepts/archives.md) | Keep verified outputs with checksums and provenance |
| [Parameterisation](concepts/parameterisation.md) | Expand a task into a list of choices |
| [Parameter spaces](concepts/parameter-spaces.md) | Run one task or workflow across a static grid |
| [Model suites](concepts/suites.md) | Apply one workflow across selected model directories |
| [Database access](concepts/database.md) | Where SQLite lives and how processes access it |
| [Mediation and policies](concepts/mediation.md) | How completion releases the next work |
| [Schedulers](concepts/schedulers.md) | Local execution, Slurm jobs and arrays |
| [Runs and restarts](concepts/restarts.md) | Pause, resume and fork a run |

The diagrams describe the current implementation. Planned extensions are
recorded in [the delivery plan](https://github.com/ejb90/common-workflows/blob/main/PLAN.md).
See the [examples](examples/cookbook.md) for complete Python and YAML workflows.
