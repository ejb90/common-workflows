# Inputs and outputs

Declare every file that another step needs or that you intend to reuse after a restart. An `Input` stages a source before the step starts. An `Output` describes a result the step must leave behind. A command can exit successfully and still fail its task if a required result is missing or incomplete.

![External paths and earlier outputs are staged into a step directory](../diagrams/input.svg)

## Stage an external file

Suppose your solver expects `config/size.txt` in its working directory. Give the input a `destination` to create the parent directory and rename the file during staging. Without a destination, the file keeps its original name.

```python
from pathlib import Path

import common_workflows as cw

source = Path("cells.txt")
source.write_text("12\n")

square = cw.Task(
    name="square",
    inputs=[cw.Input(source=source, destination=Path("config/size.txt"))],
    commands=[
        "read -r n < config/size.txt",
        'echo "$((n * n))" > count.txt',
    ],
    outputs=[cw.Output(path=Path("count.txt"), min_size=1)],
)
run = cw.conduct(cw.Workflow(name="grid", tasks=[square]))
assert run.status == "succeeded"
work = run.directory / "work/grid/square"
assert (work / "count.txt").read_text().strip() == "144"
assert (work / "config/size.txt").read_text() == source.read_text()
```

External sources accept absolute paths. Python resolves relative sources against the current directory when you construct the input. In [YAML](../examples/yaml.md), the base directory belongs to the file that supplied the value. Both forms stage the input in the step's directory. A workflow stages its own inputs once, before its children start.

| Mode | What the command sees | When to use it |
| --- | --- | --- |
| `copy` (default) | A private copy of the file or directory | The program may edit the input or needs its own working copy. |
| `link` | A symbolic link to the source | The source stays available and the program only reads it. |

!!! warning "A symbolic link allows writes"
    Treat linked inputs as read-only. A command that writes through the link can change the original file. The launcher runs trusted Bash commands with your permissions. Use a copy if the program may write to its inputs.

## Stage matching files and set copy metadata

Set `glob=True` in Python or `glob: true` in YAML to expand an external source.
Quote the YAML pattern, for example `"samples/**/*.txt"`. Patterns are case-sensitive
and support `*`, `?`, bracket expressions and a whole `**` component for recursion.
Dotfiles require a pattern component that starts with `.`. Expansion skips symbolic
links when descending directories and rejects symbolic links as matched artifacts.
The literal prefix follows the same source resolution rules as an ordinary external input.

Matches are sorted by source path and keep their basenames. For a glob,
`destination` is a receiving directory and defaults to the step directory.
Staging fails if there are no matches, two destinations overlap, or a match
would overlap an output or child directory. Matches are expanded at staging
time and checked again when validating a fork.

For a reusable step, set `source_template=True` in Python or
`source_template: true` in YAML. An external source such as
`"samples/{step_path}/*.txt"` uses the step's resolved workspace-relative
directory. Use `{step_address}` to use its occurrence address instead.
The placeholders must occupy full path components and precede any wildcard.
Keep the braces literal in Python. The runner substitutes the occurrence
values and expands the glob just before staging. The external base directory
still comes from the Python construction directory or the declaring YAML file.

Copies support `permissions`, `owner` and `group`. Use a quoted octal string
such as `"0640"` in YAML or an octal string or integer such as `0o640` in Python.
Ownership accepts user and group names or numeric IDs on the submission host.
These settings apply to the copied file or to the top-level copied directory.
Descendants keep their normal copy metadata. A failed metadata change fails
staging. Links cannot specify these settings.

See [the Python and YAML recipe](../examples/cookbook/file-contracts.md) for a runnable example.

## Pass a result to another task

A producer is identified by its full step address. The source is relative to the producer's working directory. Here the producer's key is `prepare` and its directory is `raw`. Moving the directory does not change the address `case/prepare`.

```python
from pathlib import Path

import common_workflows as cw

prepare = cw.Task(
    name="Prepare samples",
    key="prepare",
    path=Path("raw"),
    commands=["mkdir samples", "echo 21 > samples/value.txt"],
    outputs=[cw.Output(path=Path("samples"), kind="directory")],
)
double = cw.Task(
    name="double",
    inputs=[
        cw.Input(
            producer="case/prepare",
            source=Path("samples/value.txt"),
            destination=Path("value"),
            mode="link",
        )
    ],
    commands=["read -r n < value", 'echo "$((2 * n))" > answer'],
    outputs=[cw.Output(path=Path("answer"), contains="42")],
)
workflow = cw.Workflow(name="case", tasks=[prepare, double])
assert cw.resolve(workflow)["case/prepare"].path == Path("case/raw")

run = cw.conduct(workflow)
assert run.status == "succeeded"
work = run.directory / "work/case"
assert (work / "double/value").samefile(work / "raw/samples/value.txt")
assert (work / "double/answer").read_text().strip() == "42"
```

The producer must declare the requested file or a containing directory with `kind="directory"`. It must also be guaranteed to finish before the consumer starts. Two parallel siblings cannot consume each other's results. To combine parallel outputs, place the consumer **after the parallel group** in a serial workflow. The [YAML example](../examples/yaml.md) does this for two squares.

Even if the group continues after a failure, staging fails when a named producer did not succeed. This prevents a partial file from a failed command reaching the consumer.

## Choose a completion check

The launcher checks task outputs after a zero exit code. A workflow can also declare outputs relative to its own directory, for example `Path("double/answer")` in the previous workflow. Those checks run once the children meet the workflow's success rule.

| Option | Requirement |
| --- | --- |
| `path` | The result exists at this relative path. |
| `kind` | A regular file by default. Choose `"directory"` for a directory or `"any"` for either. |
| `min_size` | A file contains at least this many bytes. Use `1` to reject empty files. |
| `max_size` | A file contains at most this many bytes. Combine with `min_size` for an inclusive range. |
| `exact_size` | A file contains exactly this many bytes. Use on its own or alongside text and time checks. |
| `contains` | A file contains a UTF-8 substring or matches a list of nonempty substrings. An empty list is invalid. |
| `contains_rule` | `"all"` (default) requires every substring. `"any"` requires at least one. |
| `search_from_end` | Read chunks from the end of the file to find late completion messages sooner. |
| `tail_bytes` | Search only this many final bytes, starting from the end. A match must fit entirely in the window. |
| `fresh=True` | The modification time is at least the recorded start time after staging. Copying an older file with preserved timestamps can fail this check. |
| `mtime` | Compare the file or directory's modification time with `timestamp_ns`, an integer Unix timestamp in nanoseconds. Operators are `lt`, `le`, `eq`, `ge` and `gt`. |

Text search reads fixed-size chunks and retains enough bytes to match strings across
chunk boundaries. A successful check still reads the entire artifact for its content hash.

A completion message can catch a program that returned zero after writing a partial report. Inspect the exit code and verification detail separately.

```python
from pathlib import Path

import common_workflows as cw

solve = cw.Task(
    name="solve",
    commands=["echo 'iteration 1' > solver.log"],
    outputs=[cw.Output(path=Path("solver.log"), contains="FINISHED")],
)
run = cw.conduct(cw.Workflow(name="case", tasks=[solve]))
step = cw.inspect_run(run.directory)["steps"]["case/solve"]
assert run.status == "failed"
assert step["exit_code"] == 0
assert "FINISHED" in step["detail"]
```

## Keep results reusable

- Use distinct relative paths for inputs and outputs. Avoid absolute destinations, `..` components and directories nested under another destination in the same step.
- Keep symbolic links and special files out of declared output trees and input directory contents. File checks reject them.
- Expect the launcher to read the contents of declared files to compute SHA-256 digests. Directory digests include descendant names and contents. Declaring a whole results directory includes the cost of reading every file, including logs.
- Keep original input sources and declared results available and unchanged. A [fork](recovery.md#fork-from-a-step) copies the declared results of reused steps. Scratch files outside those results stay in the original run.

## Archive outputs

Use `archive` on a task or workflow to keep a copy of its verified outputs.
In Python, pass one `Archive` or a list. In YAML, define destinations in the
top-level `archives` mapping and refer to them by name on the step, for
example `archive: backup` or `archive: [summary, backup]`.

Set `outputs` on an archive to select paths from the step's declared
outputs. Omit it to include all declared outputs. Relative destinations
start in the directory where you invoke the runner. For Slurm, choose a
destination writable from the submission host. Keep it separate from the
run directory, database and shared workspace.

The runner publishes each archive at the end of output verification.
A publication failure prevents the step from succeeding. Each
`<destination>/<run_id>/<step_address>/<attempt>/<name>/` contains a
`manifest.json` and a `files/` tree preserving the relative output paths.
Use `common-workflows diagnose DIRECTORY --step ADDRESS` to find the published
paths. The runner verifies each copy before publishing it by directory rename.
If a later archive fails, earlier copies remain available. The failure reason
is `archive_failed` and an output verification retry policy will not rerun the
command. A fork reuses successful prerequisites without archiving them again.

See [Archive verified outputs](../examples/cookbook/runs/archive.md) for
a full backup and a smaller summary from the same task.

### Schedule a separate archive task

Use `archive_from` with a full producer address and supply one or more
`archive` profiles. The workflow must guarantee that the producer finishes
first. Profiles select paths from the producer's declared outputs. The
archive task uses ordinary scheduler and retry settings and reports its
archive paths in its own diagnostics.

See the [Python and YAML archive step](../examples/cookbook/runs/archive-step.md)
and [Slurm worker requirements](slurm.md#run-an-archive-step-on-slurm).
