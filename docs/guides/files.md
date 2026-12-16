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

Python resolves an external source relative to the current directory when you construct the input. In [YAML](../examples/yaml.md), the base directory belongs to the file that supplied the value. Both forms stage the input in the step's directory. A workflow stages its own inputs once, before its children start.

| Mode | What the command sees | When to use it |
| --- | --- | --- |
| `copy` (default) | A private copy of the file or directory | The program may edit the input or needs its own working copy. |
| `link` | A symbolic link to the source | The source stays available and the program only reads it. |

!!! warning "A symbolic link allows writes"
    Treat linked inputs as read-only. A command that writes through the link can change the original file. The launcher runs trusted Bash commands with your permissions. Use a copy if the program may write to its inputs.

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
| `contains` | A file contains this exact UTF-8 substring. Use a distinctive completion message. |
| `fresh=True` | The modification time is at least the recorded start time after staging. Copying an older file with preserved timestamps can fail this check. |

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
