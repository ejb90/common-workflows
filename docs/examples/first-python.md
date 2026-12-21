# Run a task from Python

After [setting up the checkout](../quickstart.md), save this as `first.py` and run `uv run python first.py`. It creates a task, tells the launcher which output to check and reads the result from the run's working directory.

```python
from pathlib import Path

from common_workflows import Output, Task, Workflow, conduct

square = Task(
    name="square",
    commands=["x=3", 'echo "$((x * x))" > square.txt'],
    outputs=[Output(path=Path("square.txt"), min_size=1)],
)
run = conduct(Workflow(name="first", tasks=[square]))
print(run.status, run.directory)
assert run.status == "succeeded"

answer = run.directory / "work/first/square/square.txt"
print(answer.read_text().strip())
assert answer.read_text().strip() == "9"
```

Both commands run in the same Bash session, so the second can use `x`. With no directory argument, `conduct` chooses a unique path under `.common-workflows/`. The output check confirms that the file has content. The Python assertion checks the numerical result.
