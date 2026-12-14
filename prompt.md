Let's refresh the entire code base. Make a branch, then develop a plan for the following tool. Do not write any actual code, but capture your plan in a planning document.

Build a workflow orchestration tool in python, targeting 3.12-3.14. The tool will orchestrate workflows of tasks (which themselves can be sub-workflows). A given workflow will be either serial (jobs in the workflow run sequentially, depending on whether the step before successfully finished) or parallel (all the jobs simulate at the same time). The workflow will NOT generate a DAG. The code should work with jobs working with bash or with slurm/another scheduler for HPC jobs. It will build a bash script (or a slurm JCF), which at the end calls a mediation script, which will decide what to do next in the workflow - if the task fails, user may select to stop the workflow at that point. The workflow ideally would not use a monitor daemon - the mediation should happen on-node, checking against other jobs. Each of the jobs can return their state to a database, which all the other jobs check. The database should be (somewhat) robust to multiple tasks trying to write at the same time. 

I think there are several core concepts/objects:

1. A `Scheduler` object (which may have multiple sub-types, such as Bash/Fish/Slurm/MOAB/etc.), which contains the scheduler information. Factories to validate the resources it asks for and to fill in missing data from a closed set of equations would be useful. Integration with slurm arrays or something similar is beneficial. Wallclocks should be any of float/int/datetime.timedelta/str.
2. A `Step` object. This is an abstract base class which tasks and workflows should be built upon. This should have several attributes.
    a. A `name`.
    b. A unique id.
    c. A `path` - where to run the step.
    d. A `commands` list of strings - what actual lines will be executed in the bash/fish/slurm job.
    e. An `inputs` list - a list of `Input` objects to copy/link into the task's directory before it executes.
    f. An `output` list - a list of `Output` objects which the step will produce, with optional attributes which will verify whether the output is "complete". For example, if an `Output` is a file, it may contain a specific string. If it may just need to exist, it may need a specific modtime, etc.
    g. a `scheduler` which points to a specific `Scheduler` above which defines resources on which to perform said work.
3. A `Task` object. This is just a unit of work (this might end up just being the `Step`).
4. A `Workflow` object. is also a type of step, which also has the following attributes:
    a. A list of `tasks` which may be tasks or other (sub-)workfows.
    b. An attribute for whether the workflow is parallel/serial.
    c. An attribute for whether the workflow is considered a success whether NONE, ONE or ALL tasks in the task list finish.
    d. The ability to start/stop from a given step in the workflow by refercing a previous workflow stored somewhere.
5. A series of `helper` classes. These are types of workflows which are commonly used and so provide easy set up.
    a. A `suite` - Perform the same step/workflow N times with different inputs.
    b. A `parametrisation` - Perform a step/workflow whilst varing inputs/commands/etc. across an uncertainty space.
    c. An `iterator` - Perform the same step 1-N times, varying input, until some set of criteria is met.
6. A `Mediator`. This takes a given step, walks through the family tree, and sees which step is needed. 
    a. The trivial case: A two-task, linear workflow. Task 1 finishes, mediates, checks with it's parent, finds it has to submit the next sibling in the chain
    b. A more complex case: A two-task, linear workflow, where the first task is itself a workflow, which consists of two tasks. When the second task of the first sub-workflow finishes and mediates, it needs to recognise it is finished, it's parent workflow is finished, but it's grandparent workflow has to move onto step two.
7. A YAML specification reader (see below).


The main input should be python. I call this a "specification" for the workflow, something like:

```
from common_workflows import conduct
from common_workflows.scheduler.model import SlurmScheduler as Scheduler
from common_workflows.task.model import Task
from common_workflows.scheduler.model import Workflow

scheduler1 = Scheduler(name="mesh", nodes=1, wallclock=600)
scheduler2 = Scheduler(name="code", nodes=2, wallclock=6400)
task1 = Task(
    name="mesh",
    commands=["module load gmsh", "gmsh mesh.in"],
    scheduler=scheduler1,
)
task2 = Task(
    name="mesh",
    commands=["module load ucns3d", "srun ./uncsn3d_p"],
    scheduler=scheduler2,
)

wf = Workflow(name="example", tasks=[task1, task2])

conduct(wf)
```

Many simple workflows should also be describable via a simpler YAML interace. These should be able to be read in by the CLI and executed. They should be able to be composited and overwrite each other logically. Something like:

```
schedulers:
    mesh:
        nodes: 1
        wallclock: 600
    code:
        nodes: 2
        wallclock: 6400

tasks:
    mesh:
        commands:
            - "module load gmsh"
            - " gmsh mesh.in"
        scheduler: "mesh"
    code:
        commands:
            - "module load ucns3d"
            - "srun ./ucns2d_p"
        scheduler: "code"

workflow:
    tasks:
        - "mesh"
        - "code"

```

I envision general structure of the code could be as follows, based on a previous prototype which is not available here:

├── cli.py
├── conduct.py
├── daemon.py
├── database.py
├── helper
│   ├── iteration.py
│   ├── parametrisation.py
│   └── suite.py
├── mediation
├── scheduler
├── specification_reader
│   ├── read_helpers.py
│   ├── read_schedulers.py
│   ├── read_tasks.py
│   └── read_workflow.py
├── step
│   ├── build.py
│   ├── model.py
│   ├── persistence.py
│   └── render.py
├── task
│   └── model.py
├── viz
└── workflow
    ├── build.py
    ├── model.py
    ├── persistence.py
    └── render.py

I think the CLI needs a main command and some sub-commands: 
* `common-workflows conduct`: conduct a workflow
* `common-workflows mediate`: mediate a step
* `common-workflows viz`: show a workflow in various manners

Use best practice coding, testing, and packages (e.g. use click for CLI, use rich for viz output, a sensible database/python package to interact with it which can be used locally BUT gives us the option later on to expand a remote, fully parallel database).

I think there are a big conceptual/architectural questions, but I am open to discussion on any point if you think it is a bad idea or will lead to future problems. This concept is heavily cribbed off a previous set of code.

1. Is a database the way to do this?
2. Is mediation inside the job and not a daemon a good idea?
3. Is not having a fixed DAG a recipe for disaster?
4. If not, how to we validate the data, build the tree on the fly.
5. How do we fill in things which are not known at the start. For example, say I have two tasks in a workflow. Task 1 finds out I need to run N new tasks. How do I mediate to that?