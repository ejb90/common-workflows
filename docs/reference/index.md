# Python API

Import these names from `common_workflows`. The examples use [pathlib.Path](https://docs.python.org/3/library/pathlib.html) for directories and file names. Start with the [examples](../examples/cookbook.md) for complete workflows.

## Workflow models and validation

- [Define the tree](models.md#define-the-tree){ #define-the-tree }
    - [`Step`](models.md#common_workflows.Step){ #common_workflows.Step }
    - [`Task`](models.md#common_workflows.Task){ #common_workflows.Task }
    - [`Workflow`](models.md#common_workflows.Workflow){ #common_workflows.Workflow }
    - [`Database`](models.md#common_workflows.Database){ #common_workflows.Database }
    - [`BashScheduler`](models.md#common_workflows.BashScheduler){ #common_workflows.BashScheduler }
    - [`SlurmScheduler`](models.md#common_workflows.SlurmScheduler){ #common_workflows.SlurmScheduler }
- [Declare file contracts](models.md#declare-file-contracts){ #declare-file-contracts }
    - [Python 3.14 template strings](models.md#python-314-template-strings){ #python-314-template-strings }
    - [`Input`](models.md#common_workflows.Input){ #common_workflows.Input }
    - [`Output`](models.md#common_workflows.Output){ #common_workflows.Output }
    - [`MtimeCheck`](models.md#common_workflows.MtimeCheck){ #common_workflows.MtimeCheck }
- [Load and validate](models.md#load-and-validate){ #load-and-validate }
    - [`load_spec`](models.md#common_workflows.load_spec){ #common_workflows.load_spec }
    - [`resolve`](models.md#common_workflows.resolve){ #common_workflows.resolve }

## Workflow helpers

- [Expand a task with parameters](helpers.md#expand-a-task-with-parameters){ #expand-a-task-with-parameters }
    - [Keep related settings together](helpers.md#keep-related-settings-together){ #keep-related-settings-together }
- [Run a parameter grid](helpers.md#run-a-parameter-grid){ #run-a-parameter-grid }
- [Run a suite of models](helpers.md#run-a-suite-of-models){ #run-a-suite-of-models }
    - [Discovery and selection](helpers.md#discovery-and-selection){ #discovery-and-selection }
    - [External model inputs](helpers.md#external-model-inputs){ #external-model-inputs }
    - [Building and running](helpers.md#building-and-running){ #building-and-running }

## Run operations

- [Run and inspect](runs.md#run-and-inspect){ #run-and-inspect }
    - [`conduct`](runs.md#common_workflows.conduct){ #common_workflows.conduct }
    - [`Run`](runs.md#common_workflows.Run){ #common_workflows.Run }
    - [`inspect_run`](runs.md#common_workflows.inspect_run){ #common_workflows.inspect_run }
- [Task attempts](runs.md#task-attempts){ #task-attempts }
    - [`Retry`](runs.md#common_workflows.Retry){ #common_workflows.Retry }
    - [`RetryOn`](runs.md#common_workflows.RetryOn){ #common_workflows.RetryOn }
    - [`CheckpointInput`](runs.md#common_workflows.CheckpointInput){ #common_workflows.CheckpointInput }
    - [`attempts`](runs.md#common_workflows.attempts){ #common_workflows.attempts }
    - [`retry`](runs.md#common_workflows.retry){ #common_workflows.retry }
- [Diagnose and export](runs.md#diagnose-and-export){ #diagnose-and-export }
    - [`diagnose`](runs.md#common_workflows.diagnose){ #common_workflows.diagnose }
    - [`export_diagnostics`](runs.md#common_workflows.export_diagnostics){ #common_workflows.export_diagnostics }
- [Control a run](runs.md#control-a-run){ #control-a-run }
    - [`resume`](runs.md#common_workflows.resume){ #common_workflows.resume }
    - [`cancel`](runs.md#common_workflows.cancel){ #common_workflows.cancel }
    - [`reconcile`](runs.md#common_workflows.reconcile){ #common_workflows.reconcile }

## Results and archives

- [Simulation results](results.md#simulation-results){ #simulation-results }
    - [`Result`](results.md#common_workflows.Result){ #common_workflows.Result }
    - [`Restart`](results.md#common_workflows.Restart){ #common_workflows.Restart }
    - [`SimulationResult`](results.md#common_workflows.SimulationResult){ #common_workflows.SimulationResult }
    - [`Artifact`](results.md#common_workflows.Artifact){ #common_workflows.Artifact }
    - [`ResultStore`](results.md#common_workflows.ResultStore){ #common_workflows.ResultStore }
    - [`LocalResultStore`](results.md#common_workflows.LocalResultStore){ #common_workflows.LocalResultStore }
- [Schedule an archive task](results.md#schedule-an-archive-task){ #schedule-an-archive-task }
- [Archive a stored result](results.md#archive-a-stored-result){ #archive-a-stored-result }
