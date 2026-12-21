# Model suites

A `Suite` discovers model directories, filters the selected models and
runs one copy of a workflow for each selected model. Each model's workflow
has its own workspace and stable address inside the suite. Model metadata
can supply search terms and external file inputs.

A suite is a parallel workflow. Set its concurrency limit and success policy
using the usual workflow settings. A parameter space can live inside the
suite template, so every selected model gets the same fixed grid.

See [suite discovery and selection](../reference/helpers.md#run-a-suite-of-models),
[model suite examples](../examples/cookbook.md#model-suites) and
[the YAML example](../examples/yaml.md#run-a-model-suite).
