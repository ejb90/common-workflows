# Inputs

An `Input` stages a file or directory before a task starts. A workflow
stages its own inputs once before releasing children.

![An external source or earlier producer is staged into a step](../diagrams/input.svg)

| Field | Current behaviour |
| --- | --- |
| `source` | External path, or path relative to a named producer's directory |
| `producer` | Optional full occurrence address of an earlier step |
| `destination` | Relative path in the receiving step, defaulting to the source name for a single input |
| `mode` | `copy` for a private copy or `link` for a symbolic link |
| `glob` | Expand an external source pattern and stage each match by basename into the destination directory |
| `source_template` | Substitute the resolved step path or occurrence address into an external source at staging time |
| `permissions`, `owner`, `group` | Set mode or ownership on each staged copy |

External sources may already be absolute. Python resolves relative external
sources against the current directory. YAML resolves them against the file
that supplied the value. Destinations must stay inside the step directory.

A producer must declare the file or a containing directory as an output.
It must be guaranteed to finish before the consumer starts. Parallel
siblings cannot depend on each other. Staging fails if the producer failed.

Links can be written through by a command. Treat them as read only and use
copies for programs that modify their inputs. The runner records content
hashes and rejects links and special files inside input trees.

See the [file contract example](../examples/cookbook/file-contracts.md) for input option
combinations and the [file guide](../guides/files.md) for glob rules, destination conflicts
and examples of setting copy permissions and ownership.
