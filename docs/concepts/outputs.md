# Outputs

An `Output` declares a result relative to a step's working directory.
Task outputs are checked after a zero exit. Workflow outputs are checked
when the children settle under the workflow's success policy.

![A zero exit leads to output checks and recorded evidence](../diagrams/output.svg)

| Field | Current check |
| --- | --- |
| `path` | Result exists at the relative path |
| `kind` | File, directory or either |
| `min_size` | File has at least this many bytes |
| `contains` | File contains one UTF-8 substring |
| `fresh` | Modification time is at or after the recorded start |

Checks record content hashes for reuse. Hashing reads the full file,
including files in declared directories. The text check searches in chunks
with bounded memory, including matches across chunk boundaries. Full hashing
still costs a complete read. Searches from the end, lists of strings and
exact size or modification time checks are planned.

An output check can fail even when the command exits zero. Inspect both
the exit code and the verification detail. See [output checks](../examples/cookbook/checks.md).
