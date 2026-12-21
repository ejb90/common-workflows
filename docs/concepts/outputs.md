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
| `max_size` | File has at most this many bytes |
| `exact_size` | File has exactly this many bytes |
| `contains`, `contains_rule` | File contains one UTF-8 substring or matches all or any strings in a list |
| `search_from_end`, `tail_bytes` | Search backward or limit the search to the end of the file |
| `fresh` | Modification time is at or after the recorded start |
| `mtime` | Modification time compares against an explicit Unix timestamp in nanoseconds |

Checks record content hashes for reuse. Hashing reads the full file,
including files in declared directories. The text check searches in chunks
with bounded memory, including matches across chunk boundaries. Full hashing
still costs a complete read.

An output check can fail even when the command exits zero. Inspect both
the exit code and the verification detail. The [file contract example](../examples/cookbook/file-contracts.md)
combines size, text and timestamp checks. The [failure example](../examples/cookbook/checks.md)
shows how to diagnose a missing completion marker.

Use [published results](results.md) to reuse verified files by ID in another run.
Use [archives](archives.md) to package verified outputs for storage.
