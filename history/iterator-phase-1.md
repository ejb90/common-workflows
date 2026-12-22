# Iterator definitions and decisions

[Iteration](../docs/concepts/iteration.md) documents the Python and YAML
definitions and the manual decision loop. The iterator selects parameters.
The body converts them into the solver's native inputs. An analysis task
converts native outputs to named measurements. This lets a search change
strategies without changing simulation scripts. When geometry is fixed,
a future runner can reuse a mesh produced upstream.

A single task or serial or parallel workflow can serve as the body. Relative
producer references stay independent of future evaluation addresses. Candidate
staging writes a private copy per requesting task. Observation reading requires
the producer workspace and a trusted SHA-256 digest. In phase 1 callers supplied
that evidence and drove the loop manually. [Phase 2](iterator-phase-2.md)
added automatic local scheduling and evidence handoff.

## Acceptance evidence

- Bisection of a squared response at target 9 on [0, 4] proposes 0, 4, 2
  and 3. The fourth evaluation converges even with a budget of four. The
  documented mesh, code and analysis commands ran manually with this sequence.
- Golden-section tests cover a quadratic, ties, boundary minima and finite
  precision. The best sample identifies the evaluation to retain.
- Regression checks cover equivalent Python and YAML definitions, state JSON
  round trips, changed files, malformed observations, conflicting destinations,
  nested producer references and rejected execution.
- Ruff, ty and strict MkDocs passed. An isolated wheel ran the documented
  manual search and created a database for an ordinary local Bash workflow.
  No live scheduler was involved.
- With GNU timeout 9.12 on PATH and a colour-capable terminal, the locked
  Nox matrix passed 638 tests with two skips each on Python 3.12 and 3.13,
  and 640 on 3.14. After the unused-definition loader fix, all 98 focused
  iterator and specification checks passed on each interpreter.
