"""Operator commands for local and Slurm runs."""

import json
import logging
import os
import re
import sys
from pathlib import Path
from typing import Any, Literal

import rich_click as click
from rich.console import Console
from rich.text import Text
from sqlalchemy.exc import SQLAlchemyError

from . import api, batch, iteration, local, slurm
from .archive_cli import register as _register_archive
from .diagnostics import diagnose, export_diagnostics, render_report
from .engine import Steps
from .history import all_attempts
from .models import (
    ArchiveMetadata,
    Database,
    Iterator,
    SlurmScheduler,
    Task,
    _definition,
    resolve,
    warnings_for,
)
from .specification import SpecificationMetadata, SuiteFilters, load_spec
from .store import Store
from .viz import load_view, render_steps
from .viz_filter import COLUMNS

click.rich_click.TEXT_MARKUP = None
click.rich_click.SHOW_ARGUMENTS = True
click.rich_click.GROUP_ARGUMENTS_OPTIONS = True

_STATE_STYLES = {
    "succeeded": "green",
    "running": "cyan",
    "paused": "yellow",
    "pending": "yellow",
    "failed": "bold red",
    "skipped": "yellow",
    "cancelled": "magenta",
}


def _human(value: str, *, err: bool = False) -> None:
    """Print operator text with restrained styling and no markup interpolation."""
    no_color = bool(os.getenv("NO_COLOR"))
    force_color = os.getenv("FORCE_COLOR") not in {None, "", "0"} and not no_color
    output = Console(
        stderr=err, markup=False, no_color=no_color, force_terminal=force_color or None
    )
    lines = value.splitlines() or [""]
    for line in lines:
        styled = Text(line)
        states = r"(?<!\S)(succeeded|running|paused|pending|failed|skipped|cancelled)(?!\S)"
        for match in re.finditer(states, line, re.IGNORECASE):
            styled.stylize(_STATE_STYLES[match.group().lower()], match.start(), match.end())
        words = line.lstrip().split(maxsplit=1)
        if words:
            first = words[0].lower().rstrip(":")
            if first in {"warning", "preview", "error"}:
                start = len(line) - len(line.lstrip())
                styled.stylize("bold yellow", start, start + len(words[0]))
        output.print(styled, overflow="ignore", soft_wrap=True)


class Commands(click.RichGroup):
    def invoke(self, ctx: click.Context) -> Any:
        try:
            return super().invoke(ctx)
        except (ValueError, OSError, SQLAlchemyError, slurm.SchedulerError) as exc:
            raise click.ClickException(str(exc)) from exc


def _verbosity(ctx: click.Context, param: click.Parameter, value: int) -> None:
    if not value or ctx.resilient_parsing:
        return
    logger = logging.getLogger("common_workflows")
    if "cw_handler" not in ctx.meta:
        previous = logger.level
        handler = logging.StreamHandler()
        handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
        )
        logger.addHandler(handler)
        ctx.meta["cw_handler"] = handler

        def restore() -> None:
            logger.removeHandler(handler)
            logger.setLevel(previous)

        ctx.find_root().call_on_close(restore)
    ctx.meta["cw_verbose"] = ctx.meta.get("cw_verbose", 0) + value
    logger.setLevel(logging.DEBUG if ctx.meta["cw_verbose"] > 1 else logging.INFO)


verbose = click.option(
    "-v",
    "--verbose",
    count=True,
    metavar="",
    callback=_verbosity,
    expose_value=False,
    help="Show progress on stderr. Repeat for debug details.",
)


@click.group(cls=Commands)
@verbose
def main() -> None:
    """Run trusted Bash and Slurm workflows."""


def report(run: api.Run) -> None:
    _human(f"{run.status}  {run.id}  {run.directory}")
    for address, result_id in run.results.items():
        _human(f"result  {address}  {result_id}")
    info = diagnose(run.directory)
    if run.status != "succeeded" or info.counts.get("failed"):
        _human(render_report(info, problems_only=True), err=True)
    if run.status == "running" and any(d.backend == "slurm" for d in info.steps):
        _human("Run reconcile --apply on the submission host to advance the workflow.")
        return
    if run.status not in {"succeeded", "paused"}:
        raise click.ClickException(
            "Run did not succeed. Use diagnose DIRECTORY for saved evidence."
        )


def _archive_identity(value: str | None) -> int | str | None:
    if value is not None and value.isascii() and value.isdecimal():
        return int(value)
    return value


@main.command()
@verbose
@click.argument("result_id", help="ID of a published simulation result.")
@click.option(
    "--result-store",
    required=True,
    type=click.Path(path_type=Path, file_okay=False),
    help="Local store containing the result.",
)
@click.option(
    "--destination",
    required=True,
    type=click.Path(path_type=Path, file_okay=False),
    help="Archive root directory.",
)
@click.option("--artifact", "artifacts", multiple=True, help="Select a named artifact. Repeatable.")
@click.option("--name", default="default", show_default=True, help="Archive profile name.")
@click.option("--compression", type=click.Choice(["gzip"]), help="Write a compressed tar file.")
@click.option("--container-mode", help="Octal permissions for the archive directory or tar file.")
@click.option("--container-owner", help="Owner name or numeric UID for the archive container.")
@click.option("--container-group", help="Group name or numeric GID for the archive container.")
@click.option("--contents-mode", help="Octal permissions for output files.")
@click.option("--contents-directory-mode", help="Octal permissions for output directories.")
@click.option(
    "--contents-owner", help="Owner name or numeric UID for output files and directories."
)
@click.option(
    "--contents-group", help="Group name or numeric GID for output files and directories."
)
def archive_result(
    result_id: str,
    result_store: Path,
    destination: Path,
    artifacts: tuple[str, ...],
    name: str,
    compression: Literal["gzip"] | None,
    container_mode: str | None,
    container_owner: str | None,
    container_group: str | None,
    contents_mode: str | None,
    contents_directory_mode: str | None,
    contents_owner: str | None,
    contents_group: str | None,
) -> None:
    """Archive verified artifacts directly from a stored simulation result."""
    container = ArchiveMetadata(
        mode=container_mode,
        owner=_archive_identity(container_owner),
        group=_archive_identity(container_group),
    )
    contents = ArchiveMetadata(
        mode=contents_mode,
        directory_mode=contents_directory_mode,
        owner=_archive_identity(contents_owner),
        group=_archive_identity(contents_group),
    )
    click.echo(
        api.archive_result(
            result_id,
            result_store=result_store,
            destination=destination,
            artifacts=artifacts or None,
            name=name,
            compression=compression,
            container=container if container.model_dump(exclude_none=True) else None,
            contents=contents if contents.model_dump(exclude_none=True) else None,
        )
    )


jobs_option = click.option(
    "--jobs",
    type=click.IntRange(min=1),
    default=4,
    show_default=True,
    help="Maximum concurrent local actions.",
)
run_arg = click.argument(
    "directory",
    type=click.Path(path_type=Path, exists=True, file_okay=False),
    help="Existing run directory.",
)


def _suite_grids(suites: dict[str, Any], prefix: str = "") -> dict[str, Any]:
    """Map a suite's shared template evidence to its concrete model addresses."""

    def place(root: str, address: str) -> str:
        if not root:
            return address
        _, _, relative = address.partition("/")
        return f"{root}/{relative}" if relative else root

    spaces = {}
    for address, suite in suites.items():
        location = place(prefix, address)
        for model in suite["models"]:
            case = f"{location}/{model['key']}"
            for template, grid in suite.get("template_parameter_spaces", {}).items():
                spaces[place(case, template)] = grid
            spaces.update(_suite_grids(suite["template_suites"], case))
    return spaces


def _grid_preview(spaces: dict[str, Any]) -> dict[str, Any]:
    return {
        address: {
            **grid,
            "count": len(grid["combinations"]),
            "combinations": [
                {**case, "address": f"{address}/{case['key']}"} for case in grid["combinations"]
            ],
        }
        for address, grid in spaces.items()
    }


def _selection_counts(selections: dict[str, Any]) -> dict[str, Any]:
    return {
        address: {
            **selection,
            "count": len(selection["models"]),
            "template_suites": _selection_counts(selection["template_suites"]),
        }
        for address, selection in selections.items()
    }


def _compact_preview(steps: Steps, warnings: list[str], iterators: dict[str, Any]) -> None:
    """Show potential submissions in definition order, before admission or staging."""
    arrays = batch.preview_arrays(steps)
    members = {
        address: f"array {number}[{index}]"
        for number, candidate in enumerate(arrays, 1)
        for index, address in enumerate(candidate["addresses"])
    }
    _human("Submission preview (dry run, nothing submitted)")
    for address, step in steps.items():
        if address in iterators:
            preview = iterators[address]
            strategy = preview["strategy"]
            first = preview["first_candidate"]["parameters"]
            parameter = strategy["parameter"]
            target = f" target={strategy['target']}" if "target" in strategy else ""
            _human(
                f"{address}  {strategy['method']} {parameter} in "
                f"[{strategy['lower']}, {strategy['upper']}]{target} atol={strategy['atol']}"
            )
            _human(f"  First candidate: {parameter}={first[parameter]}  Later candidates unknown")
            _human(
                f"  Up to {preview['max_evaluations']} evaluations, "
                f"{preview['max_task_executions']} task executions before retries"
            )
            for name, scheduler in preview["task_schedulers"].items():
                _human(f"  {name}  {scheduler['backend']} ({scheduler['name']})")
            observation = preview["observation"]
            _human(
                f"  Observe {observation['measurement']} from "
                f"{observation['producer']}/{observation['source']}"
            )
            _human("  Outputs: " + ", ".join(output["path"] for output in preview["outputs"]))
            continue
        if not isinstance(step, Task):
            label: str = step.mode
            if step.max_parallel:
                label += f" (limit {step.max_parallel})"
        elif isinstance(step.scheduler, SlurmScheduler):
            label = f"Slurm {step.scheduler.name}  {members.get(address, 'single job')}"
        else:
            label = "local Bash"
        _human(f"{address}  {label}")
    for number, candidate in enumerate(arrays, 1):
        _human(f"Slurm array {number} candidate  {candidate['argument']}")
    for warning in warnings:
        _human(f"Warning: {warning}")


@main.command()
@verbose
@click.argument(
    "yaml_files",
    nargs=-1,
    type=click.Path(path_type=Path),
    metavar="YAML_FILE...",
    help="YAML layers in order. Equivalent to repeated --spec; do not mix them.",
)
@click.option(
    "--spec",
    multiple=True,
    type=click.Path(path_type=Path),
    help="YAML file to merge in order. Repeat for layers; do not mix with positional YAML files.",
)
@click.option(
    "--python",
    "python_spec",
    metavar="FILE:OBJECT",
    help="Load trusted Python before YAML layers. Executes code even during preview.",
)
@click.option("--database", type=click.Path(path_type=Path), help="New local SQLite file.")
@click.option("--directory", type=click.Path(path_type=Path), help="New run directory.")
@click.option(
    "--shared-directory",
    type=click.Path(path_type=Path),
    help="New shared Slurm workspace, separate from the local run database.",
)
@click.option(
    "--dry-run", is_flag=True, help="Preview selections, expanded steps and scripts as JSON."
)
@click.option(
    "--compact", is_flag=True, help="With --dry-run, show steps and candidate submissions as text."
)
@click.option("--list-models", is_flag=True, help="Show selected suite models without running.")
@click.option(
    "--name",
    "names",
    multiple=True,
    help="Select an exact model name. Repeat to replace the YAML names list.",
)
@click.option(
    "--keyword",
    "keywords",
    multiple=True,
    help="Search model metadata. Repeat to replace the YAML keywords list.",
)
@click.option(
    "--keyword-logic", type=click.Choice(["and", "or"]), help="Require all or any keywords."
)
@click.option(
    "--filter-logic", type=click.Choice(["and", "or"]), help="Combine name and keyword matches."
)
@click.option(
    "--prior",
    type=click.Path(path_type=Path),
    help="Previous run directory to fork from; use with --start-at.",
)
@click.option("--start-at", help="Full step address where a fork begins; use with --prior.")
@click.option("--stop-after", help="Full step address after which the new run pauses.")
@jobs_option
def conduct(
    yaml_files: tuple[Path, ...],
    spec: tuple[Path, ...],
    python_spec: str | None,
    database: Path | None,
    directory: Path | None,
    shared_directory: Path | None,
    dry_run: bool,
    compact: bool,
    list_models: bool,
    names: tuple[str, ...],
    keywords: tuple[str, ...],
    keyword_logic: Literal["and", "or"] | None,
    filter_logic: Literal["and", "or"] | None,
    prior: Path | None,
    start_at: str | None,
    stop_after: str | None,
    jobs: int,
) -> None:
    """Load an optional Python definition, merge YAML layers in order and run the workflow."""
    if compact and not dry_run:
        raise click.UsageError("--compact requires --dry-run")
    if yaml_files and spec:
        raise click.UsageError("Use either positional files or --spec for all layers")
    files = yaml_files or spec
    if not files and python_spec is None:
        raise click.UsageError("Supply a YAML file, --spec or --python FILE:OBJECT")
    logging.getLogger(__name__).info("Resolving %d specification file(s)", len(files))
    filters: SuiteFilters = {}
    if names:
        filters["names"] = list(names)
    if keywords:
        filters["keywords"] = list(keywords)
    if keyword_logic is not None:
        filters["keyword_logic"] = keyword_logic
    if filter_logic is not None:
        filters["filter_logic"] = filter_logic
    metadata = SpecificationMetadata()
    workflow, origins = load_spec(
        *files,
        python=python_spec,
        suite_filters=filters if filters or list_models else None,
        metadata=metadata,
    )
    selections: dict[str, Any] = {}
    spaces: dict[str, Any] = {}
    if list_models or dry_run:
        _definition(workflow, selections, spaces)
        if dry_run:
            spaces.update(_suite_grids(selections))
        selections = _selection_counts(selections)
    if list_models and not dry_run:
        click.echo(json.dumps({"selections": selections}, indent=2))
        return
    if database is not None:
        workflow = workflow.model_copy(update={"database": Database(path=database)})
    if dry_run:
        if workflow.database:
            api.validate_database(workflow.database.path, directory, shared_directory, prior)
        steps = resolve(workflow)
        api.validate_boundaries(steps, start_at, stop_after, prior)
        if prior and start_at:
            api.validate_reuse(Store(prior), steps, start_at)
        iterators = {
            address: iteration.preview(address, step, workflow)
            for address, step in steps.items()
            if isinstance(step, Iterator)
        }
        if compact:
            _compact_preview(steps, warnings_for(workflow), iterators)
            return
        click.echo(
            json.dumps(
                {
                    "workflow": next(iter(steps.values())).model_dump(mode="json"),
                    "origins": origins,
                    **(
                        {
                            "cfg": metadata.cfg,
                            "config_references": metadata.config_references,
                            "attempt_inputs": [
                                {"name": name, "capture": "per_attempt", "status": "provisional"}
                                for name in metadata.attempt_inputs
                            ],
                        }
                        if metadata.has_cfg
                        else {}
                    ),
                    **({"selections": selections} if selections else {}),
                    **({"iterators": iterators} if iterators else {}),
                    **({"parameter_spaces": _grid_preview(spaces)} if spaces else {}),
                    **({"steps": list(steps)} if selections or spaces else {}),
                    "warnings": warnings_for(workflow),
                    "array_candidates": batch.preview_arrays(steps),
                    "slurm": {
                        a: {
                            "sbatch_args": s.scheduler.sbatch_args(),
                            "array": s.scheduler.array,
                            "array_parallelism": s.scheduler.array_parallelism,
                            "max_array_size": s.scheduler.max_array_size,
                        }
                        for a, s in steps.items()
                        if isinstance(s, Task) and isinstance(s.scheduler, SlurmScheduler)
                    },
                    "scripts": {
                        a: batch.render(s) for a, s in steps.items() if isinstance(s, Task)
                    },
                },
                indent=2,
            )
        )
        return
    _human("Executing Bash commands. Only use trusted specifications.", err=True)
    report(
        api.conduct(
            workflow,
            directory=directory,
            shared_directory=shared_directory,
            jobs=jobs,
            prior=prior,
            start_at=start_at,
            stop_after=stop_after,
            origins=origins,
            config=metadata if metadata.has_cfg else None,
        )
    )


@main.command("mediate-slurm", hidden=True)
@verbose
def mediate_slurm() -> None:
    """Accept one Slurm completion notification on the submission host."""
    from .mediation import notify

    click.echo(notify(sys.stdin.readline(65537)))


@main.command()
@verbose
@run_arg
@click.argument("attempt", help="Saved attempt ID whose exit receipt should be consumed.")
def mediate(directory: Path, attempt: str) -> None:
    """Consume an attempt's saved exit receipt."""
    click.echo(local.mediate(Store(directory), attempt))


@main.command()
@verbose
@run_arg
@click.option(
    "--json", "as_json", is_flag=True, help="Print the machine-readable run report as JSON."
)
@click.option("--timeline", is_flag=True, help="Show recorded state transitions in time order.")
@click.option("--attempts", is_flag=True, help="Show every task attempt in the tree or table.")
@click.option("--table", "as_table", is_flag=True, help="Show steps as a table instead of a tree.")
@click.option("--columns", help=f"Comma-separated tree or table columns: {', '.join(COLUMNS)}.")
@click.option(
    "--filter",
    "expression",
    help="Case-sensitive =, !=, contains or excludes. Combine with NOT, AND, OR and parentheses.",
)
@click.option(
    "--config",
    type=click.Path(path_type=Path, exists=True, dir_okay=False),
    help="Read columns and filter from a TOML [viz] table.",
)
def viz(
    directory: Path,
    as_json: bool,
    timeline: bool,
    attempts: bool,
    as_table: bool,
    columns: str | None,
    expression: str | None,
    config: Path | None,
) -> None:
    """Show the state tree, transition history or machine-readable report.

    Tree and table options override COMMON_WORKFLOWS_VIZ_COLUMNS and
    COMMON_WORKFLOWS_VIZ_FILTER, which override the file. Missing values
    fail all comparisons. Quote strings with double quotes to include spaces.
    """
    if as_json or timeline:
        if attempts:
            raise click.UsageError("--attempts requires tree or table output")
        if columns is not None or expression is not None or config is not None:
            raise click.UsageError("--columns, --filter and --config require tree or table output")
        data = api.inspect_run(directory)
        if as_json:
            click.echo(json.dumps(data))
        else:
            for e in data["events"]:
                _human(f"{e['timestamp']} {e['address'] or 'run'} {e['state']} {e['detail'] or ''}")
        return

    view = load_view(columns, expression, config)
    data = api.inspect_run(directory)
    if view.predicate is None and any(
        r["state"] in {"failed", "skipped"} for r in data["steps"].values()
    ):
        _human(render_report(diagnose(directory), problems_only=True))
    history = all_attempts(directory) if attempts else None
    Console().print(render_steps(data, view, as_table, history))


@main.command()
@verbose
@run_arg
@click.option("--apply", is_flag=True, help="Apply confirmed recovery actions and advance the run.")
@click.option("--fail-attempt", help="Mark a confirmed stopped attempt failed.")
@click.option("--adopt-batch", help="Preview a lost Slurm acknowledgement by batch token.")
@click.option("--job-id", help="Confirm an allocation with --adopt-batch and --apply.")
@jobs_option
def reconcile(
    directory: Path,
    apply: bool,
    jobs: int,
    fail_attempt: str | None,
    adopt_batch: str | None,
    job_id: str | None,
) -> None:
    """Preview recovery. Use --apply to replay receipts and drain pending work."""
    for line in local.reconcile(
        directory,
        apply=apply,
        jobs=jobs,
        fail_attempt=fail_attempt,
        adopt_batch=adopt_batch,
        job_id=job_id,
    ):
        _human(line)
    info = diagnose(directory)
    if apply and (info.status != "succeeded" or info.counts.get("failed")):
        _human(render_report(info, problems_only=True), err=True)
    _human(info.status)


@main.command()
@verbose
@run_arg
@jobs_option
def resume(directory: Path, jobs: int) -> None:
    """Revalidate and continue a paused run."""
    report(api.resume(directory, jobs=jobs))


@main.command()
@verbose
@run_arg
def cancel(directory: Path) -> None:
    """Close admission and request termination by the foreground launcher."""
    _human(api.cancel(directory).status)


@main.command("diagnose")
@verbose
@run_arg
@click.option("--step", help="Full occurrence address.")
@click.option("--attempt", help="Select one saved attempt ID.")
@click.option(
    "--refresh", is_flag=True, help="Save optional Slurm observations without advancing work."
)
@click.option("--json", "as_json", is_flag=True, help="Versioned JSON report.")
@click.option("--events", is_flag=True, help="Stream the selected events as JSON Lines.")
@click.option(
    "--export", is_flag=True, help="Publish JSON, schema and JSON Lines under diagnostics/."
)
def diagnostic_command(
    directory: Path,
    step: str | None,
    attempt: str | None,
    refresh: bool,
    as_json: bool,
    events: bool,
    export: bool,
) -> None:
    """Explain outcomes from saved evidence. Select one step for log paths and timings."""
    if sum((as_json, events, export)) > 1:
        raise click.UsageError("Choose one of --json, --events or --export")
    if export:
        click.echo(export_diagnostics(directory, step=step, attempt=attempt, refresh=refresh))
        return
    info = diagnose(directory, step=step, attempt=attempt, refresh=refresh)
    if as_json:
        click.echo(info.model_dump_json(indent=2))
    elif events:
        for event in info.events:
            click.echo(event.model_dump_json())
    else:
        _human(render_report(info, detailed=bool(step or attempt)))


@main.command()
@verbose
@run_arg
@click.argument("step", help="Full address of the failed task to retry.")
@click.option(
    "--override",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="YAML file with retry policy overrides.",
)
@jobs_option
def retry(directory: Path, step: str, override: Path | None, jobs: int) -> None:
    """Request one more attempt for a failed task."""
    import yaml

    from .models import Retry
    from .specification import _parse_yaml

    policy = None
    if override:
        try:
            policy = Retry.model_validate(
                _parse_yaml(override.read_text(), override, bind_inputs=False)
            )
        except yaml.YAMLError as exc:
            raise ValueError(str(exc)) from exc
    report(api.retry(directory, step, override=policy, jobs=jobs))


_register_archive(main)
