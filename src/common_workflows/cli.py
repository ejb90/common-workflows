"""Operator commands for local and Slurm runs."""

import json
import logging
from pathlib import Path
from typing import Any, Literal

import click
from rich.console import Console
from rich.table import Table
from rich.text import Text
from rich.tree import Tree
from sqlalchemy.exc import SQLAlchemyError

from . import api, batch, local, slurm
from .diagnostics import diagnose, export_diagnostics, render_report
from .models import Database, SlurmScheduler, Task, _definition, resolve, warnings_for
from .specification import SuiteFilters, load_spec
from .store import Store


class Commands(click.Group):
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
    callback=_verbosity,
    expose_value=False,
    help="Show progress on stderr. Repeat for debug details.",
)


@click.group(cls=Commands)
@verbose
def main() -> None:
    """Run trusted Bash and Slurm workflows."""


def report(run: api.Run) -> None:
    click.echo(f"{run.status}  {run.id}  {run.directory}")
    info = diagnose(run.directory)
    if run.status != "succeeded" or info.counts.get("failed"):
        click.echo(render_report(info, problems_only=True), err=True)
    if run.status == "running" and any(d.backend == "slurm" for d in info.steps):
        click.echo("Run reconcile --apply on the submission host to advance the workflow.")
        return
    if run.status not in {"succeeded", "paused"}:
        raise click.ClickException(
            "Run did not succeed. Use diagnose DIRECTORY for saved evidence."
        )


jobs_option = click.option("--jobs", type=click.IntRange(min=1), default=4, show_default=True)
run_arg = click.argument("directory", type=click.Path(path_type=Path, exists=True, file_okay=False))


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


@main.command()
@verbose
@click.argument("files", nargs=-1, type=click.Path(path_type=Path))
@click.option(
    "--spec", multiple=True, type=click.Path(path_type=Path), help="YAML layer, repeatable."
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
@click.option("--prior", type=click.Path(path_type=Path))
@click.option("--start-at")
@click.option("--stop-after")
@jobs_option
def conduct(
    files: tuple[Path, ...],
    spec: tuple[Path, ...],
    python_spec: str | None,
    database: Path | None,
    directory: Path | None,
    shared_directory: Path | None,
    dry_run: bool,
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
    if files and spec:
        raise click.UsageError("Use either positional files or --spec for all layers")
    files = files or spec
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
    workflow, origins = load_spec(
        *files, python=python_spec, suite_filters=filters if filters or list_models else None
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
        click.echo(
            json.dumps(
                {
                    "workflow": next(iter(steps.values())).model_dump(mode="json"),
                    "origins": origins,
                    **({"selections": selections} if selections else {}),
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
    click.echo("Executing Bash commands. Only use trusted specifications.", err=True)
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
        )
    )


@main.command()
@verbose
@run_arg
@click.argument("attempt")
def mediate(directory: Path, attempt: str) -> None:
    """Consume an attempt's saved exit receipt."""
    click.echo(local.mediate(Store(directory), attempt))


@main.command()
@verbose
@run_arg
@click.option("--json", "as_json", is_flag=True)
@click.option("--timeline", is_flag=True)
@click.option("--table", "as_table", is_flag=True)
def viz(directory: Path, as_json: bool, timeline: bool, as_table: bool) -> None:
    """Show the state tree, transition history or machine-readable report."""
    data = api.inspect_run(directory)
    if not (as_json or timeline) and any(
        r["state"] in {"failed", "skipped"} for r in data["steps"].values()
    ):
        click.echo(render_report(diagnose(directory), problems_only=True))
    if as_json:
        click.echo(json.dumps(data))
    elif as_table:
        table = Table(
            "Address",
            "State",
            "Exit",
            "Attempt",
            "Slurm job",
            "Detail",
            title=f"Run {data['status']}",
        )
        for a, r in data["steps"].items():
            detail = r["detail"] or ("reused" if r["reused"] else "")
            table.add_row(
                Text(a),
                r["state"],
                str(r["exit_code"]) if r["exit_code"] is not None else "—",
                r["attempt"],
                r.get("job_id") or "—",
                Text(detail),
            )
        Console().print(table)
    elif timeline:
        for e in data["events"]:
            click.echo(f"{e['timestamp']} {e['address'] or 'run'} {e['state']} {e['detail'] or ''}")
    else:
        root = Tree(Text(f"{data['id']}  {data['status']}"))
        nodes = {"": root}
        for a, r in data["steps"].items():
            parent, _, name = a.rpartition("/")
            label = f"{name}  {r['state']}  {r['attempt']}  {r['detail'] or ''}"
            if r.get("job_id"):
                label += f"  Slurm {r['job_id']} {r['scheduler_state']}"
            nodes[a] = nodes[parent].add(Text(label))
        Console().print(root)


@main.command()
@verbose
@run_arg
@click.option("--apply", is_flag=True)
@click.option("--fail-attempt", help="Mark a confirmed stopped attempt failed.")
@jobs_option
def reconcile(directory: Path, apply: bool, jobs: int, fail_attempt: str | None) -> None:
    """Preview recovery. Use --apply to replay receipts and drain pending work."""
    for line in local.reconcile(directory, apply=apply, jobs=jobs, fail_attempt=fail_attempt):
        click.echo(line)
    info = diagnose(directory)
    if apply and (info.status != "succeeded" or info.counts.get("failed")):
        click.echo(render_report(info, problems_only=True), err=True)
    click.echo(info.status)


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
    click.echo(api.cancel(directory).status)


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
        click.echo(render_report(info, detailed=bool(step or attempt)))
