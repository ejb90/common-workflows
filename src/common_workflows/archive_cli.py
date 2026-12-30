"""Standalone archive commands with TOML defaults."""

import json
from pathlib import Path
from typing import Any

import rich_click as click

from . import archiving, standalone_archive


@click.group()
def archive() -> None:
    """Create and inspect independently verified archives."""


@archive.command("create")
@click.argument(
    "directory",
    type=click.Path(path_type=Path, exists=True, file_okay=False),
    help="Existing source run directory.",
)
@click.option("--step", help="Full occurrence address of a successful source task.")
@click.option("--destination", type=click.Path(path_type=Path), help="Archive root directory.")
@click.option(
    "--config",
    type=click.Path(path_type=Path, exists=True, dir_okay=False),
    help="Archive settings and Slurm profiles in TOML.",
)
@click.option("--name", help="Archive profile name, defaulting to default.")
@click.option("--output", "outputs", multiple=True, help="Select a declared output. Repeatable.")
@click.option("--include", multiple=True, help="Include matching relative paths. Repeatable.")
@click.option("--exclude", multiple=True, help="Exclude matching relative paths. Repeatable.")
@click.option("--compression", type=click.Choice(["gzip"]), help="Publish gzip TAR.")
@click.option("--slurm/--local", default=None, help="Select Slurm submission or local publication.")
@click.option("--scheduler-profile", help="Named Slurm profile, defaulting to default.")
@click.option(
    "--job-directory",
    type=click.Path(path_type=Path),
    help="Fresh local archive job run directory.",
)
@click.option(
    "--shared-directory",
    type=click.Path(path_type=Path),
    help="Fresh shared archive job directory.",
)
@click.option("--partition", help="Slurm partition override.")
@click.option("--account", help="Slurm account override.")
@click.option("--wallclock", help="Slurm duration in seconds or HH:MM:SS.")
@click.option("--nodes", type=int, help="Slurm node count override.")
@click.option("--ntasks", type=int, help="Slurm task count override.")
@click.option("--cpus-per-task", type=int, help="Slurm CPUs per task override.")
@click.option("--memory-per-node-mb", type=int, help="Slurm memory per node in MiB.")
@click.option("--container-mode", help="Octal container permissions.")
@click.option("--container-owner", help="Container owner name or UID.")
@click.option("--container-group", help="Container group name or GID.")
@click.option("--contents-mode", help="Octal copied file permissions.")
@click.option("--contents-directory-mode", help="Octal copied directory permissions.")
@click.option("--contents-owner", help="Copied content owner name or UID.")
@click.option("--contents-group", help="Copied content group name or GID.")
@click.option("--dry-run", is_flag=True, help="Preview selection and job settings without writing.")
def create(directory: Path, config: Path | None, dry_run: bool, **options: Any) -> None:
    """Archive verified outputs from an existing successful task."""
    for prefix in ("container", "contents"):
        metadata = {}
        for field in ("mode", "directory_mode", "owner", "group"):
            value = options.pop(f"{prefix}_{field}", None)
            if value is not None:
                metadata[field] = (
                    int(value) if field in ("owner", "group") and value.isdecimal() else value
                )
        if metadata:
            options[prefix] = metadata
    request, scheduler, preview = standalone_archive.prepare(directory, options, config)
    click.echo(
        json.dumps(
            preview if dry_run else standalone_archive.create(request, scheduler, preview), indent=2
        )
    )


@archive.command("status")
@click.argument(
    "directory",
    type=click.Path(path_type=Path, exists=True, file_okay=False),
    help="Archive job run directory.",
)
def status(directory: Path) -> None:
    """Show recovery state and verify completed archive publication."""
    click.echo(json.dumps(standalone_archive.status(directory), indent=2))


@archive.command("inspect")
@click.argument(
    "path",
    type=click.Path(path_type=Path, exists=True),
    help="Published directory or gzip TAR archive.",
)
def inspect(path: Path) -> None:
    """Inspect provenance and verify archived contents independently."""
    click.echo(json.dumps(archiving.inspect_archive(path), indent=2))


@archive.command("verify")
@click.argument(
    "path",
    type=click.Path(path_type=Path, exists=True),
    help="Published directory or gzip TAR archive.",
)
def verify(path: Path) -> None:
    """Verify checksums and print the archive inventory."""
    click.echo(json.dumps(archiving.inspect_archive(path), indent=2))


@archive.command("list")
@click.argument("root", type=click.Path(path_type=Path, exists=True, file_okay=False))
@click.option("--run-id", help="Show archives from this source run.")
@click.option("--result-id", help="Show archives from this result.")
def list_archives(root: Path, run_id: str | None, result_id: str | None) -> None:
    """Discover and verify archives below a destination root."""
    click.echo(
        json.dumps(archiving.discover_archives(root, run_id=run_id, result_id=result_id), indent=2)
    )


@archive.command("restore")
@click.argument("path", type=click.Path(path_type=Path, exists=True))
@click.argument("destination", type=click.Path(path_type=Path))
@click.option("--path", "paths", multiple=True, help="Restore this archived path. Repeatable.")
@click.option("--dry-run", is_flag=True, help="Verify and preview without writing.")
@click.option("--restore-metadata", is_flag=True, help="Apply archived modes and ownership.")
def restore(
    path: Path, destination: Path, paths: tuple[str, ...], dry_run: bool, restore_metadata: bool
) -> None:
    """Restore verified outputs into a new destination directory."""
    click.echo(
        json.dumps(
            archiving.restore_archive(
                path,
                destination,
                paths=paths,
                dry_run=dry_run,
                restore_metadata=restore_metadata,
            ),
            indent=2,
        )
    )


def register(main: click.Group) -> None:
    main.add_command(archive)
