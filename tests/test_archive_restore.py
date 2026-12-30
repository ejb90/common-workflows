"""Archive discovery and restore preserve verified content and source runs."""

import json
import shutil
import stat
import tarfile
from copy import copy

import pytest
from click.testing import CliRunner

import common_workflows as cw
from common_workflows import archiving
from common_workflows.cli import main


@pytest.fixture
def published(tmp_path):
    run = cw.conduct(
        cw.Workflow(
            name="study",
            tasks=[
                cw.Task(
                    name="solve",
                    commands=["echo 42 > answer", "mkdir frames", "echo frame > frames/one"],
                    outputs=[cw.Output(path="answer"), cw.Output(path="frames", kind="directory")],
                )
            ],
        ),
        directory=tmp_path / "producer",
    )
    assert run.status == "succeeded"
    saved = cw.inspect_run(run.directory)["steps"]["study/solve"]
    paths = {}
    for compression in (None, "gzip"):
        paths[compression] = archiving.publish(
            cw.Archive(name="backup", destination=tmp_path / "archives", compression=compression),
            run.directory / "work/study/solve",
            json.loads(saved["outputs"]),
            run_id=run.id,
            address="study/solve",
            attempt=saved["attempt"],
        )
    return run, paths


@pytest.mark.parametrize("compression", [None, "gzip"])
def test_restore_round_trip_without_original_run(published, tmp_path, compression):
    run, paths = published
    shutil.rmtree(run.directory)
    destination = tmp_path / "restored"
    preview = archiving.restore_archive(paths[compression], destination, dry_run=True)
    assert "answer" in json.dumps(preview)
    assert not destination.exists()
    archiving.restore_archive(paths[compression], destination)
    assert (destination / "answer").read_text() == "42\n"
    assert (destination / "frames/one").read_text() == "frame\n"


@pytest.mark.parametrize("compression", [None, "gzip"])
def test_restore_selected_path_and_refuse_destination_collision(published, tmp_path, compression):
    _, paths = published
    destination = tmp_path / "selected"
    archiving.restore_archive(paths[compression], destination, paths=("frames/one",))
    assert (destination / "frames/one").read_text() == "frame\n"
    assert not (destination / "answer").exists()
    with pytest.raises((FileExistsError, ValueError)):
        archiving.restore_archive(paths[compression], destination)
    assert (destination / "frames/one").read_text() == "frame\n"


@pytest.mark.parametrize("compression", [None, "gzip"])
def test_corruption_never_publishes_restore(published, tmp_path, compression):
    _, paths = published
    path = paths[compression]
    if compression is None:
        (path / "files/answer").write_text("corrupt")
    else:
        path.write_bytes(b"invalid gzip")
    destination = tmp_path / "restored"
    with pytest.raises((ValueError, OSError)):
        archiving.restore_archive(path, destination)
    assert not destination.exists()


def test_directory_archive_rejects_symlinked_content(published, tmp_path):
    _, paths = published
    source = paths[None]
    (source / "files/answer").unlink()
    (source / "files/answer").symlink_to(tmp_path / "outside")
    destination = tmp_path / "restored"
    with pytest.raises((ValueError, OSError)):
        archiving.restore_archive(source, destination)
    assert not destination.exists()


def test_interrupted_restore_cleans_private_staging(published, tmp_path, monkeypatch):
    _, paths = published
    original = archiving._restore_copy

    def interrupted(source, target, metadata):
        if source.name == "answer":
            raise OSError("injected transfer interruption")
        return original(source, target, metadata)

    monkeypatch.setattr(archiving, "_restore_copy", interrupted)
    destination = tmp_path / "restored"
    with pytest.raises(OSError, match="interruption"):
        archiving.restore_archive(paths[None], destination)
    assert not destination.exists()
    assert not list(tmp_path.glob(".cw-restore-*"))


def test_concurrent_destination_creation_preserves_existing_data(published, tmp_path, monkeypatch):
    _, paths = published
    destination = tmp_path / "restored"
    original = archiving._rename_new_directory
    created = {}

    def race(source, target):
        if target == destination:
            destination.mkdir()
            created["inode"] = destination.stat().st_ino
        return original(source, target)

    monkeypatch.setattr(archiving, "_rename_new_directory", race)
    with pytest.raises(FileExistsError):
        archiving.restore_archive(paths[None], destination)
    assert destination.stat().st_ino == created["inode"]
    assert not (destination / "answer").exists()


def test_restore_metadata_is_opt_in(published, tmp_path):
    _, paths = published
    answer = paths[None] / "files/answer"
    answer.chmod(0o604)
    destination = tmp_path / "restored"
    archiving.restore_archive(paths[None], destination, restore_metadata=True)
    assert stat.S_IMODE((destination / "answer").stat().st_mode) == 0o604


def test_compressed_archive_rejects_link_member(published, tmp_path):
    _, paths = published
    source = paths["gzip"]
    tampered = tmp_path / "tampered.tar.gz"
    with tarfile.open(source, "r:gz") as original, tarfile.open(tampered, "w:gz") as output:
        for member in original:
            changed = copy(member)
            if member.name == "files/answer":
                changed.type = tarfile.SYMTYPE
                changed.linkname = "../../outside"
                changed.size = 0
                output.addfile(changed)
            elif member.isfile():
                stream = original.extractfile(member)
                assert stream is not None
                with stream:
                    output.addfile(changed, stream)
            else:
                output.addfile(changed)
    destination = tmp_path / "restored"
    with pytest.raises((ValueError, OSError)):
        archiving.restore_archive(tampered, destination)
    assert not destination.exists()


def test_archive_listing_filters_verified_run_and_skips_corruption(published):
    run, paths = published
    root = paths[None].parents[3]
    all_archives = archiving.discover_archives(root)
    found = {item["location"] for item in all_archives}
    assert {str(path) for path in paths.values()} <= found
    assert {item["location"] for item in archiving.discover_archives(root, run_id=run.id)} >= found
    assert not archiving.discover_archives(root, run_id="unknown-run")
    (paths[None] / "files/answer").write_text("corrupt")
    with pytest.raises(ValueError, match="checksum"):
        archiving.discover_archives(root)


def test_archive_list_and_restore_cli(published, tmp_path):
    run, paths = published
    root = paths[None].parents[3]
    runner = CliRunner()
    listing = runner.invoke(main, ["archive", "list", str(root), "--run-id", run.id])
    assert listing.exit_code == 0, listing.output
    assert str(paths[None]) in listing.output
    destination = tmp_path / "cli-restored"
    preview = runner.invoke(
        main,
        ["archive", "restore", str(paths[None]), str(destination), "--dry-run"],
    )
    assert preview.exit_code == 0, preview.output
    assert not destination.exists()
    result = runner.invoke(
        main,
        ["archive", "restore", str(paths[None]), str(destination), "--path", "answer"],
    )
    assert result.exit_code == 0, result.output
    assert (destination / "answer").read_text() == "42\n"
    assert not (destination / "frames").exists()


def test_archive_discovery_filters_result_id(tmp_path):
    result_store = tmp_path / "results"
    run = cw.conduct(
        cw.Workflow(
            name="study",
            result_store=result_store,
            tasks=[
                cw.Task(
                    name="solve",
                    commands=["echo 42 > answer"],
                    outputs=[cw.Output(path="answer")],
                    result=cw.Result(name="baseline", artifacts={"answer": "answer"}),
                )
            ],
        ),
        directory=tmp_path / "run",
    )
    assert run.status == "succeeded"
    result_id = run.results["study/solve"]
    root = tmp_path / "archives"
    archive = cw.archive_result(result_id, result_store=result_store, destination=root)
    assert [
        report["location"] for report in archiving.discover_archives(root, result_id=result_id)
    ] == [str(archive)]
    assert not archiving.discover_archives(root, result_id="unknown-result")
