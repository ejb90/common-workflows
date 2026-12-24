"""Archives created from durable results after the producing run is removed."""

import json
import shutil
import tarfile

import pytest
from click.testing import CliRunner

import common_workflows as cw
from common_workflows.cli import main

ADDRESS = "study/solve"


@pytest.fixture
def stored_result(tmp_path):
    result_store = tmp_path / "results"
    workflow = cw.Workflow(
        name="study",
        result_store=result_store,
        tasks=[
            cw.Task(
                name="solve",
                commands=["echo 42 > answer", "mkdir frames", "echo frame > frames/one"],
                outputs=[cw.Output(path="answer"), cw.Output(path="frames", kind="directory")],
                result=cw.Result(name="baseline", artifacts={"dump": "answer", "vis": "frames"}),
            )
        ],
    )
    run = cw.conduct(workflow, directory=tmp_path / "run")
    assert run.status == "succeeded"
    result = cw.LocalResultStore(result_store).verify(run.results[ADDRESS])
    assert result.run_id == run.id
    shutil.rmtree(run.directory)
    return result_store, result


@pytest.mark.parametrize("selection", [None, ["dump"], ["vis"]])
def test_archive_result_provenance_and_selection(stored_result, tmp_path, selection):
    store, result = stored_result
    source = store / "objects" / result.id
    before = {
        path.relative_to(source): (path.read_bytes(), path.stat().st_mtime_ns)
        for path in source.rglob("*")
        if path.is_file()
    }
    destination = tmp_path / "backup"
    archive = cw.archive_result(
        result.id, result_store=store, destination=destination, artifacts=selection, name="copy"
    )
    assert archive == destination / result.id / "copy"
    selected = {key: result.artifacts[key] for key in selection or result.artifacts}
    assert json.loads((archive / "manifest.json").read_text()) == {
        "version": 1,
        "name": "copy",
        "result_id": result.id,
        "run_id": result.run_id,
        "address": ADDRESS,
        "attempt": result.attempt,
        "artifacts": {key: str(item.path) for key, item in selected.items()},
        "outputs": {str(item.path): item.fingerprint for item in selected.values()},
    }
    for key, relative, contents in [
        ("dump", "answer", "42\n"),
        ("vis", "frames/one", "frame\n"),
    ]:
        path = archive / "files" / relative
        if key in selected:
            assert path.read_text() == contents
        else:
            assert not path.exists()
    assert cw.LocalResultStore(store).verify(result.id) == result
    assert {
        path.relative_to(source): (path.read_bytes(), path.stat().st_mtime_ns)
        for path in source.rglob("*")
        if path.is_file()
    } == before


@pytest.mark.parametrize("conflict", ["changed", "extra", "linked", "different_selection"])
def test_archive_result_detects_replay_conflicts(stored_result, tmp_path, conflict):
    store, result = stored_result

    def publish(artifacts=None):
        return cw.archive_result(
            result.id, result_store=store, destination=tmp_path / "backup", artifacts=artifacts
        )

    archive = publish()
    manifest = archive / "manifest.json"
    original = (manifest.stat().st_ino, manifest.stat().st_mtime_ns, manifest.read_bytes())
    assert publish(["vis", "dump"]) == archive
    assert (manifest.stat().st_ino, manifest.stat().st_mtime_ns, manifest.read_bytes()) == original
    answer = archive / "files/answer"
    if conflict == "changed":
        answer.write_text("changed")
    elif conflict == "extra":
        (archive / "files/extra").touch()
    elif conflict == "linked":
        answer.unlink()
        answer.symlink_to(store / "objects" / result.id / "artifacts/answer")
    with pytest.raises(ValueError):
        publish(["dump"] if conflict == "different_selection" else None)
    assert (manifest.stat().st_ino, manifest.stat().st_mtime_ns, manifest.read_bytes()) == original
    assert cw.LocalResultStore(store).verify(result.id) == result
    if conflict == "changed":
        assert answer.read_text() == "changed"
    elif conflict == "extra":
        assert (archive / "files/extra").is_file()
    elif conflict == "linked":
        assert answer.is_symlink()


@pytest.mark.parametrize("fault", ["missing", "changed", "linked"])
def test_archive_result_rejects_bad_sources(stored_result, tmp_path, fault):
    store, result = stored_result
    frame = store / "objects" / result.id / "artifacts/frames/one"
    if fault == "changed":
        frame.write_text("changed")
    else:
        frame.unlink()
        if fault == "linked":
            outside = tmp_path / "outside"
            outside.write_text("frame\n")
            frame.symlink_to(outside)
    destination = tmp_path / "backup"
    with pytest.raises((ValueError, OSError)):
        cw.archive_result(result.id, result_store=store, destination=destination)
    assert not destination.exists()


@pytest.mark.parametrize("selection", [[], ["unknown"], ["../answer"], ["dump", "dump"]])
def test_archive_result_rejects_invalid_selection(stored_result, tmp_path, selection):
    store, result = stored_result
    destination = tmp_path / "backup"
    with pytest.raises(ValueError):
        cw.archive_result(
            result.id, result_store=store, destination=destination, artifacts=selection
        )
    assert not destination.exists()


def test_archive_result_rejects_result_store_overlap(stored_result):
    store, result = stored_result
    manifest = store / "objects" / result.id / "manifest.json"
    before = manifest.read_bytes()
    entries = set(manifest.parent.iterdir())
    with pytest.raises(ValueError, match="overlaps the result store"):
        cw.archive_result(result.id, result_store=store, destination=store / "objects")
    assert manifest.read_bytes() == before
    assert set(manifest.parent.iterdir()) == entries


def test_archive_result_cli(stored_result, tmp_path):
    store, result = stored_result
    destination = tmp_path / "backup"
    command = [
        "archive-result",
        result.id,
        "--result-store",
        str(store),
        "--destination",
        str(destination),
    ]
    runner = CliRunner()
    output = runner.invoke(main, [*command, "--artifact", "vis", "--name", "cli"])
    archive = destination / result.id / "cli"
    assert output.exit_code == 0, output.output
    assert output.output.strip() == str(archive)
    assert (archive / "files/frames/one").read_text() == "frame\n"
    assert not (archive / "files/answer").exists()
    invalid = runner.invoke(main, [*command, "--artifact", "missing"])
    assert invalid.exit_code == 1
    assert "Unknown result artifact" in invalid.output
    default = destination / result.id / "default"
    assert not default.exists()
    complete = runner.invoke(main, [*command, "--artifact", "dump", "--artifact", "vis"])
    assert complete.exit_code == 0, complete.output
    assert complete.output.strip() == str(default)
    assert (default / "files/answer").read_text() == "42\n"
    assert (default / "files/frames/one").read_text() == "frame\n"
    replay = runner.invoke(main, command)
    assert replay.exit_code == 0, replay.output
    assert replay.output.strip() == str(default)


def test_archive_result_cli_compression_and_permissions(stored_result, tmp_path):
    store, result = stored_result
    destination = tmp_path / "backup"
    output = CliRunner().invoke(
        main,
        [
            "archive-result",
            result.id,
            "--result-store",
            str(store),
            "--destination",
            str(destination),
            "--compression",
            "gzip",
            "--container-mode",
            "0640",
            "--contents-mode",
            "0440",
            "--contents-directory-mode",
            "0750",
            "--contents-owner",
            "12345",
            "--contents-group",
            "23456",
        ],
    )
    archive = destination / result.id / "default.tar.gz"
    assert output.exit_code == 0, output.output
    assert output.output.strip() == str(archive)
    assert archive.stat().st_mode & 0o777 == 0o640
    with tarfile.open(archive, "r:gz") as bundle:
        answer = bundle.getmember("files/answer")
        assert (answer.mode, answer.uid, answer.gid) == (0o440, 12345, 23456)
        assert bundle.getmember("files/frames").mode == 0o750
