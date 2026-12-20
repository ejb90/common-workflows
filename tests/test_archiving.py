"""Verified output archives for local and simulated scheduler runs."""

import hashlib
import json
from pathlib import Path

import pytest

import common_workflows as cw
from common_workflows import archiving

ADDRESS = "study/solve"


def study(archive, *, retry=None):
    return cw.Workflow(
        name="study",
        tasks=[
            cw.Task(
                name="solve",
                commands=["echo 42 > answer", "mkdir data", "echo frame > data/one"],
                outputs=[cw.Output(path="answer"), cw.Output(path="data", kind="directory")],
                archive=archive,
                retry=retry,
            ),
            cw.Task(name="post", commands=["echo done >> flag"]),
        ],
    )


def test_archive_selection_and_provenance(backend):
    destination = backend.root / "backup"
    selected = cw.Archive(name="answer", destination=destination, outputs=[Path("answer")])
    complete = cw.Archive(name="complete", destination=destination)
    run = backend.submit(study([selected, complete]))
    if backend.name == "simulated":
        assert not destination.exists()
    rows = backend.settle(run.directory)
    attempt = rows[ADDRESS]["attempt"]
    base = destination / run.id / ADDRESS / attempt
    step = next(s for s in cw.diagnose(run.directory).steps if s.address == ADDRESS)
    assert step.archives == {name: str(base / name) for name in ("answer", "complete")}
    manifest = json.loads((base / "answer/manifest.json").read_text())
    assert manifest["version"] == 1
    assert manifest["run_id"] == run.id
    assert manifest["address"] == ADDRESS
    assert manifest["attempt"] == attempt
    assert manifest["name"] == "answer"
    assert manifest["outputs"] == {"answer": hashlib.sha256(b"42\n").hexdigest()}
    assert not (base / "answer/files/data").exists()
    assert (base / "complete/files/data/one").read_text() == "frame\n"
    assert (backend.work() / "study/post/flag").read_text() == "done\n"
    (backend.work() / ADDRESS / "answer").write_text("changed")
    for name in ("answer", "complete"):
        assert (base / name / "files/answer").read_text() == "42\n"


@pytest.mark.parametrize("fault", ["interrupted", "corrupt", "changed"])
def test_incomplete_archive_blocks_success(backend, monkeypatch, fault):
    destination = backend.root / "backup"
    archive = cw.Archive(name="backup", destination=destination, outputs=[Path("answer")])
    copy = archiving._copy
    copies = []

    def inject(source, target):
        copy(source, target)
        copies.append(target)
        if fault == "interrupted":
            raise OSError("disk full")
        (source if fault == "changed" else target).write_text("changed")

    monkeypatch.setattr(archiving, "_copy", inject)
    retry = cw.Retry(max_attempts=2, on=cw.RetryOn(output_verification=True))
    run = backend.submit(study(archive, retry=retry))
    rows = backend.settle(run.directory, expected="failed")
    assert len(cw.attempts(run.directory, ADDRESS)) == 1
    step = next(s for s in cw.diagnose(run.directory).steps if s.address == ADDRESS)
    assert step.reason == "archive_failed" and step.archives == {}
    assert copies and all(not path.exists() for path in copies)
    assert not list(destination.rglob("manifest.json"))
    assert rows[ADDRESS]["state"] == "failed"
    assert rows[ADDRESS]["exit_code"] == 0
    assert rows["study/post"]["state"] == "skipped"
    expected = "changed" if fault == "changed" else "42\n"
    assert (backend.work() / ADDRESS / "answer").read_text() == expected


def test_named_archives_in_yaml(tmp_path):
    destination = tmp_path / "backup"
    spec = tmp_path / "workflow.yaml"
    spec.write_text(f"""
archives:
  backup:
    destination: "{destination}"
workflow:
  name: study
  archive: backup
  outputs: [{{path: solve/answer}}]
  tasks:
    - name: solve
      commands: ["echo 42 > answer"]
      outputs: [{{path: answer}}]
      archive: [backup]
""")
    workflow, _ = cw.load_spec(spec)
    backup = cw.Archive(name="backup", destination=destination)
    assert workflow == cw.Workflow(
        name="study",
        archive=backup,
        outputs=[cw.Output(path="solve/answer")],
        tasks=[
            cw.Task(
                name="solve",
                commands=["echo 42 > answer"],
                outputs=[cw.Output(path="answer")],
                archive=[backup],
            )
        ],
    )
    run = cw.conduct(workflow, directory=tmp_path / "run")
    assert run.status == "succeeded"
    rows = cw.inspect_run(run.directory)["steps"]
    for address, path in [("study", "solve/answer"), (ADDRESS, "answer")]:
        base = destination / run.id / address / rows[address]["attempt"]
        assert (base / "backup/files" / path).read_text() == "42\n"


@pytest.mark.parametrize("conflict", ["corrupt", "unexpected", "redirected", "manifest"])
def test_replay_checks_existing_archive_without_overwriting(tmp_path, conflict):
    directory = tmp_path / "workspace"
    directory.mkdir()
    source = directory / "answer"
    source.write_text("42")
    archive = cw.Archive(name="backup", destination=tmp_path / "backup")

    def publish():
        return archiving.publish(
            archive,
            directory,
            {"answer": hashlib.sha256(b"42").hexdigest()},
            run_id="run",
            address=ADDRESS,
            attempt="first",
        )

    root = publish()
    assert publish() == root
    path = root / "files/answer"
    if conflict == "redirected":
        path.unlink()
        path.symlink_to(source)
    else:
        if conflict == "unexpected":
            path = root / "files/extra"
        elif conflict == "manifest":
            path = root / "manifest.json"
        path.write_text("changed")
    with pytest.raises(ValueError):
        publish()
    assert source.read_text() == "42"
    if conflict == "redirected":
        assert path.is_symlink()
    else:
        assert path.read_text() == "changed"


def test_archive_destination_cannot_follow_links(tmp_path):
    destination = tmp_path / "backup"
    outside = tmp_path / "outside"
    outside.mkdir()
    destination.symlink_to(outside, target_is_directory=True)
    archive = cw.Archive(name="backup", destination=destination)
    run = cw.conduct(study(archive), directory=tmp_path / "run")
    assert run.status == "failed"
    assert not list(outside.iterdir())
    assert (run.directory / "work" / ADDRESS / "answer").read_text() == "42\n"


def test_invalid_archive_selection(tmp_path):
    destination = tmp_path / "backup"
    profile = cw.Archive(name="backup", destination=destination)
    with pytest.raises(ValueError, match="duplicate archive"):
        study([profile, profile])
    with pytest.raises(ValueError, match="declared outputs"):
        study(cw.Archive(name="backup", destination=destination, outputs=[Path("undeclared")]))
    with pytest.raises(ValueError):
        study(cw.Archive(name="backup", destination=destination, outputs=[Path("../answer")]))


def test_reconcile_after_archive_publication_before_commit(tmp_path, monkeypatch):
    from common_workflows import local

    destination = tmp_path / "backup"
    directory = tmp_path / "run"
    workflow = study(cw.Archive(name="backup", destination=destination))
    finish = local._finish

    def interrupt(db, c, address, state, **fields):
        finish(db, c, address, state, **fields)
        if address == ADDRESS and state == "succeeded":
            raise RuntimeError("verification commit lost")

    with monkeypatch.context() as patch:
        patch.setattr(local, "_finish", interrupt)
        with pytest.raises(RuntimeError, match="verification commit lost"):
            cw.conduct(workflow, directory=directory)

    rows = cw.inspect_run(directory)["steps"]
    assert rows[ADDRESS]["state"] == "checking"
    assert rows["study/post"]["state"] == "waiting"
    (manifest,) = destination.rglob("manifest.json")
    answer = manifest.parent / "files/answer"

    def snapshot():
        return [(p.stat().st_ino, p.stat().st_mtime_ns, p.read_bytes()) for p in (manifest, answer)]

    before = snapshot()
    cw.reconcile(directory, apply=True)
    cw.reconcile(directory, apply=True)
    assert cw.inspect_run(directory)["status"] == "succeeded"
    assert list(destination.rglob("manifest.json")) == [manifest]
    assert snapshot() == before
    assert (directory / "work/study/post/flag").read_text() == "done\n"
