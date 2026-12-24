"""Archive format and metadata regression tests."""

import grp
import json
import os
import pwd
import stat
import sys
import tarfile

import pytest

import common_workflows as cw
from common_workflows import archiving
from common_workflows.files import _fingerprint


def _permissions(path):
    return stat.S_IMODE(path.stat().st_mode)


@pytest.mark.parametrize("container_mode", [None, "0750"])
def test_plain_archive_contents_metadata(tmp_path, container_mode):
    source = tmp_path / "source"
    source.mkdir(mode=0o755)
    data = source / "data"
    data.mkdir(mode=0o755)
    file = data / "result"
    file.write_text("42")
    file.chmod(0o644)
    owner = pwd.getpwuid(os.getuid()).pw_name if container_mode else os.getuid()
    group = grp.getgrgid(os.getgid()).gr_name if container_mode else os.getgid()
    contents = cw.ArchiveMetadata(mode="0660", directory_mode="0770", owner=owner, group=group)
    archive = cw.Archive(
        name="backup",
        destination=tmp_path / "archives",
        contents=contents,
        container=cw.ArchiveMetadata(mode=container_mode) if container_mode else None,
    )
    outputs = {"data": _fingerprint(data)}
    root = archiving.publish(
        archive, source, outputs, run_id="run", address="study/solve", attempt="first"
    )
    if container_mode:
        assert _permissions(root) == 0o750
    payload = root / "files/data/result"
    assert _permissions(payload.parent) == 0o770
    assert _permissions(payload) == 0o660
    assert (payload.stat().st_uid, payload.stat().st_gid) == (os.getuid(), os.getgid())
    assert payload.read_text() == "42"
    assert _permissions(file) == 0o644
    assert _permissions(data) == 0o755


@pytest.mark.parametrize("scheduled", [False, True])
def test_gzip_archive_formats(backend, monkeypatch, scheduled):
    monkeypatch.setenv("CW_ARCHIVE_PYTHON", sys.executable)
    destination = backend.root / "archives"
    outputs = [cw.Output(path="data", kind="directory")]
    commands = ["mkdir data", "echo 42 > data/answer.csv", "echo skip > data/skip.out"]
    archive = cw.Archive(
        name="backup",
        destination=destination,
        include=["**/*.csv"],
        compression="gzip",
        container=cw.ArchiveMetadata(mode="0640"),
        contents=cw.ArchiveMetadata(mode="0660", directory_mode="0770"),
    )
    solve = cw.Task(name="solve", commands=commands, outputs=outputs)
    if scheduled:
        save = cw.Task(name="save", archive_from="study/solve", archive=archive)
        tasks = [solve, save]
    else:
        tasks = [cw.Task(name="solve", commands=commands, outputs=outputs, archive=archive)]
    run = backend.submit(cw.Workflow(name="study", tasks=tasks))
    rows = backend.settle(run.directory)
    root = destination / run.id / "study/solve" / rows["study/solve"]["attempt"] / "backup.tar.gz"
    assert _permissions(root) == 0o640
    with tarfile.open(root, "r:gz") as package:
        assert package.getmember("files/data").mode == 0o770
        assert package.getmember("files/data/answer.csv").mode == 0o660
        payload = package.extractfile("files/data/answer.csv")
        assert payload is not None and payload.read() == b"42\n"
        manifest = package.extractfile("manifest.json")
        assert manifest is not None
        assert set(json.load(manifest)["outputs"]) == {"data/answer.csv"}
        assert "files/data/skip.out" not in package.getnames()


def test_gzip_replay_rejects_corruption(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    data = source / "result"
    data.write_text("42")
    outputs = {"result": _fingerprint(data)}
    profile = cw.Archive(name="backup", destination=tmp_path / "archives", compression="gzip")

    def publish():
        return archiving.publish(
            profile, source, outputs, run_id="run", address="study/solve", attempt="first"
        )

    root = publish()
    assert publish() == root
    damaged = root.read_bytes()[:10]
    root.write_bytes(damaged)
    with pytest.raises(ValueError):
        publish()
    assert root.read_bytes() == damaged
    assert data.read_text() == "42"


def test_gzip_replay_rejects_unsafe_member(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    data = source / "result"
    data.write_text("42")
    outputs = {"result": _fingerprint(data)}
    profile = cw.Archive(name="backup", destination=tmp_path / "archives", compression="gzip")

    def publish():
        return archiving.publish(
            profile, source, outputs, run_id="run", address="study/solve", attempt="first"
        )

    root = publish()
    altered = tmp_path / "altered.tar.gz"
    with tarfile.open(root, "r:gz") as original, tarfile.open(altered, "w:gz") as package:
        for member in original:
            if member.name == "files/result":
                member.type = tarfile.SYMTYPE
                member.linkname = str(data)
                member.size = 0
                package.addfile(member)
            else:
                package.addfile(member, original.extractfile(member) if member.isfile() else None)
    altered.replace(root)
    with pytest.raises(ValueError):
        publish()
    assert data.read_text() == "42"


def test_archive_format_metadata_in_yaml(tmp_path):
    spec = tmp_path / "workflow.yaml"
    spec.write_text(f"""
archives:
  backup:
    destination: "{tmp_path / "archives"}"
    compression: gzip
    container:
      mode: "0640"
    contents:
      mode: "0660"
      directory_mode: "0770"
      owner: {os.getuid()}
      group: {os.getgid()}
workflow:
  name: study
  tasks:
    - name: solve
      commands: ["echo 42 > answer"]
      outputs: [{{path: answer}}]
      archive: backup
""")
    loaded, _ = cw.load_spec(spec)
    assert loaded.tasks[0].archives == [
        cw.Archive(
            name="backup",
            destination=tmp_path / "archives",
            compression="gzip",
            container=cw.ArchiveMetadata(mode=0o640),
            contents=cw.ArchiveMetadata(
                mode=0o660, directory_mode=0o770, owner=os.getuid(), group=os.getgid()
            ),
        )
    ]


def test_archive_container_paths_must_be_distinct(tmp_path):
    destination = tmp_path / "archives"
    gzip = cw.Archive(name="backup", destination=destination, compression="gzip")
    plain = cw.Archive(name="backup.tar.gz", destination=destination)
    with pytest.raises(ValueError, match="distinct container paths"):
        cw.Task(
            name="solve",
            commands=["echo 42 > answer"],
            outputs=[cw.Output(path="answer")],
            archive=[gzip, plain],
        )


def test_plain_archive_ownership_failure_prevents_publication(tmp_path, monkeypatch):
    source = tmp_path / "source"
    source.mkdir()
    data = source / "result"
    data.write_text("42")
    profile = cw.Archive(
        name="backup",
        destination=tmp_path / "archives",
        contents=cw.ArchiveMetadata(owner=os.getuid() + 1),
    )
    outputs = {"result": _fingerprint(data)}

    def deny_ownership(*args, **kwargs):
        raise PermissionError("ownership denied")

    monkeypatch.setattr(archiving.os, "chown", deny_ownership)
    with pytest.raises(PermissionError, match="ownership denied"):
        archiving.publish(
            profile, source, outputs, run_id="run", address="study/solve", attempt="first"
        )
    parent = profile.destination / "run/study/solve/first"
    assert not list(parent.iterdir())
    assert data.stat().st_uid == os.getuid()
    assert data.read_text() == "42"
