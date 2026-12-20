"""Verify publication and retrieval independently of the original run directory."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from common_workflows import results
from common_workflows.files import _fingerprint
from common_workflows.results import LocalResultStore, SimulationResult, artifact


@pytest.fixture
def source(tmp_path):
    work = tmp_path / "work"
    work.mkdir()
    (work / "case").write_text("configuration")
    (work / "out").mkdir()
    (work / "out/data").write_text("payload")

    def entry(path):
        return artifact(work, Path(path), _fingerprint(work / path))

    manifest = SimulationResult(
        id="1" * 32,
        run_id="2" * 32,
        attempt="1" * 32,
        address="run/simulation",
        name="run",
        inputs={"case": entry("case")},
        artifacts={"dump": entry("out/data")},
    )
    return LocalResultStore(tmp_path / "store"), manifest, work


def test_atomic_replay_and_conflicts(source, monkeypatch):
    store, manifest, work = source
    copy = results._copy

    def interrupt(src, dst):
        copy(src, dst)
        if src.name == "data":
            raise OSError("interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(results, "_copy", interrupt)
        with pytest.raises(OSError, match="interrupted"):
            store.publish(manifest, work, work)
    with pytest.raises(FileNotFoundError):
        store.get(manifest.id)
    with ThreadPoolExecutor(3) as pool:
        attempts = [pool.submit(store.publish, manifest, work, work) for _ in range(3)]
        assert all(attempt.result() == manifest for attempt in attempts)
    assert store.publish(manifest, work, work) == manifest
    with pytest.raises(ValueError, match="Conflicting"):
        store.publish(manifest.model_copy(update={"name": "other"}), work, work)
    assert store.verify(manifest.id) == manifest
    assert manifest.artifacts["dump"].size_bytes == len("payload")


def test_reject_changed_source_before_commit(source):
    store, manifest, work = source
    (work / "out/data").write_text("changed")
    with pytest.raises(ValueError, match="checksum"):
        store.publish(manifest, work, work)
    with pytest.raises(FileNotFoundError):
        store.get(manifest.id)


def test_safe_materialization(source, tmp_path):
    store, manifest, work = source
    store.publish(manifest, work, work)
    dest = tmp_path / "new"
    dest.mkdir()
    (dest / "out").symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(ValueError):
        store.materialize(manifest.id, dest, inputs=[], artifacts=["dump"])
    assert not (tmp_path / "data").exists()
    with pytest.raises(ValueError):
        store.materialize(manifest.id, dest, inputs=[], artifacts=["absent"])
    with pytest.raises(FileExistsError):
        store.materialize(manifest.id, work, inputs=["case"], artifacts=[])
    with pytest.raises(ValueError):
        store.materialize(manifest.id, store.root / "objects", inputs=["case"], artifacts=[])
    with pytest.raises(ValueError):
        store.get("../work")
    assert store.verify(manifest.id) == manifest


@pytest.mark.parametrize("path", ["../data", "/absolute", "case/child"])
def test_invalid_manifest_paths(source, path):
    _, manifest, _ = source
    fields = manifest.model_dump()
    fields["artifacts"]["dump"]["path"] = path
    with pytest.raises(ValueError):
        SimulationResult.model_validate(fields)
