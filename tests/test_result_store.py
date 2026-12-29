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


def test_shared_store_identity_and_concurrent_publish(source, tmp_path):
    from common_workflows import SharedResultStore

    _, manifest, work = source
    mount = tmp_path / "shared"
    mount.mkdir()
    marker = mount / ".store-id"
    marker.write_text("project-a\n")
    store = SharedResultStore(mount, "project-a")
    with ThreadPoolExecutor(3) as pool:
        jobs = [pool.submit(store.publish, manifest, work, work) for _ in range(3)]
        assert all(job.result() == manifest for job in jobs)
    assert SharedResultStore(mount, "project-a").verify(manifest.id) == manifest
    with pytest.raises(ValueError):
        store.publish(manifest.model_copy(update={"name": "conflict"}), work, work)
    marker.write_text("project-b\n")
    with pytest.raises(ValueError):
        store.verify(manifest.id)
    with pytest.raises(ValueError):
        store.publish(manifest, work, work)
    marker.unlink()
    with pytest.raises((OSError, ValueError)):
        store.get(manifest.id)
    assert not marker.exists()


@pytest.fixture
def http_store():
    from http.server import BaseHTTPRequestHandler, HTTPServer
    from threading import Thread

    objects = {}
    attempts = []
    failures = {}

    class Handler(BaseHTTPRequestHandler):
        def respond(self, code, body=b""):
            self.send_response(code)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_PUT(self):
            attempts.append(("PUT", self.path))
            data = self.rfile.read(int(self.headers["Content-Length"]))
            if self.headers.get("If-None-Match") != "*":
                self.respond(400)
            elif self.path in objects:
                self.respond(412)
            elif failures.get("put", 0):
                failures["put"] -= 1
                self.respond(503)
            else:
                objects[self.path] = data
                if failures.pop("lost_reply", False):
                    self.close_connection = True
                    return
                self.respond(201)

        def do_GET(self):
            attempts.append(("GET", self.path))
            if self.path not in objects:
                self.respond(404)
            elif failures.pop("truncated", False):
                body = objects[self.path]
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body[: len(body) // 2])
                self.close_connection = True
            elif failures.get("get", 0):
                failures["get"] -= 1
                self.respond(503)
            else:
                self.respond(200, objects[self.path])

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, args=(0.05,))
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}/results", objects, attempts, failures
        finally:
            server.shutdown()
            thread.join()


def test_remote_conditional_publish_and_verify(source, http_store, tmp_path):
    from common_workflows.remote import RemoteResultStore

    _, manifest, work = source
    url, objects, attempts, failures = http_store
    remote = RemoteResultStore(url)
    failures["put"] = 1
    assert remote.publish(manifest, work, work) == manifest
    writes = [p for method, p in attempts if method == "PUT"]
    assert writes[0] == writes[1]
    assert writes[-1].endswith(f"/{manifest.id}/manifest.json")
    assert remote.publish(manifest, work, work) == manifest
    with pytest.raises(ValueError):
        remote.publish(manifest.model_copy(update={"name": "changed"}), work, work)
    failures["get"] = 1
    assert remote.verify(manifest.id) == manifest
    dest = tmp_path / "new"
    remote.materialize(manifest.id, dest, inputs=["case"], artifacts=["dump"])
    assert (dest / "case").read_text() == "configuration"
    assert (dest / "out/data").read_text() == "payload"
    key = next(k for k, v in objects.items() if v == b"payload")
    objects[key] = b"corrupt"
    with pytest.raises(ValueError):
        remote.verify(manifest.id)
    with pytest.raises(ValueError):
        remote.materialize(manifest.id, tmp_path / "other", inputs=[], artifacts=["dump"])
    assert not (tmp_path / "other/out/data").exists()


def test_remote_failed_upload_remains_unpublished(source, http_store):
    from common_workflows.remote import RemoteResultStore

    _, manifest, work = source
    url, objects, _, failures = http_store
    remote = RemoteResultStore(url)
    failures["put"] = 3
    with pytest.raises(OSError):
        remote.publish(manifest, work, work)
    assert not objects
    with pytest.raises(FileNotFoundError):
        remote.get(manifest.id)
    assert remote.publish(manifest, work, work) == manifest


@pytest.mark.parametrize("kind", ["shared", "remote"])
def test_store_workflow_round_trip(kind, tmp_path, request):
    import json

    import common_workflows as cw

    if kind == "shared":
        root = tmp_path / "mount"
        root.mkdir()
        (root / ".store-id").write_text("physics")
        config = {"backend": kind, "root": str(root), "identity": "physics"}
    else:
        config = {"backend": kind, "url": request.getfixturevalue("http_store")[0]}
    spec = tmp_path / "study.yaml"
    spec.write_text(f"""workflow:
  name: study
  result_store: {json.dumps(config)}
  tasks:
    - name: solve
      commands: ["echo initial > dump"]
      outputs: [{{path: dump}}]
      result: {{name: baseline, artifacts: {{state: dump}}}}
""")
    workflow, _ = cw.load_spec(spec)
    first = cw.conduct(workflow, directory=tmp_path / "first")
    result = first.results["study/solve"]
    child = cw.Workflow(
        name="study",
        result_store=config,
        tasks=[
            cw.Task(
                name="continue",
                restart=cw.Restart(result=result),
                commands=["echo continued >> dump"],
                outputs=[cw.Output(path="dump")],
            )
        ],
    )
    run = cw.conduct(child, directory=tmp_path / "next")
    assert run.status == "succeeded"
    assert (run.directory / "work/study/continue/dump").read_text() == "initial\ncontinued\n"
    assert (first.directory / "work/study/solve/dump").read_text() == "initial\n"
    assert cw.inspect_run(run.directory)["status"] == "succeeded"


@pytest.mark.parametrize(
    "url", ["https://user:secret@example.org", "https://example.org/?key=x", "http://example.org"]
)
def test_remote_rejects_unsafe_endpoint(url):
    from common_workflows import RemoteResultStore

    with pytest.raises(ValueError):
        RemoteResultStore(url)


def test_remote_recovers_interrupted_transfers(source, http_store):
    from common_workflows import RemoteResultStore

    _, manifest, work = source
    url, _, attempts, failures = http_store
    store = RemoteResultStore(url)
    failures["lost_reply"] = True
    assert store.publish(manifest, work, work) == manifest
    assert attempts[0] == attempts[1]
    attempts.clear()
    failures["truncated"] = True
    assert store.verify(manifest.id) == manifest
    assert attempts[0] == attempts[1]
