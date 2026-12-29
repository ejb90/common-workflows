"""Write-once HTTP results with a manifest as the publication boundary."""

import hashlib
import json
import re
import shutil
import time
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from .files import _fingerprint, _within
from .models import _disjoint, _relative
from .results import (
    _ID,
    Artifact,
    SimulationResult,
    _check_root,
    _checked,
    _transfer,
)


def validate_url(url: str) -> str:
    """Only a public endpoint belongs in a workflow or snapshot."""
    parsed = urlsplit(url)
    if (
        not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or "?" in url
        or "#" in url
        or any(c.isspace() for c in url)
        or parsed.port == 0
        or not (
            parsed.scheme == "https"
            or (parsed.scheme == "http" and parsed.hostname in {"localhost", "127.0.0.1", "::1"})
        )
    ):
        raise ValueError("Expected HTTPS result endpoint without credentials, query or fragment")
    return url.rstrip("/")


def _key(result_id: str) -> str:
    if not re.fullmatch(_ID, result_id):
        raise ValueError(f"Invalid result ID: {result_id!r}")
    return f"objects/{result_id}/manifest.json"


def _blob(fingerprint: str) -> str:
    kind, _, digest = fingerprint.rpartition(":")
    if kind not in ("", "directory") or not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("Invalid result blob digest")
    return f"blobs/{kind or 'file'}/{digest}"


class RemoteResultStore:
    """HTTP object storage requiring immutable conditional PUT and read-after-write GET."""

    def __init__(self, url: str) -> None:
        self.url = validate_url(url)

    def _request(self, key: str, path: Path, *, put: bool = False) -> None:
        endpoint = urlsplit(self.url)
        assert endpoint.hostname
        connection = HTTPSConnection if endpoint.scheme == "https" else HTTPConnection
        resource = f"{endpoint.path}/{key}"
        code = 0
        for attempt in range(3):
            client = connection(endpoint.hostname, endpoint.port, timeout=30)
            try:
                if put:
                    headers = {"If-None-Match": "*", "Content-Length": str(path.stat().st_size)}
                    with path.open("rb") as stream:
                        client.request("PUT", resource, body=stream, headers=headers)
                else:
                    client.request("GET", resource)
                with client.getresponse() as response:
                    code = response.status
                    if put and code in (200, 201, 204, 412):
                        # Always read back, including a lost reply followed by 412.
                        return
                    if not put and code == 200:
                        expected = response.length
                        with path.open("wb") as output:
                            shutil.copyfileobj(response, output)
                            if expected is not None and output.tell() != expected:
                                raise OSError("Truncated remote result")
                        return
                    if code not in (408, 429) and code < 500:
                        break
                    raise OSError(f"HTTP {code}")
            except (OSError, HTTPException) as exc:
                if attempt == 2:
                    raise OSError(f"Remote result transfer failed: {key}") from exc
            finally:
                client.close()
            time.sleep(0.1 * (attempt + 1))
        if code == 404:
            raise FileNotFoundError(key)
        raise OSError(f"Remote result request failed: HTTP {code} for {key}")

    def _put(self, key: str, path: Path, digest: str, scratch: Path) -> None:
        self._request(key, path, put=True)
        self._request(key, scratch, put=False)
        if _fingerprint(scratch) != digest:
            raise ValueError(f"Conflicting result or checksum mismatch: {key}")
        scratch.unlink()

    def get(self, result_id: str) -> SimulationResult:
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "manifest"
            self._request(_key(result_id), path)
            envelope = json.loads(path.read_bytes())
        if not isinstance(envelope, dict) or not isinstance(envelope.get("manifest"), str):
            raise ValueError("Invalid result manifest")
        data = envelope["manifest"].encode()
        if hashlib.sha256(data).hexdigest() != envelope.get("sha256"):
            raise ValueError(f"Result manifest checksum mismatch: {result_id}")
        result = SimulationResult.model_validate_json(data)
        if result.id != result_id:
            raise ValueError(f"Result manifest ID mismatch: {result_id}")
        return result

    def publish(self, manifest: SimulationResult, inputs: Path, outputs: Path) -> SimulationResult:
        data = json.dumps(manifest.model_dump(mode="json"), sort_keys=True)
        manifest = SimulationResult.model_validate_json(data)
        with TemporaryDirectory() as tmp:
            index = Path(tmp) / "index"
            scratch = Path(tmp) / "check"
            for source, items in ((inputs, manifest.inputs), (outputs, manifest.artifacts)):
                _check_root(source)
                for item in items.values():
                    original = _checked(source, item)
                    if item.kind == "file":
                        self._put(_blob(item.fingerprint), original, item.sha256, scratch)
                        continue
                    inventory: dict[Path, str] = {}
                    if _fingerprint(original, inventory) != item.fingerprint:
                        raise ValueError(f"Result changed during publication: {original}")
                    listing = {}
                    for path, digest in inventory.items():
                        if path != original:
                            listing[str(path.relative_to(original))] = digest
                        if not digest.startswith("directory:"):
                            self._put(_blob(digest), path, digest, scratch)
                    index.write_text(json.dumps(listing, sort_keys=True), encoding="utf-8")
                    self._put(_blob(item.fingerprint), index, _fingerprint(index), scratch)
            envelope = {"manifest": data, "sha256": hashlib.sha256(data.encode()).hexdigest()}
            index.write_text(json.dumps(envelope), encoding="utf-8")
            self._put(_key(manifest.id), index, _fingerprint(index), scratch)
        return manifest

    def _download(self, item: Artifact, root: Path) -> None:
        target = _within(root, item.path)
        target.parent.mkdir(parents=True, exist_ok=True)
        if item.kind == "file":
            self._request(_blob(item.fingerprint), target)
        else:
            target.mkdir()
            index = root.parent / "index"
            self._request(_blob(item.fingerprint), index)
            listing = json.loads(index.read_bytes())
            if not isinstance(listing, dict):
                raise ValueError("Invalid directory inventory")
            for name, digest in listing.items():
                if not isinstance(digest, str):
                    raise ValueError("Invalid directory digest")
                key = _blob(digest)
                path = _within(target, _relative(Path(name)))
                if digest.startswith("directory:"):
                    path.mkdir(parents=True, exist_ok=True)
                else:
                    path.parent.mkdir(parents=True, exist_ok=True)
                    self._request(key, path)
        _checked(root, item)

    def verify(self, result_id: str) -> SimulationResult:
        manifest = self.get(result_id)
        with TemporaryDirectory() as tmp:
            for item in (*manifest.inputs.values(), *manifest.artifacts.values()):
                self._download(item, Path(tmp) / "data")
        return manifest

    def verify_selected(self, result_id: str, *, inputs: list[str], artifacts: list[str]) -> None:
        self._stage(result_id, None, inputs, artifacts)

    def materialize(
        self, result_id: str, destination: Path, *, inputs: list[str], artifacts: list[str]
    ) -> None:
        self._stage(result_id, destination, inputs, artifacts)

    def _stage(
        self, result_id: str, destination: Path | None, inputs: list[str], artifacts: list[str]
    ) -> None:
        manifest = self.get(result_id)
        try:
            selected = [manifest.inputs[name] for name in inputs]
            selected.extend(manifest.artifacts[name] for name in artifacts)
        except KeyError as exc:
            raise ValueError(f"Unknown result entry {exc} in {result_id}") from exc
        _disjoint([item.path for item in selected])
        with TemporaryDirectory() as tmp:
            root = Path(tmp) / "data"
            for item in selected:
                self._download(item, root)
            if destination is not None:
                _check_root(destination)
                for item in selected:
                    target = _within(destination, item.path)
                    if target.exists():
                        raise FileExistsError(f"Restart destination already exists: {target}")
                for item in selected:
                    _transfer(root, destination, item)
