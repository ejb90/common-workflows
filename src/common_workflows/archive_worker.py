"""Run a frozen archive request on the execution host without opening SQLite."""

import sys
from pathlib import Path

from pydantic import BaseModel, ConfigDict

from .archiving import publish
from .models import Archive


class ArchiveRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    directory: Path
    outputs: dict[str, str]
    run_id: str
    address: str
    attempt: str
    profiles: list[Archive]


def main() -> None:
    request = ArchiveRequest.model_validate_json(sys.stdin.read())
    for profile in request.profiles:
        location = publish(
            profile,
            request.directory,
            request.outputs,
            run_id=request.run_id,
            address=request.address,
            attempt=request.attempt,
        )
        print(location, flush=True)


if __name__ == "__main__":
    main()
