# Slurm integration and development

Run from the repository root with Bash and Docker Engine or Docker Desktop in Linux container mode. Allocate at least two CPUs so a running cancellation target can start alongside the timeout job. Allow several minutes for a cold build and up to a few minutes for the jobs.

```sh
bash integration/slurm/run.sh
```

## One shared image

Both launchers use `common-workflows-slurm:local`. They check a SHA-256 digest of `pyproject.toml`, `uv.lock`, the Dockerfile, its ignore file, `start.sh` and `pytest.sh`. Docker builds only when the image is missing or these inputs change. Both launchers mount `src/`, `tests/` and `examples/` read-only, so changing Python, tests or examples requires no build. Use a local Docker engine with access to the checkout.

When a build replaces the tag, cleanup selects only unused, untagged images labelled `common-workflows.slurm-image=1`. A container using a previous version keeps it until removal. The launchers repeat cleanup at teardown. Docker's build cache is separate and is retained.

## Persistent development

Use `bash integration/slurm/dev.sh up`, then `bash integration/slurm/dev.sh test -k parallel` or `bash integration/slurm/dev.sh shell`. The running container sees checkout edits through read-only mounts of `src`, `tests` and `examples`. It retains test evidence until `bash integration/slurm/dev.sh down` removes the container and network. See the [development guide](../../docs/guides/development.md#keep-slurm-running-while-editing) for manual submission, inspection, copying results and teardown.

## Disposable run

The build downloads a digest-pinned Debian base, packages from a dated [Debian snapshot](https://snapshot.debian.org/) and Python dependencies from the project lockfile. Keep the base, archive date and package versions in the Dockerfile together when updating. Docker caches the build. Each invocation starts a fresh database and controller. Run the command twice to check repeatability.

The launcher creates a private [internal Docker network](https://docs.docker.com/reference/cli/docker/network/create/). Slurm needs a network interface even on one node. There are no published ports, host Slurm settings, privileged mode or Docker socket inside the container. The cluster is `cwtest`, the account is `ci`, the partition is `local` and jobs run as `runner`. MUNGE authenticates local services. MariaDB uses a Unix socket. The controller, worker and accounting daemon run together. The test uses distinct local and shared directory trees in the disposable container filesystem.

The launcher removes the container and network on exit. Docker retains the image and build cache. If the launcher is killed abruptly, inspect `docker ps -a` and `docker network ls` for the matching `cwtest-...` name before removing that specific container and network. Never run the inner scripts against an existing cluster.

## What counts as a pass

The command must exit zero. Pytest runs the [shared scenarios](../../tests/test_workflows.py) and [scheduler checks](../../tests/slurm_checks.py). Pass `-k serial` to select a case or `-s` to see scheduler observations. Startup failures include daemon logs. In CI the launcher prints accounting, receipts and frozen mappings after pytest. Keep the log with the revision tested.

| Scenario | Required observation |
| --- | --- |
| Documented example | Three array elements feed a separate reduction. The verified total is 540. |
| Split and throttle | Four siblings produce two arrays of two. Within each array, accounting intervals do not overlap. The worker-reported index agrees with the frozen attempt map. |
| Accounting fallback | Wait until the controller has purged the arrays before applying reconciliation. All four elements must succeed using accounting and receipts. |
| Running cancellation | Cancel an active job, wait for terminal scheduler evidence and require a cancelled run. |
| Time limit | A 240-second sleep with a one-minute request must fail with Slurm TIMEOUT. Scheduler checks can occur after the nominal deadline. |

The manual GitHub Actions workflow in `.github/workflows/slurm.yml` runs the same command on Ubuntu. Ordinary pytest uses simulated clients and has no Docker dependency. The [manual workflow](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/manually-run-a-workflow) needs to exist on the default branch before it can be dispatched.

## Why this layout

| Alternative | When to use it |
| --- | --- |
| [Single-node Linux installation](https://slurm.schedmd.com/quickstart_admin.html) | The same services can run directly on a dedicated Linux machine. The container keeps the installation disposable and allows a macOS developer to use the same recipe as Linux CI. |
| [Multi-container Slurm Compose cluster](https://github.com/giovtorres/slurm-docker-cluster) | Useful for distinct node filesystems, multi-node allocation and service failures. The upstream project provides ARM64 and AMD64 images. It has more services and configuration than the adapter checks require. |
| [Linux virtual machines](https://canonical.com/multipass/docs/latest/tutorial/getting-started/) | Prefer a VM when testing systemd, cgroup enforcement, mounts or OS configuration. [Multiple slurmd instances](https://slurm.schedmd.com/faq.html) on one Linux host are another option for logical nodes. |
| Authorised site partition | Required to check actual policies, mounts, accounting delays, resource enforcement and scale. |

This recipe uses process-group tracking with [Slurm cgroups disabled](https://manpages.debian.org/trixie/slurm-client/cgroup.conf.5.en.html). It cannot establish CPU or memory isolation, multi-host behaviour, storage visibility, site-specific cancellation permissions, preemption or requeue. Keep tests with injected faults for scenarios that are difficult to provoke deterministically.
