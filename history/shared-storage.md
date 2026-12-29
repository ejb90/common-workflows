# Shared directories and result stores

Serial siblings can use a full owner address to share one directory. The
runner checks declared paths before launch and rechecks prior output digests
during staging and verification. Trusted Bash commands can still change files.
An invalid change fails verification and cannot be undone by the runner.
Forks copy verified contracts into a fresh run. Retry isolation requires moving
whole directories, so sharing participants must use a fork for recovery.

The shared filesystem backend checks an operator-provisioned identity marker
and uses the local store's private staging and atomic rename. Remote publication
uses conditional HTTP writes and verifies blobs before committing a manifest.
Both preserve result IDs and relative artifact paths.

Read-only references remain unsuitable for mutable checkpoints and visualisation
trees. A filesystem link alone gives no immutability guarantee across hosts or
after relocation. Keep verified private copies until a backend can guarantee
immutable references for their entire lifetime.

Local Bash, simulated Slurm and loopback HTTP tests cover nested ownership,
forks, conflicting writes, marker changes, concurrent publication, checksum
failures and cross-run restarts. No production endpoint, shared HPC mount or
live scheduler was used.

The focused Nox matrix passed on Python 3.12–3.14, including interrupted
HTTP transfers, workflow restarts and the documentation tests. Ruff, ty,
strict MkDocs and the distribution build passed. A fresh wheel ran two serial
tasks in one directory and verified the published result against a local
directory with a shared-store marker.
