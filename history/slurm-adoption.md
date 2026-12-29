# Lost Slurm submission acknowledgements

The [recovery guide](../docs/guides/recovery.md#recover-a-lost-slurm-acknowledgement) covers operator use. The original acceptance criteria follow.

Recover batches whose steps are still `submitting` with a batch token and no
job IDs. The token is already the Slurm job name. A controller can accept
`sbatch` before the submission host records the reply.

1. **Record submission identity.** Before invoking `sbatch`, persist the
   intended cluster, submitting user, and earliest submission time alongside
   the existing batch token and member claims. Use the frozen `index.json`
   and compare its addresses, attempt IDs and indices with SQLite. Make any
   schema change additive. Older runs can be inspected, with adoption allowed
   only when the original identity can be established from saved evidence.
2. **Preview candidate allocations.** Add a read-only
   `reconcile DIRECTORY --adopt-batch TOKEN` preview. Search the intended
   cluster's live queue and accounting for the exact token in a bounded
   submission time window. Combine records for the same allocation across
   sources, distinguishing allocation and array element records from Slurm job
   steps. Report the candidate ID, cluster, user, observed indices and any
   missing or conflicting evidence. A single job must match a singleton
   claim. An array must account for every frozen index, including elements
   that have finished or are still pending. Zero matches, competing
   allocations, incomplete history and unavailable queries stay unresolved.
3. **Adopt an explicit candidate.** Require
   `reconcile DIRECTORY --adopt-batch TOKEN --job-id ID --apply`. Recheck the
   candidate under the existing batch claim lock so an active submission
   retains ownership. Keep scheduler calls and manifest reads outside the
   SQLite write transaction. Recheck the entire batch in one transaction and
   attach the allocation ID or its element IDs to the unchanged attempts
   atomically. Record the adoption and its evidence. A repeated apply for the
   same allocation is a no-op. A stale selection, different ID or conflicting
   recovery decision leaves the saved state intact. Treat adoption and
   `--fail-attempt` as separate operator decisions.
4. **Reconcile the adopted allocation.** Use the saved cluster identity for
   later queries and cancellation. If cancellation is already requested or
   races with adoption, commit the job IDs and route termination through the
   existing cancellation path. Keep adoption separate from launching more
   work. Ordinary reconciliation settles the attempts from terminal scheduler
   evidence, receipts and output verification. Missing acknowledgement,
   accounting or receipt evidence never triggers resubmission.
5. **Verify and document.** Use simulated Slurm and actual wrapper scripts.
   Cover loss of acknowledgement and a crash before saving it, singleton and
   array adoption, split live and historical records, delayed evidence,
   mismatched identity or index maps, stale previews, repeated apply,
   concurrent submission and recovery, and cancellation during adoption.
   Assert preview leaves SQLite and shared files untouched, adoption preserves
   the frozen mapping, and the original batch is submitted only once. Update
   CLI and recovery guides with preview, apply and unresolved examples. Keep
   isolated and real-site results separate. Real submissions and cancellations
   require an authorised cluster, account and partition.

## Implementation and verification

The existing event evidence table stores one submission identity per batch
before the scheduler call. No migration is needed. The host records the
original members and the controller and user identities. Discovery checks
submission timestamps from the recorded UTC second through 90 seconds later.
This allows for the 30-second client timeout and controller latency. Clock
skew outside that window leaves the batch unresolved.

Simulated clients and Bash wrappers exercised lost replies, a crash before
saving the reply, split live and historical array records, incomplete or
conflicting evidence, repeated apply, competing recovery and cancellation.
The 17 focused cases passed on Python 3.12, 3.13 and 3.14. Site-specific
routing, accounting formats and clock behaviour remain under Gate 5.
