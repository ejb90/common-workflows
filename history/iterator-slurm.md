# Slurm iteration

The iterator controller stays on the submission host. Generated tasks inherit
scheduler settings through the existing workflow rules. The shared workspace
holds staged inputs, scripts and receipts. SQLite remains local.

The dispatcher uses the committed task for each generated address. Retries
retain the candidate and receive new attempt IDs. Reconciliation uses the
ordinary Slurm evidence checks before the controller can assess a result.
No future candidate is submitted in advance.

## Verification

- The full pytest suite passed 706 tests on Python 3.14.
- The iterator inspection, simulated Slurm iteration and mediation tests
  passed 28 tests each on Python 3.12, 3.13 and 3.14.
- Simulated tests covered mixed placement, array mapping, four bisection
  evaluations, delayed accounting and retry with an unchanged candidate.
- Ruff lint and formatting, ty, strict MkDocs and the distribution build passed.
- No real cluster was contacted. Installed-wheel resume and site acceptance
  remain on the delivery plan.
