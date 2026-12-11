# BigQuery async driver prerequisites

Worktree: `.worktrees/fix-bigquery-driver`; branch: `fix/bigquery-driver-async-arrow`; base: `dev`.

Scope comes from the seven asyncdb prerequisites in ai-parrot's
`sdd/proposals/bigquery-graph-db.proposal.md`.

1. Offload SDK submission, completion, pagination and hydration through `_thread_func`.
2. Keep cancellation visible by returning outside `query` and `fetch` finalizers.
3. Unpack `execute` in `fetch_one`, following the base single-row dictionary/None contract.
4. Support ADC/workload identity and explicit service-account files; resolve the client project.
5. Add lazy dataset provisioning and dataset/table lifetime, clustering and partitioning options.
6. Correct write dispositions and schema handling; await bulk load completion.
7. Add Arrow reads and Parquet-buffer uploads, with worker-owned buffer lifetime on cancellation.

Files: `asyncdb/drivers/bigquery.py`, `tests/test_bigquery_driver.py`, this plan.
No new dependencies: PyArrow and BigQuery SDK packages already exist in `pyproject.toml`.

Validation: build the worktree's Cython extension; run credential-free regression tests
with the worktree first on PYTHONPATH. Verify off-loop SDK execution, cancellation,
ADC, provisioning properties, load-job errors, all write dispositions and Arrow round trips.
Store command output in `artifacts/logs/`. Review the diff before committing and opening a PR to dev.

Risks: cancelling an asyncio task does not cancel a running SDK worker or a remote job.
Native query/execute results remain lazy SDK row iterators for compatibility.
No live GCP mutation is required for the regression suite; live ADC/Storage API validation
requires a configured project, credentials and permissions.

Validation result: 129 tests passed (56 BigQuery regressions plus optional-driver
and exception tests). Local Cython build, Black checks and git diff whitespace
checks passed. SDK calls were mocked; Arrow/Parquet serialization was real.
Live GCP integration tests were not run.
