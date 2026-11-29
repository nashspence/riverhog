Evidence paths in this report refer to `lifecycle/` inside [evidence.tar.xz](evidence.tar.xz). Links to raw evidence open that bundle; the original report is retained there unchanged.

# Existing authority and original-receiving controls

These are five maintained tests on exact main `3df618a29aa85fdee07a7825dca88e7ca126429e` / tree `c26eb97a280f91b93a2713ba23262c4ecc5cb998`. They exercise the existing owner boundary reused by the design. They do **not** qualify a compact generation, changed proof index, retained transfer owner, revised custody commitment, or changed member-evidence selection.

| Existing test | Risk covered | Observed result |
| --- | --- | --- |
| `test_upload_journal_result_admission.py::test_detached_admission_checks_live_authority_in_a_new_short_transaction[source]` | A previously valid detached admission cannot authorize a source whose capture version changed in a separate transaction | Passed in initial run |
| `test_terminal_completion_primary.py::test_required_completion_rejects_changed_current_member_primary` | Terminal completion rejects a changed current member primary and does not publish successful closure/completion state | Initial fixture setup failure; passed on the sole approved retry |
| `test_primary_facts_lifecycle.py::test_uncertain_sqlite_close_retains_lease_and_exact_charge_until_original_receives[True-corpus]` | Actual SQLite close succeeds but its reply is lost; original workspace/connection charge stays held until the same owner receives its retry | Passed in initial run |
| `test_archive_catalog_finalizer.py::test_original_catalog_turn_retains_native_receiving_after_committed_body[False]` | The original Native final callback fails before release; the committed body is not replayed and the same retained resources receive on retry | Passed in initial run |
| `test_imported_history_receiving.py::test_imported_terminal_receives_original_commit_or_rebuilds_rolled_back_attempt[True]` | Imported-terminal commit acknowledgment is lost; the same finalizer receives the committed result without new reads, validations, corpora or closures | Passed in initial run |

All paths above are under `tests/unit/`.

## Preserved run history

The initial one-process run selected exactly five cases: **4 passed, 1 failed**, original pytest exit **1**, wrapper wall **98.517264512 seconds**. The changed-primary fixture failed before reaching its intended substitution because the qualification numeric resource identity was absent from the environment. Its cleanup measurement wrapper also asserted that an unopened namespace directory existed. The complete first traceback is preserved; this attempt does not establish that case's intended authority rejection.

The sole approved retry selected only that affected test. The wrapper called the maintained `bind_numeric_environment(environment, qualification_numeric_policy())`; it did not change source, tests, dependencies, or numeric limits. The repository's profile remained `qualification`, `max_work = 907920445364`, `max_integer_bits = 84`, with loaded reader SHA-256 `4f08bc6148007c7194b2451cdd885b04ada30806b6ee1f6c5e6d29433885720a`. Result: **1 passed**, original pytest exit **0**, wrapper wall **50.894020361 seconds**. These durations describe the control executions, not a product-performance comparison.

The original run retained 30 scoped source hashes before/after; the retry retained 33, adding the numeric policy/reader sources. Both source identities were unchanged. After the retry, all **2,575** files matched the parent's full pre-run source manifest, and the repository remained clean at the same commit/tree.

## Evidence

- `controls-main-3df618a2/`: initial command, frozen observer, observer identity, before/after source receipts, original stdout/traceback, xunit1 XML, and original-process exit/timing receipt.
- `control-retry-main-3df618a2/`: the same evidence for the single retry, including the exact numeric environment and full-source check.
- `run-controls.py` and `run-control-retry.py`: standalone research launchers. Each run also retains its own verbatim observer copy; the failed observer was not rewritten.
- `source-audit.json`: audited exact-main sources and final report identity.

No broader suite or further experiment was run by this observer.
