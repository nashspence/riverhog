# Independent authority review: terminal documentary references

## Decision and scope

No authority blocker was found in the selected terminal-only correction. It reuses documentary facts already read, hashed and independently validated during the **same owned terminal catalog transaction**. It does not turn frozen source metadata into a proof of immutable payload bytes, reuse a corpus across transactions, or grant the later catalog projection this authority.

The reviewed product changes are `CanonicalCorpusValidator.reference_anchor`, the optional `MemberHistoryClosure` reference resolver, `selected_upload_terminal_reference_anchor`, and the wiring in `_validate_staged_canonical_journal_set`. The base is `3597c8a11162cfd8b737b5d8817333ec114b8fa7`. This review concerns the candidate's local authority boundary; it is not complete final-source or production qualification.

## Why this owner can reuse the facts

The actual finalizer owns the upload row/construction lock, original workflow claim and current catalog transaction. Its complete raw pass admits every staged sealed journal, independently validates its exact bytes and tail, adds those facts to the disposable corpus, then verifies the source/job admission. History resolution begins only after that loop completes. Final corpus validation and execution-completion checks remain afterward.

Every new reference callback performs the following work:

1. `prepare_upload_journal_result` freshly selects and locks the current source and validation job and checks their exact source, capture, terminal, catalog, progress and worker binding.
2. `require_source_endpoint` requires equality with the **complete indexed source endpoint**. An otherwise valid shorter historical prefix cannot borrow facts from an older, longer complete source.
3. The point query verifies the exact journal, original canonical entry including sequence/hash, assertion, object and type, and verifies that the joined entry identity is the assertion's original entry. It returns that entry's prefix digest and byte count. Retired documentary assertions remain addressable at their original entries.
4. `admission.verify_current` repeats the source/job identity check after the query before returning the anchor.

The generic closure additionally freezes the original journal/through coordinates before invoking a resolver, requires a real `HistoryJournalAnchor`, verifies those coordinates on return, and checks that its own owner remains open. Its callback contract leaves exact assertion/referent/type checking with the supplying owner; the terminal implementation performs those checks in the corpus query.

The point query supplies an address, not acceptance of the historical effective graph or the whole corpus. Snapshot validation and complete history traversal stay with the closure. The ordinary provider path, including fresh reads and hashes on cached summaries/references, remains available unchanged when no resolver is supplied.

## Authority limits

Supported append operations acquire the same upload/journal locks and reject journals outside `accepting` or uploads outside `open`. SQLite's writer admission excludes another supported writer; PostgreSQL source/job row locks preserve the selected rows under the supported ownership protocol. The callback and its corpus end with this transaction. Interruption disposes that attempt's corpus and closure; the original `ArchiveCatalogFinalizer` remains pending with its exact cursor/preimage. The same original actor retries that work with a new complete raw pass and becomes non-pending after successful final receiving. Disposable corpus lifetime must not be confused with permission to replace the pending actor.

Those facts do **not** mean metadata equality detects an arbitrary direct chunk-content SQL update that bypasses the owner protocol after the raw pass. The candidate explicitly states this limitation. Neither an unchanged digest field nor equal frozen metadata is being asserted as independent byte immutability. Bad source, capture, worker or job-state changes must reject. A fresh internally valid opaque `Job.version` revision before admission may be accepted: the operation selects current authority. Changing that revision during point selection must fail the final current check. The tests preserve this distinction.

The catalog projection is a separate owner. Its per-member generic closure still rereads shared prefixes; the [catalog residual report](CATALOG-RESIDUAL.md) records the two executed cases and required membership-output distinction. It must not inherit this terminal corpus without its own current-source and receiving contract.

## Adversarial coverage inspected

The candidate tests cover all original documentary address coordinates; agreement with the generic oracle for retired/replaced assertions; missing/partial population and closed ownership; a shorter current complete source; current source hash, capture version/attempt, worker epoch, job state and opaque revision changes before and after lookup; invalid or mutated callback results; cold raw corruption; complete raw population before callbacks; interrupted-attempt disposal and fresh retry. The test harness verifies original source/cursor/resource receiving.

I independently read the implementation agent's final source and execution logs and matched the current SHA256 of all four production files to the before/after snapshots in each relevant run:

| Focused execution | Result | Evidence |
| --- | --- | --- |
| Package reference, endpoint and generic history cases | 53 passed, one larger-than-cache case deselected; 61.87 seconds | [Package log](evidence/growth/tests/growth-package-qualified-tests.log) |
| Complete five-case service invocation | Four passed, including actual terminal fanout; one failed on the test's obsolete receiving expectation; 99.79 seconds | [Service log](evidence/growth/tests/growth-service-complete-tests.log) |
| Corrected original-actor corruption/interruption/retry case | One passed; 32.69 seconds | [Receiving log](evidence/growth/tests/growth-receiving-final-tests.log) |

That is 58 distinct focused cases passed across the recorded runs, not a claim that one complete service-file invocation was entirely green. Earlier fixture artifact-ID and final-staging-turn failures remain in the implementation agent's logs. This review identified the receiving expectation error: a failed body must retain its original actor, while receiving disposable resources. The corrected executed test now proves that contract instead of replacing the actor.

[Source hashes and review checks](evidence/authority-review-checks.json) record the exact attribution. `git diff --check` also passed. No duplicate test run was needed after the concrete receiving gap was corrected and executed.

These are focused local checks. Complete required CI, the tested merge checkout, PostgreSQL runtime behavior, whole-publication growth and approved production budgets remain unqualified by this review. The qualification numeric policy used for these tests is not production latency admission.
