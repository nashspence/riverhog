# Catalog source-authority review

## Exact source

Requested base: `6ad23dfc45831d6d4a412a46faa5c786f6d86e92`, tree `5f600a351747f8fd2cdcab1e1ab8c6b27db6ad43`.

Separately inspected PR #1012 later head `860f3197cbcd67fce5da7860579c18e881e0027c` and main `3df618a29aa85fdee07a7825dca88e7ca126429e`. Both have tree `c26eb97a280f91b93a2713ba23262c4ecc5cb998`. Relative to requested base, production owners are unchanged. The two changed files are `.github/workflows/contract-pages.yml` (locked package-only bootstrap) and `tests/unit/test_upload_terminal_reference.py` (aggregate growth observation shape, separate detailed profile). Do not claim those later trees were behaviorally qualified by the exact-base runs below.

## What existing authority proves

Native `_entry_replay._publish` publishes a frame and its prefix only after the entry's semantic and recording work. `JournalValidationSession.advance` cannot admit the following frame until that publication returns to the frame phase. Thus a complete accepted Native source contains independently accepted local Native prefixes; a later correction cannot repair an earlier locally invalid frame that would already have failed admission.

That does not provide a historical effective graph. `JournalStore.assertions` stores original creation sequence plus current active state, without retirement sequence. `JournalSummary.anchor_at` and `reference_anchor` expose exact accepted documentary headers; neither promises an effective historical view. Original retired assertion addresses remain valid documentary addresses.

Local Native acceptance also does not replace exact selected-corpus acceptance. The maintained historical-cycle test accepts a corrected full source and child, then rejects the corpus when an earlier selected prefix reintroduces the withdrawn reverse edge. The terminal barrier must still finish its selected-source global obligations.

`CanonicalCorpusValidator` already stores birth/retirement intervals and exposes exact point `historical_assertion(anchor, object_id)`. Its original documentary references are kept in a global `refs(value BLOB PRIMARY KEY)` relation, without a source/prefix-qualified enumeration port. Its transient workspace is owned by the attempt; it is not an authorization cache.

## Concrete unsafe shortcut

The standalone synthetic probe `catalog_authority_counterexamples.py` creates an external reference in an extension's `evidence.source`, then withdraws the extension by a valid correction. Full Native validation succeeds. The original documentary reference count is 1, catalog external core-edge count is 0, and current Native effective external-reference count is 0. The actual generic closure nevertheless discovers both journals. Exact historical lookup finds the extension before retirement and its absence after retirement; original documentary address resolution remains intact. The original closure and summary are fully received.

This disproves replacing the documentary closure scan with existing core edges or current effective Native externals. The same issue also occurs in typed segment boundaries and native metadata. The owning grammar is `inspect_documentary_node`: exact external references terminate traversal; opaque `{type: "json", value: ...}` wrappers do not expose embedded references.

## Least invasive reuse rule

Reuse complete existing catalog snapshot facts for the exact `(build, journal, prefix)` under the current archive generation/root/provenance and core/extraction contract pins. Every source-derived query must retain the supported current sealed-source/job protocol. An exact selected prefix does not let a shorter replacement complete source borrow a previously indexed longer endpoint.

The generic index API permits a committed snapshot header before bounded entry/assertion pages. A header alone therefore proves no complete projection. Initial-upload staging currently writes an entire snapshot and member cursor in one transaction; reuse must remain private to that explicit invariant, or introduce an explicit completed-snapshot decision checked by every consumer. Later rollback/lost acknowledgements cannot be replaced by a process-local staged-positive bit.

The smallest additional projection is the original documentary obligations for the selected exact prefix, including retired assertions and original fork. It belongs alongside the current rebuildable catalog projection and must be produced once from admitted Native input with the owner grammar. Reusing the existing graph-edge roles would conflate documentary preservation with relevance/graph semantics.

The package-side port should explicitly accept an admitted exact snapshot's dependency result, not masquerade as `JournalSummary`. Prefer a context-managed callback binding the exact requested anchor and yielding original references plus optional fork. The closure retains exact reference resolution and marks its worklist item done only after callback final fences and receiving succeed. Generic mutable providers retain their current authenticated reads, replay, and final read fences by default.

## Existing #979 primitives versus active caller composition

`canonical_discovery_dependency_facts`, `canonical_discovery_journal_lookup`, and `canonical_discovery_documentary_selectors` landed in `be483fd6` (#979). They are current, independently meaningful owners, not automatically discarded #994 code. They already handle original documentary-reference streams and birth/retirement selection.

However, their input contract requires `QualifiedJournalSource`, `JournalFactExtraction`, completed discovery journal tasks, acknowledged assertion fact children, and segmented stream terminals. The actual upload catalog actor and archive-only rebuild do not populate that projection. Activating it here would introduce a second private work database/driver and duplicate canonical/scalar extraction; its full metadata owner additionally requires archive admission, discovery jobs/build and worker epochs, and kernel custody. The small current-catalog projection extension is more focused than adopting that pipeline.

#1007 explicitly preserves valid #979 proofs while abandoning #994 and #995–#1000 architecture requirements. Its maintainer comment 7239383586 says that all-off unpublished crashes/non-transient errors may fail the upload and restart from original sources; independent recovery of published archives remains intended. Neither a source API gap nor unintegrated existing machinery proves an impossible product intent.

## Lifetime and failure requirements

- `prepare_upload_journal_result` locks and verifies exact sealed source and job fields; its detached admission's `verify_current` performs the final exact metadata fence. This grants only the source-owned operation under its current transaction.
- `open_upload_journal_result` uses the original `UploadJournalResultOpening`, original shared kernel lease, complete confirmed Native progress, catalog pin, certificates and frozen workspace. Missing/changed workspace is not silently recreated or replayed by that opening.
- A catalog `_StagedCanonicalCorpus` and its session-bound callbacks do not outlive the catalog turn. Eviction retires the original opening, and an independent last borrower can keep its original construction/grant and lease alive until it receives.
- `ArchiveCatalogFinalizer` owns one exact turn. It retains before/after cursor or publication receipt across uncertain commit feedback. A committed lost acknowledgement receives the original result; rollback retries the same original operation. Do not replace that actor with a fresh cursor after uncertainty.
- Generic callback failure, changed source, incomplete projection, or failed final receiving must leave the snapshot obligation pending and fail the attempted publication.
- Required output includes the sum of materialized distinct prefix extents and per-member scope memberships. Only repeated same-prefix payload/revalidation work without corresponding output is removable by this reuse.

## Finite baseline checks executed

Exact requested base, pinned repository Python 3.12.3 virtual environment:

1. `test_terminal_reference_rejects_a_shorter_current_source_even_when_its_prefix_is_indexed`
2. `test_changed_source_during_readonly_admission_releases_the_untransferred_lease`
3. `test_retired_sealed_reader_keeps_its_original_grant_until_last_borrow_receives`

Result: 3 passed in 12.16s. JUnit: `catalog-authority-custody-baseline.xml`.

4. `test_late_historical_selection_preserves_retracted_corpus_cycle_obligations`
5. `test_complete_generation_requires_every_snapshot_row_and_has_content_identity`

Result: 2 passed in 10.55s. JUnit: `catalog-authority-prefix-baseline.xml`.

These are finite owner correctness checks, not a complete publication or production-budget qualification. The synthetic documentary counterexample result is `catalog_authority_counterexamples.json` beside its reproducer.

## Coordinated candidate and frozen qualification

Candidate `1c88ccf894c2effab77debf2bbaf87fc54d2f8c5`, tree `86a32bc0a501ceeda9f35ecd85dfcabe84433a6b`, parent requested `6ad23dfc45831d6d4a412a46faa5c786f6d86e92` now implements the recommended projection and package ports. The package exports `HistorySnapshotDependencies(anchor, references, fork_anchor=None)` and the optional context-managed `MemberHistoryClosure.snapshot_dependencies` callback. Provider final exit precedes worklist completion; wrong result/request anchors, invalid result types, and suppressed incomplete traversal cannot become successful closure. The generic authenticated provider path remains.

The unchanged shared selected-delivery predicate is now public as `selected_delivery_occurrence_from_facts`; both the summary wrapper and historical corpus support delegate to it. Current source admission and exact effective-prefix lookup remain caller responsibilities.

Independent provider review found a new wide-integer serialization issue in the first draft of `projection_identity_json`: valid sequence63/BigInteger controls could exceed exact canonical JSON numeric representation. The root corrected this to exact string encoding; a no-large-allocation regression covers `2**53 + 1` and `2**63 - 1`. Potentially wide Occurrence materialization hints are separately fetched only for initial member-policy verification, avoiding repeated State-query hint reads.

Final finite qualification on the frozen candidate: **22 passed in 195.13s**. This comprises 6 provider/wide-control cases; 11 package closure-port, selected-delivery, and generic fresh-read cases; and the 5 historical/custody/completion guards above. Lost acknowledgement cases distinguish rollback from actual commit while retaining the same original actor. Changed job, changed extraction contract, and mutation during a warm fact query reject without losing prior committed support; retry uses that same original. The next member's fresh corpus cache reuses both shared prefixes without reopening that shared Native source. Original Native summaries and actor result resources receive.

Before and after HEAD, tree, parent, clean worktree and SHA256s for all 20 candidate files are identical. The source-owned qualification numeric environment is explicit in the receipt. Raw artifacts: `catalog-authority-final-qualification.json`, `.xml`, `.log`; reproducer `catalog_authority_qualification.py`. Earlier provider runs spanning the hint/DDL edits are development-only and are not used as exact candidate qualification. The initial two scoped Ruff E501 findings were fixed; the initial lint output remains preserved separately.

No further semantic/currentness defect was found in the reviewed supported path after those corrections. This is finite source-authority/correctness qualification, not whole-path growth or production timing acceptance; the independently owned complete-publication witness and growth observations retain their own scope.
