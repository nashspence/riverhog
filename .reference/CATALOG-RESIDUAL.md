# Remaining catalog-owner shared-source reads

The terminal reference correction does not cover the later catalog projection. Two finite cases through the actual `ArchiveCatalogFinalizer(kind="catalog-projection")` and `_advance_catalog_canonical_index` demonstrate repeated shared journal bytes in that separate owner.

## Scope and exact inputs

The probe uses the maintained `_staged_imports` service fixture: actual journal upload/sealing, real historical import proofs and staged member histories. It supplies the maintained `_collection()` synthetic catalog header used by `test_initial_catalog_publication_waits_for_exact_canonical_index`, then executes the real index begin, two member turns and index completion. It stops before collection publication. This is a catalog-owner unit witness, not a complete archive-publication result.

Both cases have two members and the same 7,902-byte shared journal. Its selected historical primary prefix has 6,404 bytes; a later documentary correction retracts the selected delivery, and the full retained history remains required. Only the number of members importing that same history changes, from one to two. Native retained openings and generic history callbacks run normally; wrappers count returned chunk bytes, actual source checks and receiving without changing their results.

## Observed work

| Shared history use | Selected-prefix reads | Complete-source reads | Shared bytes returned | Retained Native admissions | Native current-source checks |
| --- | ---: | ---: | ---: | ---: | ---: |
| One member | 4 | 2 | 41,420 | 3 | 6 |
| Two members | 8 | 4 | 82,840 | 4 | 8 |

For these inputs, shared byte work is `F × (4P + 2J)`, where `F` is the observed import fanout, `P = 6,404`, and `J = 7,902`. Both cases produce two index members, four snapshots, seven entry rows, 47 assertion rows, 49 edge rows, 591 value rows and 557 text chunks. Membership links increase from 67 to 86. Those 19 additional links are required per-member output and are counted separately from the repeated shared payload reads.

Every observed current-source check returned true; all selected source endpoints were unchanged. Both cases reached index state `ready` and catalog phase `terminal`, with the collection still unpublished. All chunk iterators, retained summaries, history closure stores and original actor resources were received. Elapsed times, 48.359 and 49.624 seconds, include fixture construction and intrusive counters; they are not production latency observations.

## Attribution and limits

The base is `3597c8a11162cfd8b737b5d8817333ec114b8fa7`. These cases ran while the terminal callback candidate was being developed in the shared working tree. The exact source segments for `_advance_catalog_canonical_index`, `_StagedCanonicalCorpus` and generic `MemberHistoryClosure.summary_at` were subsequently verified byte-identical to the base; their hashes are recorded in the checks artifact. This does not qualify a final candidate commit.

The source explains the boundary: each member index turn creates a new `_StagedCanonicalCorpus` and a new generic `MemberHistoryClosure`; primary, root and snapshot selection call `summary_at`, whose cache hits still reread and hash the selected current prefix. That fresh-read behavior remains part of the generic provider contract. The terminal corpus from the earlier closure-validation transaction cannot be reused here without a separate owner and authority decision.

These two finite cases establish remaining repeated shared bytes on a real catalog caller. They do not establish the complete catalog's output-sensitive growth bound, a whole-path growth pass, publication correctness, or an approved latency budget. They motivate a separate catalog-owner review with required membership output and current-source authority kept explicit.

## Evidence and retained failure

- [Corrected probe](experiments/catalog_residual_probe.py)
- [Raw corrected cases](evidence/catalog-residual.json)
- [Attribution, source hashes and output checks](evidence/catalog-residual-checks.json)
- [Exact shared journal bytes](evidence/catalog-residual-shared-source.jsonseq)
- [Retained first probe failure](evidence/catalog-probe-first-attempt-failure.log)

The first probe reached real index completion but failed its own observation assertion because it watched `SealedJournalResultAdmission.verify_current`; Native opening actually uses `_SealedSource.verify_current`. No complete first-attempt byte result was saved. The corrected run observes the actual fence, and both corrected cases passed their assertions. The failure remains recorded as an instrumentation failure, not a product pass or failure.
