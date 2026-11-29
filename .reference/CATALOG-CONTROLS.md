# Finite coordinated catalog controls

Raw evidence paths in this report are relative to `research-coordinated-catalog/` inside `evidence.tar.xz`; see [EVIDENCE.md](EVIDENCE.md).

All eight final cases passed on candidate `52d10ef9bc62f51500fdf4cf43a5828667e1e824` (tree `eeb62670c872d6a94762a1e4cbc5b220344d9a91`). Each reached the actual catalog owner's `ready` state, matched all nine complete public tables against an independent process running baseline `6ad23dfc45831d6d4a412a46faa5c786f6d86e92`, and received its original resources and both actual child-process exits. Source, frozen observer and input hashes stayed unchanged in every final case.

These are **cold catalog-only controls** using the maintained staged-import fixture and a synthetic unpublished collection header. They deliberately do not publish an archive. The separate [complete F2 publication](FULL-PUBLICATION.md) establishes authenticated destination reading and final publication receiving. These two scopes must remain distinct.

## Geometry and finite results

`M` is the number of destination members, each importing the exact same shared history (`fanout = M`). `h` is the imported-history descriptor depth. `D` is the number of distinct external documentary references in original assertions that are subsequently retired. `K` is the number of retained checkpoint prefixes of the main shared journal, in addition to its original primary prefix. `W` is the variable `x` portion of the first checkpoint's non-output purpose string, in bytes; the fixed purpose prefix is present in both widths.

Every shared main journal contains eight complete entries, including a later full tail beyond every selected main prefix. Three foreign journal roots remain selected in every case, including `D=1`, so changing documentary incidence does not silently introduce additional reachable journal roots. The `h` and `K` variants reuse exactly the same full main-journal and foreign-journal bytes. `W=4097` adds exactly 4,096 non-output bytes to that main source. Private destination primaries are newly generated in each case.

The following is the compact count table. Each row has **exact nine-table equality and successful original receiving**. `P/I` counts returned rows at the low-level catalog point/iterator query seams. `S/A/L` gives public snapshots/assertions/memberships. `U` is the measured private uncached set-union pair count; it is not public output.

| Case | M/h/D/K/W | Cold journal bytes | Structure calls/bytes | Original documentary incidences | Private U | Metadata P/I rows | Public S/A/L |
|---|---:|---:|---:|---:|---:|---:|---:|
| m1-base (`final-m1-base/evidence/m1-h1-k1-d1-w1/result.json`) | 1/1/1/1/1 | 49,243 | 10/10,344 | 1 | 15 | 30/72 | 6/61/71 |
| m2-base (`final-m2-base/evidence/m2-h1-k1-d1-w1/result.json`) | 2/1/1/1/1 | 60,449 | 13/12,430 | 1 | 19 | 60/144 | 7/75/142 |
| m2-depth (`final-m2-depth/evidence/m2-h3-k1-d1-w1/result.json`) | 2/3/1/1/1 | 60,449 | 23/23,694 | 1 | 22 | 60/144 | 7/75/142 |
| m2-prefix (`final-m2-prefix/evidence/m2-h1-k3-d1-w1/result.json`) | 2/1/1/3/1 | 60,449 | 13/13,338 | 1 | 32 | 60/188 | 9/97/186 |
| m1-density (`final-m1-density/evidence/m1-h1-k1-d3-w1/result.json`) | 1/1/3/1/1 | 51,197 | 10/10,344 | 3 | 21 | 30/74 | 6/63/73 |
| m2-density (`final-m2-density/evidence/m2-h1-k1-d3-w1/result.json`) | 2/1/3/1/1 | 62,403 | 13/12,430 | 3 | 25 | 60/148 | 7/77/146 |
| m2-width (`final-m2-width/evidence/m2-h1-k1-d1-w4097/result.json`) | 2/1/1/1/4097 | 64,545 | 13/12,430 | 1 | 19 | 60/144 | 7/75/142 |
| m2-prefix-width (`final-m2-prefix-width/evidence/m2-h1-k3-d1-w4097/result.json`) | 2/1/1/3/4097 | 64,545 | 13/13,338 | 1 | 43 | 60/188 | 9/97/186 |

All complete table rows, generation/dataset digests, exact input hashes and original resource receipts are retained. catalog-controls-summary.json (`catalog-controls-summary.json`) collects the eight measured records and all nine public-table cardinalities without duplicating their large source manifests. Each linked result has its full counter map, per-turn cumulative work, selected snapshots, original source endpoints and oracle receipt. Each run's `baseline-oracle/complete-catalog.json` contains both complete row sets, with only `build_id` omitted.

### Member sharing

At `h=D=K=W=1`, increasing `M` from 1 to 2 adds one private primary of 11,206 bytes. The shared main source and three foreign sources are each ingested once in both cases. Native source input is 49,243→60,449 bytes across 5→6 distinct physical sources. Original documentary incidence remains 1; source proof acceptance remains 1. Prepared assertion rows increase 61→75 because the second private primary contributes its own rows, rather than causing another preparation of all shared rows.

Catalog point rows 30→60 and iterator rows 72→144 accompany public memberships 71→142. Membership scopes are `member` 6→12, `collection` 4→8 and `recorded-history` 61→122. The private work also remains visible: structural records verified 7→8, structure calls 10→13, and `U` 15→19. This is a finite shared-source witness; it is not a proof of a general asymptotic bound.

### Descriptor depth without more public output

With two members, increasing `h` from 1 to 3 preserves the exact shared journal bytes and selected public snapshot geometry. Cold journal input remains 60,449 bytes; prepared assertion rows remain 75, complete projected-field bytes 38,182, catalog point rows 60 and iterator rows 144. Public table cardinalities remain unchanged, including 142 memberships.

Depth still has real private cost: structure reads 13→23 and 12,430→23,694 bytes; verified descriptors 3→5, proofs 1→3, structural records 8→11, import dependency rows 1→3, dependency-edge/SCC visits 16→23, and `U` 19→22. Root dependency rows 7→8 and set enumeration leaves 23→24 are also recorded. The metadata-query improvement does not erase this structural or reachability work.

### Documentary incidence, including retired original evidence

For one member, `D` 1→3 increases the shared full journal by 1,954 bytes, original documentary rows 1→3, and their admitted bytes 550→1,650. Two members produce the same **three original incidence admissions**, not six. Their dependency-edge/SCC visits are 16→18; the one-member values are 13→15. The retained source owns the original documentary work even though those assertions are no longer effective.

There is additional required catalog output: assertion rows increase 61→63 for one member and 75→77 for two; memberships 71→73 and 142→146. All three foreign roots were already present before the change. Point metadata stays 30/60 rows respectively; iterator rows 72→74 and 144→148 track the additional recorded-history assertion IDs. Private `U` is 15→21 for one member and 19→25 for two. These separate counts avoid relabeling every private dependency traversal as public membership output.

### Distinct exact prefixes

At two members, `K` 1→3 uses the **same full raw shared journal**, the same original primary and the same three foreign journal bytes. Cold Native input and frame-point bytes remain 60,449. Native documentary incidence remains 1. There is no additional full-source validation per checkpoint prefix in this observation.

The two additional public snapshots legitimately increase output: snapshots 7→9, entries 13→26, assertions 75→97 and memberships 142→186. Native assertion-page output grows 75/59,237→97/76,035 rows/admitted bytes. Prepared canonical assertion bytes 47,531→60,893 and complete projected-field bytes 38,182→49,870 are charged explicitly. Point metadata remains 60 rows/14,590 bytes; iterator metadata grows 144/11,386→188/13,366 rows/bytes. Root dependency rows 7→9, structural records 8→10, SCC edges 16→20 and private `U` 19→32 are retained as work, rather than hidden behind stable upload-byte counts.

### Non-output width at both prefix counts

Changing `W` 1→4097 adds 4,096 bytes exactly once to cold source input and Native frame-point bytes: 60,449→64,545, both at `K=1` and `K=3`. The later unselected full tail is still included in these full-source admissions. Native assertion-page bytes, assertion preparation, catalog metadata rows/bytes and every public table row count stay unchanged within each `K` pair; the checkpoint purpose text is not copied into assertion facts.

This does **not** establish that all private set work is byte-width invariant. Observed `U` remains 19 for `K=1`, but is 32→43 for `K=3`; set-node reads 142→170 in the latter pair. Content hashes and selected-prefix identities change with the checkpoint bytes, and the newly generated private destination UUIDs also differ across cases. Canonical set shape and processing order can therefore change. These are concrete per-case counts; the `U` delta must not be attributed solely to the number of purpose-text bytes. Documentary page calls also include empty pages, so 7 calls can still yield only 1 original incidence.

## Counter boundaries and the complete publication comparison

The counters are **overlapping observations**, not additive cost buckets:

- `upload_reads.bytes`, `native_stream.bytes` and `native_frames.point.encoded_bytes` describe the same admitted full source at different interfaces in these controls. Each is 49,243/51,197 bytes for the one-member cases or 60,449/62,403/64,545 bytes for the corresponding two-member controls. Do not add them to claim triple bytes.
- `native_output_pages.assertion_page` counts admitted original assertion records returned by the completed Native snapshot; fact preparation then consumes those rows. For the two-member base, 75 rows account for 59,237 page-admitted bytes, 47,531 canonical original-row bytes, 38,182 complete projected-field bytes and 18,882 projection bytes. These are different representations of related work, not disjoint byte totals. Hint bytes are 0 in every case.
- `CatalogSnapshotFacts._one` and `._rows` observe low-level query results. Public adapter methods such as `object`, `binding_object`, `reference`, `rows` and `assertion_ids` wrap that work and must not be added again. The two-member base has 60 point rows/14,590 bytes and 144 iterator rows/11,386 bytes. Its higher-level `assertion_ids` yield 122 rows/5,490 bytes; those rows are already within the iterator layer.
- Native structural reads, original incidence, SCC edges and private set counters expose positive work outside the SQL metadata seams. They are not public catalog `L`. Old generic full-frame semantic scan seams have no calls in the candidate catalog path; that observation alone is not a zero-work claim.

The complete F2 fixture enters catalog with the same original terminal-owned Native corpus already completed. That warm catalog phase has zero upload-provider/Native-validation/frame input, but its earlier terminal phase pays 37,341 bytes at the relevant nested source interfaces, plus its structural/semantic work. In the present catalog-only fixture no terminal corpus exists yet; catalog itself pays the full cold ingestion recorded above. The zero warm-phase measurement cannot be generalized to the whole publication or to these cold controls. F2 and this matrix also have different fixture geometry, so their absolute counts are not a matched runtime comparison.

## Exact source, input and oracle identity

The final candidate is commit 52d10ef9bc62f51500fdf4cf43a5828667e1e824, with clean worktree and 2,184 recorded source-file hashes before/after each case. Every final observer consists of the same 16 hash-identical files; each frozen copy is retained under its run directory. Each case checks 325 selected candidate core/API/provenance module origins. The interpreter is the pinned CPython 3.12.3 workspace environment. SQLite, the maintained fixture’s one-member catalog batch, and intrusive wrappers are explicit fixture conditions; this is not a normal-security or latency campaign, and the limits were not increased (360 seconds for a catalog child, 60 seconds for its oracle child).

The input bank was prepared once under exact baseline 6ad, with source identity unchanged before/after preparation. UUID/time determinism was used only while preparing the shared material. Its identity manifest SHA-256 is:

`f67454241f29137c06f4482e3ac9bd6b0ea0e19dd0d6417046a2767a956f8d62`

The original primary prefix is 6,404 bytes, SHA-256 `afbf5d145ee987de918a4ac4a29bdf1e4b4363945d41a10ed5372742bdbf150d`. The complete main sources are:

| Shared source | Bytes | SHA-256 |
|---|---:|---|
| D1/W1 | 14,331 | `305383a05db29010a706e52d3b6ef6ebe809e6c3c658a891464e4e03ff424522` |
| D3/W1 | 16,285 | `679a1adf6bc75b8d7ffbd559266cb87ead45ac1f39448f8724b89bf75e101c5b` |
| D1/W4097 | 18,427 | `80f035b833d5d1984af6de2e2a47ae217b897a12f3bc79a6ea141f7807df3961` |

The three foreign raw journals are each 7,902 bytes and byte-identical across all controls. Every variant manifest carries their complete identities and each structural object. All twelve prepared shared variants are preserved, including the six unused combinations; eight final cases selected the six variants shown by their receipts. Preparation scratch is excluded.

For each case, the independent baseline child opens a runtime SQLite backup of that case's candidate catalog and staged sources, uses its exact final bindings/member identities, then recomputes the generic catalog with all seven frozen baseline policy/catalog modules. It enforces all 129 Native/contract/schema dependency hashes under the separate complete baseline tree; 237 selected baseline module origins are checked. The oracle verifies all nine complete datasets, dataset and generation identities, rolls back its diagnostic generation, verifies the original public rows unchanged, and receives its original Native summaries. Both actual process exits are received with exit code 0 and no timeout.

The complete public datasets are `snapshots`, `entries`, `assertions`, `profiles`, `values`, `text_chunks`, `edges`, `members` and `memberships`. Comparison omits only `build_id`; it does not normalize away artifact, assertion, entry, journal or generation identities. **Equality is exact within each case against its own independent baseline oracle.** Across separately generated cases, only the shared bank's byte identity is asserted. Fresh private UUIDs and changed source hashes prevent a claim of byte-identical complete datasets across cases merely because their row counts match.

## Original receiving and publication scope

A one-member case uses 5 actual catalog actors and a two-member case 6: existing registration/pin turns, build creation, one turn per member, and completion. The same retained primary-facts owner spans its relevant turns. Each result captures a live original owner before receiving, then checks all source readers exhausted/received, all actual single-turn finalizer/result-resource receipts complete, and all captured Native summary receipts complete. The maintained `_staged_imports`/`_case` context finally closes the original service. After that exact close returns, the observer checks the retained original owner is closing, its workspace received, its original corpus connection closed, and its shared-history child received. It does not substitute a fresh resource or a cleanup helper for those originals.

Catalog readiness leaves the collection unpublished in all eight cases. This fixture's service close is a recorded end-of-case receiving boundary; it is not evidence that final publication occurred or that its receipt was received before a publication transaction. The independent complete F2 and twelve owner guards cover the real terminal/publication transaction, rollback, committed lost acknowledgement, late raw-tail rejection and original retirement boundaries.

These imported fixtures produce `member`, `collection` and `recorded-history` scopes, with **no `input-history` rows**. They establish documentary retained-history behavior, not a complete causal-relevance matrix. The separately supplied causal catalog control and Native import-graph/target-map guards must be cited for their own scopes. No general import-DAG `E+L` bound follows from this table; actual structural, incidence, set-union, enumeration and public-output work remain separate terms.

## Preserved development attempt

`smoke-01` is retained as a **development source-changed failure**, not final qualification. Its individual catalog body, nine-table oracle and resource receipts succeeded, but the top-level identity check failed and the original process exited 1. Both recorded Git heads were `a051c6872022092a0efef3cfa667e8962a7fc267`; five files changed during the observation: Native `corpus_source.py`, Native `_corpus_order.py`, `test_corpus_completed_source.py`, `test_native_shared_history_views.py` and `test_archive_catalog_publication_receiving.py`. The frozen observer and input bank did not change. The raw result, launch, log, source manifests, original private primary and complete oracle output are preserved. Its counters are not mixed with the eight exact 52d rows above.

## Curated evidence and reproducibility limits

curated-artifacts.json (`curated-artifacts.json`) lists absolute source paths, repository-relative paths, byte sizes and SHA-256 for the reports, summarizer, frozen observers/baseline bundles, all fixed shared inputs, all final receipts/results/logs, the development attempt, each original private raw journal, exact member/binding requests and complete nine-table exports. build_manifest.py (`build_manifest.py`) only validates and summarizes already completed receipts; it launches no experiments and does not modify observers or production code.

Runtime configuration, credentials, custody state, bytecode, preparation scratch, workspaces and **all SQLite databases, including the baseline runtime DB backup, are not published**. The launch and receipt preserve the backup's hash and the outcome of its use. The original oracle command expects that omitted runtime backup; the curated package is not advertised as a stand-alone replay of that exact SQLite state. The raw synthetic journal bank, observer code, exact input identities and complete equal output rows remain reviewable. A new fixture execution would generate new private identities and would need its own same-case baseline comparison.
