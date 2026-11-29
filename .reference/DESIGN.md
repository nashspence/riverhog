# Decision and maintained-path scope

This reference answers [the focused continuation request](https://github.com/nashspence/riverhog/issues/991#issuecomment-7248134301) at `3597c8a11162cfd8b737b5d8817333ec114b8fa7`. It proposes one in-place correction in the existing terminal history-validation transaction. The publication path, archive format, normal production KDF, owner budgets and required receiving remain intact. It does not reimplement completed preparation or adopt the earlier neutral-history reference as policy.

## Work and dependency account

| Maintained owner | Necessary work and dependency | Repetition or unresolved boundary |
| --- | --- | --- |
| Source producer, journal preparation and `UploadJournalValidationOwner` | Capture the actual source; preserve exact input, replay and certificate bindings; run bounded Native semantic work; publish accepted progress with source/job CAS. The original session and workspace remain charged until received. | The existing outer seal request restores/checks preparation and publishes current progress for one retained unit. Its current contract cannot silently become a cached permission or an unbounded multi-unit loop. |
| Terminal `ArchiveCatalogFinalizer` transaction | Independently validate every complete sealed raw journal, index source facts in its disposable `CanonicalCorpusValidator`, traverse all required histories, and complete global corpus validation before recording completion. | Generic documentary lookup currently rescans a shared complete journal for each external reference. This is the selected correction. The transaction already owns the complete raw-admitted source index. |
| Payload, history, provenance and metadata publishers | Encrypt/authenticate actual payload and history; receive early journal custody; publish exact structures, volume metadata, provenance terminal/root, manifest, recovery descriptor and initial metadata in dependency order. | Representation, ciphertext and derivation work remain required. The observed fifteen ordinary-F1 creation calls are not fifteen logical key roots. See [the format account](FORMAT-ACCOUNT.md). |
| `ArchiveFinalizationPipeline` and original child owners | Select semantic work under the current claim; preserve the same original across lost feedback; receive required outcomes and transactional acknowledgements. | Repeated earlier-stage probes are candidates for an explicit finite-grant review, not evidence that fresh authority or receiving can be removed. |
| Catalog projection and subsequent full verification | Build exact per-member index memberships and commitments; verify committed ciphertext and complete bound-and-required and retained histories from the archive. | A new `_StagedCanonicalCorpus` and generic closure are opened per catalog member. Supported import fanout repeats shared bytes here. The earlier terminal corpus cannot outlive its transaction or substitute for this owner. |

## Why this change was selected

The selection follows composed growth, then complete-path contribution. Supported terminal cases independently vary root count and common journal extent and demonstrate a root/reference count multiplied by shared journal bytes. Existing imported-primary point selection prevents the analogous repeated-primary read in one supported terminal import fixture; that preventing invariant is retained. The selected patch removes the documentary-address scan from the actual terminal caller rather than globally trusting a summary cache.

Small direct reductions rank below this demonstrated byte term. Existing measurements identify retained seal admission/preparation and finalization selection as the next relevant boundaries, but their inclusive and cross-thread times overlap. No subtraction from the complete-operation timing is justified. Five later disposable validations account for about 2.629 seconds of selected advance intervals; removing them alone cannot explain the remaining elapsed operation. Removing two unused seal progress-stamp reads alone is also insufficient.

## Exact changed boundary

1. `CanonicalCorpusValidator.reference_anchor` selects one documentary assertion's original entry through the existing indexed `assertions`/`entries` tables. It verifies journal, assertion, referent, type and complete entry identity, including sequence and hash. Retired documentary assertions remain addressable at their original prefixes. This operation reads metadata, not journal payload or assertion bodies.
2. `MemberHistoryClosure` accepts an optional exact-anchor resolver. It normalizes the external reference, requires a `HistoryJournalAnchor`, and verifies that the returned journal and original `through` address match. Snapshot semantics and complete history traversal remain owned by the closure. Generic callers keep the existing authenticated source reads and final fences.
3. `selected_upload_terminal_reference_anchor` freshly admits the sealed source and validation job, requires the corpus endpoint to equal the **complete current source**, resolves the exact original address, then rechecks current source/job identity. A known shorter prefix is insufficient.
4. `_validate_staged_canonical_journal_set` supplies that resolver only in its existing held transaction, after all raw journals have been independently validated and indexed. Full `corpus.validate()` still follows history traversal. An interrupted attempt discards its disposable corpus and restarts raw admission. The original finalizer and its pending cursor remain owned across transaction failure; retry must keep that original until its required receiving completes.

The precise integration review is whether this owner may substitute those current endpoint/index facts for each documentary lookup's raw reread **within the same raw-populated, source-locked terminal transaction**. Supported source writers must obey upload/journal locks and sealed-byte immutability. The callback and corpus may not escape that lifetime. This is an explicit authority boundary, not a generic cached proof: metadata checks do not independently detect arbitrary out-of-band SQL payload mutation after the initial raw pass with unchanged metadata. Cold corruption remains subject to the complete raw barrier.

Growth declarations remain beside the existing owning operations and compose existing admission/currentness/endpoint declarations. No durable registry, alternate executor, new archive mode or stored checkpoint is introduced.

## Rejected and deferred alternatives

| Alternative | Decision and reason |
| --- | --- |
| Cached `prepared=True` | Rejected. Four executed last-record faults lose the required immediate rejection while the same Native owner advances. The witness does not claim false terminal acceptance. |
| Skip `summary_at` rehashes globally | Rejected. Generic mutable providers still owe fresh prefix reads and final fences; a unique-summary count is not a byte-work proof. |
| Reuse the terminal corpus across catalog turns | Deferred pending a distinct owner/authority decision. Its transaction and source locks end; `_StagedCanonicalCorpus` owns different retained state. |
| Larger row limit, larger loop or more workers | Rejected as the current answer. Native phase/control transitions and responsive coordination need an aggregate grant that also counts zero-row transitions. No ready-work/concurrency benefit has been established. |
| Pack or remove protected objects, lower the KDF, disable necessary retained state | Rejected for this faithful continuation. These change format, security or core custody obligations. |
| Delete unused seal stamps or later validation calls first | Subordinate to composed growth and owner semantics. Neither supplies a credible complete-operation convergence account. |

## Remaining design concern and finite next sequence

The result does **not** establish useful complete-operation performance or whole-path linear growth. Distinct selected prefixes can still require the sum of their extents and repeated Native semantics. Import reachability, cycle checks and structural page traversal remain unresolved; generic catalog and recovery readers retain fresh reads. The [catalog witness](CATALOG-RESIDUAL.md) demonstrates a real remaining fanout term rather than relying on a hypothetical caller.

First evaluate this exact patch and its source/currentness/interruption witnesses. Then resolve shared-source reuse within the catalog owner, preserving required per-member output and fresh authority. Next review a finite grant in the existing retained validation owner, with aggregate row, source-byte, work-byte and control-transition bounds and the existing confirmed-prefix/CAS and receiving semantics. Review finalization grant composition only with an equivalent original-feedback and current-claim proof. [The authority account](AUTHORITY-NOTES.md) specifies these review decisions and the counterexample.

Only after those decisions should another small admitted normal-security complete-path observation judge the remaining operation. Existing normal-scrypt18 F1/F2 observations, 61.900/114.639 seconds including receiving, remain the available raw context. Their uncontrolled single samples establish neither a slope nor causal savings. The new reduced-KDF diagnostics are correctness/count evidence, not replacement latency observations. Missing current profile/resource admission leaves performance acceptance unqualified. PR #1011 qualification continues independently.
