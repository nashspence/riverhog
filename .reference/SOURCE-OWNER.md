# Completed Native source owner: contract and bounded work

This note describes the coherent candidate `52d10ef9bc62f51500fdf4cf43a5828667e1e824`, tree `eeb62670c872d6a94762a1e4cbc5b220344d9a91`, restored over the requested `6ad23dfc45831d6d4a412a46faa5c786f6d86e92` base and including the completed-source ports and explicit shared ordering. It combines a source-derived account, retained development unit evidence, and the final frozen-candidate Q experiment. It does not claim whole-product qualification or output-linear whole-path work.

The final Q launch and receipt are `final-52d10ef9-launch.json` and `final-52d10ef9-receipt.json`. Before and after execution, the commit, tree, clean status and all 2,587 tracked-file SHA-256 hashes were identical. The observer hash and each case's original input/source manifests were also identical. `native-source-final-52d10ef9.json` records the final files owned by this review; `native-source-freeze.json` preserves the earlier development snapshot.

## Ownership and acceptance

`CanonicalCorpusValidator` remains the owner of `corpus.sqlite3`. `CorpusSourceView` and `CorpusSnapshotView` borrow that original owner's lifetime. They open no connection, create no directory, retain no Session, and acquire no application lease. The existing upload owner supplies the independently admitted complete source endpoint and serializes use under its existing workspace, construction, epoch and job custody.

The source fact API establishes **complete indexed facts**, not application authority and not acceptance of a selected corpus. In particular:

1. The caller freshly admits the exact current complete source. An indexed historical prefix is insufficient to stand in for that complete admission.
2. `completed_source(full_anchor)` calls the existing `require_source_endpoint`, checking the complete journal/entry/sequence/JSON digest/prefix digest/byte-count coordinates against the indexed endpoint. It also requires the original output-header row.
3. `source.snapshot(selected_anchor)` independently checks the exact selected prefix in those source facts. It neither calls `select_source` nor changes the semantic root set.
4. The caller explicitly chooses semantic roots and separately completes `corpus.validate()`. The terminal's existing full-tail root scope is preserved; documentary prefixes are not silently promoted to semantic roots.
5. The application retains its fresh fences through provider exit, catalog transaction and publication. A Native fact view is not a commit acknowledgement, sealed-upload decision, durable publication permit, or substitute for an original receiver.

This separation is supported by the existing validation path. `JournalStore.accept` performs entry preparation, correction retirement and assertion staging, then `_StoredValidator.run()` and `_check_entry_recording()` for each accepted frame. A frozen complete summary therefore already has accepted entry-local prefix semantics. The new facts reconstruct a selected prefix from original assertion birth and retirement positions. Global selected-corpus reference, comparison and cycle obligations still require the independent corpus barrier; the retained late historical cycle test rejects as before.

Relevant source symbols:

- `packages/riverhog-provenance/src/riverhog_provenance/journal_store.py`: `JournalStore.accept`.
- `packages/riverhog-provenance/src/riverhog_provenance/corpus.py`: `_add_source`, `require_source_endpoint`, `_check_source_anchor`, `completed_source`, `history_closure`, `validate`, `_validate_registered`.
- `packages/riverhog-provenance/src/riverhog_provenance/corpus_source.py`: `CorpusSourceView`, `CorpusSnapshotView`.

## Facts retained in the existing database

The existing original `assertions` and `assertion_payloads` relations already retain the birth and retirement of each assertion. The new source-owned facts add:

- Per-entry original kind, recorded time and cumulative original assertion count, without rereading the entry body for catalog headers.
- An index over original assertion source order.
- Original documentary-reference incidences keyed by origin journal, sequence width, sequence and occurrence position. These retain references in later-retired assertions and preserve repeated original occurrences.
- The exact original fork per journal.

These are populated in the same existing `corpus_source_entry` savepoint as each accepted source entry. Documentary incidence is distinct from the effective graph and from the global deduplicated `refs` set. The original closure inspected all original assertions recursively; replacing that obligation with effective edges or current effective references would lose valid retired and documentary references.

The catalog receives detached `CorpusEntryFact` and `CorpusAssertionFact` rows. An assertion fact contains the original canonical payload, its exact introducing entry and its effective bit at the requested prefix. The effective test is the original half-open birth/retirement interval. A retired gap is not filled by an older effective assertion.

`documentary_incidence(after_sequence=...)` emits only an original source interval up to the selected prefix. The shared history owner uses that interval to build its dependency support once and reuses predecessor versions for older selected prefixes. The Native source port itself does not deduplicate away source occurrences or invent selected snapshots.

## Freshness and receiving

Every source view captures the original corpus source revision. Attempted extension with new entries increments the revision before new source atoms, so even interruption invalidates prior views conservatively. A fresh view may then be constructed only from a currently exact indexed endpoint. Logical view close and original owner close also reject subsequent access.

Each fact page checks exact source and selected-prefix currentness before and after detaching its rows. Iterators check the original owner/revision before yielding each detached row and perform full fences at page boundaries and completion. The scalar original assertion count also has a final fence. No SQLite cursor escapes a successful page.

Original source cursors remain registered until their actual `close()` succeeds. A failed close blocks further ordinary source operations; parent close retries the same cursor and receives it before releasing the database. It never opens a replacement cursor as evidence that the original received. Shared history and shared ordering children likewise remain reachable from the original corpus until their receiving succeeds.

The public passive `CanonicalCorpusValidator.requires_receiving` tells the application that the exact original owner must enter or finish its close/retirement path before more work. It composes corpus close begun, failed source cursor receipt, and history/order child receiving state. It performs no SQL and remains true after logical parent close begins. It is not a positive resource count. Ordinary authority, semantic or query rejection with confirmed cursor receipt does not set it. Connection factories continue to own connections or cursors they failed to return; the Native property does not replace those original construction receipts.

Cold or evicted owners reconstruct the same facts through existing Native admission. A changed complete endpoint, namespace, epoch, job, contract or application transaction cannot borrow an earlier completion merely because its prefix is known. Lost catalogue/publication acknowledgement does not turn these facts into a commit permit: the existing application transaction and durable receipt remain authoritative. This source layer adds no resumable application authority outside the original owner.

## Shared cycle storage is explicit

`CanonicalCorpusValidator(shared_order_storage=True)` is an explicit opt-in used by the existing primary facts owner. `_SharedCorpusOrder` runs the existing `_CorpusOrder` algorithm and budgets over namespaced work tables in the original corpus connection. It does not open another SQLite database or use the main-only factory for a child path.

Its `BEGIN IMMEDIATE`/`COMMIT` work boundaries map to an order-specific savepoint/release. Error rollback targets that savepoint only. A lost release acknowledgement may find the savepoint already absent; it does not authorize rollback of the caller's outer transaction. The child retains every actual cursor and blocks new use after uncertain receipt. Parent retention precedes schema effects. Child cleanup receives cursors and drops only its namespaced work tables; the original parent owns connection and namespace close.

The default independently admitted disposable-order behavior remains unchanged. The existing retained-workspace implementation is not silently switched to this path.

Relevant symbols: `_corpus_order.py::_SharedOrderConnection`, `_SharedCorpusOrder`; `corpus.py::__init__`, `_open_order`, `_close_orders`, `requires_receiving`.

## Source-layer work account

Let `W` be distinct complete source bytes admitted in an owner lifetime, `E` their entries, `A` their original assertions, `D` original documentary incidences, and `C` the required original assertion/entry output across distinct selected catalog snapshots. Identity widths and physical indexed database costs remain explicit.

- The terminal keeps its fresh full raw Native barrier. The new source view does not remove or weaken that check. A fresh attempt may revalidate `W`; an interrupted or cold attempt cannot reuse an old application success flag.
- Existing `_add_source` proves exact overlap and indexes only missing original frames. The additional source facts charge once with each new entry/assertion/reference. The implementation has no per-selected-prefix raw source replay.
- A selected snapshot reads original assertion payload bytes only when producing required output. Thus the former historical raw-prefix replay term is replaced at this layer by original source ingest plus `C`, with indexed metadata seeks and separately bounded currentness work. A larger correction reason that is not catalog assertion output changes ingest bytes but not repeated historical output bytes.
- Original documentary incidence can be consumed by disjoint source intervals. The shared history owner, not the fact page API alone, makes the lifetime-wide sharing claim.
- Original assertions are sought with the composite lower key `(sequence_width, sequence, assertion)` and upper prefix key; documentary incidence uses `(width, sequence, position)`. `EXPLAIN QUERY PLAN` selected both indexed lower/upper ranges and exact payload/entry joins. This avoids restarting a row scan at the beginning of a journal for each emitted item.

The two operation-owned page declarations are discovered by the existing `scripts.growth_contract` source scan:

- `riverhog-provenance.completed-source-assertion-page.growth/v1`.
- `riverhog-provenance.completed-source-documentary-page.growth/v1`.

Each page emits at most its positive caller row budget, admits original output field bytes before fetching payload, uses at most `6 + 2 * row_budget` SQL statements, and performs zero source-frame reads. The default byte admission reuses the existing Native entry atom cap. There is no new total corpus/history limit. An oversized next output raises before payload fetch; it is not skipped or reported complete. Iterator fences, source ingestion, metadata widths, decoding, database seeks and required output across distinct prefixes are separate terms.

These declarations do **not** establish a whole-path `O(W + C + L)` claim. Shared set-union work `U` and the relevance bound-root join work `Q` are private work independent of required public membership `L`. `Q-COUNTEREXAMPLE.md` gives an accepted finite family where `Q` grows quadratically while source and public output rows grow linearly.

## Finite evidence and limitations

### Final frozen-candidate Q experiment

The unchanged `q_probe.py` observer ran on the exact clean candidate above, with complete original fixture bytes retained under `final-52d10ef9/n2/inputs/` and `final-52d10ef9/n4/inputs/`. Both cases passed Native full-source/global-corpus/history validation and matched the independent **current generic policy branch**. Original summary storage, heads owners and corpus storage all received. This comparison is distinct from the root's separately frozen full-baseline, all-nine-table oracle and makes no timing claim.

The final counts reproduce the development result exactly: 2/4 distinct inherited target groups cause 6/20 bound-root visits and 12/48 negative empty-root subject queries, while public unique assertion rows are 37/57 and memberships are 62/94. The accepted counterexample and original manifests are detailed in `Q-COUNTEREXAMPLE.md`. It retains the private `Q` term on a coherent source; source/view reuse alone does not close the whole-path growth gate.

### Preserved development unit evidence

All logs below are retained next to the restored work root. These were development executions across evolving integration source; they have not been relabeled as final frozen unit qualification. Root owns the final application, policy and qualification gates.

| Evidence | Result and scope |
| --- | --- |
| `completed-source-development-01.*` | 11 passes; one setup error because strict warnings reject `record_property` under JUnit xunit2. The failed attempt is retained. |
| `completed-source-development-02.*` | 7 passes in 29.85s with xunit1: non-output width/prefix witness plus existing missing-frame, late-cycle, selected-prefix and endpoint guards. |
| `shared-order-development-01.*` | 8 shared-order cases passed; the final-fence test correctly rejected but had the wrong expected exception type. Failed raw result retained. |
| `shared-order-development-02.*` | 11 passes in 5.02s: the shared variant, corrected final fence and existing default-order refusal guards. |
| `completed-source-development-03.*` | Both source-owned assertion/documentary page witnesses pass in 11.37s, with row/byte/SQL/frame samples under explicit qualification numeric resources. |
| `source-receiving-development-01.*` | 3 passes in 1.06s: original source/order cursor receipt and normal source/query rejection versus history-close state. |

Strict scoped mypy and Ruff passed on the new source modules and changed Native source. The tests compare every selected prefix's original rows/effective bits/entry headers against independently validated prefix summaries, retain retired references/forks, reject all six changed anchor coordinates, reject incomplete/stale/closed views, refuse payload before byte admission, and preserve original failed receivers. Shared ordering tests prove a main-only factory is used once, unrelated uncommitted parent facts survive interruption/lost release acknowledgement, and a late historical selection still exposes the original cycle.

This review grants no publication authority and makes no claim about platform-wide product qualification. The root's application owner, complete publication, original receiving and independent catalog oracle experiments must be composed with these Native checks.

### Separate actual application causal control

The final frozen candidate also passed one n=2 actual upload/terminal/catalog-owner control with both source States causally used by a newly produced destination. The actual `CatalogSnapshotFacts` path produced eight input-history and thirteen member memberships, with exact State scope assertions. The independent separate 6ad process matched all nine complete public tables and all 129 dependency pins; original resources received and all before/after source/input/observer hashes matched. `CAUSAL-CATALOG.md` states the unpublished catalog-fixture scope and links the preserved evidence. This closes a finite application SQL-path coverage gap while retaining the U+Q growth obligations.
