# Incidence-first relevance: a feasible next algorithm, with explicit private costs

This responds to integration comment [7255623750](https://github.com/nashspence/riverhog/issues/991#issuecomment-7255623750). The accepted Native/upload/catalog boundary is retained. This is an algorithm proposal and one small access-path/Native-point observation, not another product patch, a passing general growth verdict, or product qualification.

The inspected product source is exact candidate `52d10ef9bc62f51500fdf4cf43a5828667e1e824`, tree `eeb62670c872d6a94762a1e4cbc5b220344d9a91`. All 2,587 tracked files remained unchanged. The existing accepted Q observations and actual causal catalog control remain separate evidence; this report does not reclassify either as complete causal archive publication.

## Decision proposed

Use a transparent baseline before extending the persistent trie: share exact source/structure admission, keep accepted **direct** root-set records, and traverse each requested member history with a visited worklist. Query actual effective extension incidences before testing their membership in those direct sets. Do not construct a State-by-root relation or union every ancestor's transitive roots in advance.

This removes the demonstrated empty-root cross-product: when an endpoint has no matching incidence, no bound root is enumerated or tested for it. It does not remove every projected-join difficulty. The proposed bound explicitly charges per-member reached edges, applicable selection/root-set links, incidence candidates, rejected intersections and duplicate work. Whether those owner costs satisfy the repository's intended declaration is the narrow maintainer decision; the proposal does not relax an existing declaration by itself.

## What the maintained source actually does

`canonical_discovery_relevance.py::member_relevance.mark_bound_history` obtains an exact State, Occurrence, Artifact and every effective generation Activity at the selected primary snapshot. It checks whether the selection is the member's own or belongs to the causal State relation. It then enumerates every bound root and queries each endpoint's external key, plus a conditional local alias. The local alias requires the same journal and exact equality of `selected.reference(local_id)` with the external endpoint. The final `scopes` primary key deduplicates `(journal, prefix, assertion, scope)`; `relevance_expanded` only deduplicates identical selector keys. Different negative State/root keys still cost work.

`canonical_discovery_relevance_facts.py::project_fact`, `fact_keys` and `reference_key` already preserve the required narrow fields. `extension-subject` is emitted only for an **effective extension at that exact snapshot**. Its key is the complete canonical subject reference. Other selectors intentionally retain original documentary rows: removing a retracted extension's effective key must not remove its recorded-history assertion.

`catalog_provenance_support_models.py::CollectionProvenanceRelevanceKeyRecord` currently has primary key `(build, journal, prefix, selector, target, assertion)`. It supports a point within one snapshot; it is not a selector/target-first access path across snapshots. `CatalogSnapshotFacts.rows` uses this exact snapshot-qualified shape. A loop-order change alone does not supply an efficient inverse lookup.

`UploadCatalogFacts.snapshot_facts` prepares snapshots lazily. A global query over existing keys therefore cannot treat an empty result as complete until every snapshot needed by the member's query has completed support. The final recorded-history pass already enumerates those selected snapshots and every original assertion ID. Move this mandatory coverage/preparation before extension attribution, or provide an explicit earlier bounded preparation stage; do not quietly assume all facts exist.

Current `HistoryBoundTarget` carries a merged root-set handle privately, but exposes only root enumeration. A source-owned membership port can avoid enumeration. For the simpler baseline, expose direct-set handles associated with reached, checked source selections instead of requiring merged root unions. The semantics remain those of accepted history/extent nodes, verified typed root records and selected imported States.

## Concrete implementation plan inside the existing owners

### 1. Retain direct records; traverse requested reachability

Native keeps unique source assertions/entry/retirement facts, documentary incidence, verified descriptors, typed root/import-set entries, proofs and exact selected primary/State facts in its original corpus database. Store direct **bound** root records with their exact typed record-set identity; documentary roots retain their separate closure role. Index direct membership both as `(root_set, exact_snapshot)` and `(exact_snapshot, root_set)`. An exact snapshot identity still checks the complete anchor, not just a convenient hash/sequence pair.

The baseline uses a disk-backed visited traversal of `(history, requested extent)` and dependency nodes for each requested member. It preserves import-cycle rejection and documentary-cycle closure, visits each reachable edge once in that traversal, and emits distinct selected snapshots plus reached source selections. Shared immutable validation remains once per admitted source identity; member reachability is charged separately. Write `R_walk = sum_m T_m` for these reached-edge/metadata costs; this is neither a claim of global input-linearity under arbitrary sharing nor a lower bound on all algorithms. No all-pairs transitive closure is prepared.

A narrow current-context Native interface can yield `(exact primary snapshot, checked State, direct-root-set handle)` and provide exact membership or paged reverse root-set IDs. Handles are valid only in the original `current_sources` context. Reaching the same State/snapshot through several distinct direct sets may produce several handles even when public State output is one row. These are private links, not public output.

### 2. Complete the member's query coverage and causal traversal

Within the existing catalog transaction, complete each snapshot selected by that member's accepted retained-history view. Reuse `prepare_catalog_snapshot` and its existing exact support row; already-completed output is not re-extracted. Stream the recorded-history assertion memberships as currently required. Coverage includes empty snapshots as exact anchors and does not derive completion from an empty incidence stream.

Keep the present directed State traversal and attribution semantics. For inherited checked selections, test exact causal State membership **before** reading Occurrence, Artifact and generation endpoints. The current Native selection already supplies the exact checked State. Mutable providers retain their original fresh selected-source checks.

Cache endpoint derivation only by the exact primary snapshot plus checked State, not merely by object ID or an external State point: a later primary snapshot can introduce effective generation information. Keep two factored relations: `(scope, group, endpoint)` and `(scope, group, direct-root-set)`, with each group identified by its exact primary snapshot and checked State. Coalesce identical rows, retain different exact sets, and use the existing relevance workspace. **Do not join endpoints to direct sets at this stage.** A group with many endpoints and many direct sets must not create their product before any matching incidence exists.

### 3. Seek actual incidences first

Add a narrow index to the existing catalog Key relation, conceptually:

```sql
CREATE INDEX extension_subject_inverse
ON collection_provenance_relevance_keys
    (build_id, target, journal_id, prefix_sha256, assertion_id)
WHERE selector = 'extension-subject';
```

The experiment below checks this SQLite access path only. This partial index requires the production query to emit the fixed literal predicate `selector = 'extension-subject'`; binding the selector as an ordinary parameter can prevent PostgreSQL generic prepared plans from proving partial-index eligibility. The [PostgreSQL partial-index documentation](https://www.postgresql.org/docs/current/indexes-partial.html) explains that predicate implication is decided at planning time. The observer's SQL already contains that literal, but the current generic `CatalogSnapshotFacts.rows` builder binds the selector, so its SQL must not simply be reused unchanged.

The simpler portable alternative is a full composite index `(build_id, selector, target, journal_id, prefix_sha256, assertion_id)`, which does not depend on a partial-predicate proof and supports the ordinary bound selector. For the retained rows it indexes 61 records / 14,917 UTF-8 field octets, versus the partial index's 3 records / 873 field octets; neither figure includes physical index overhead. Only the partial SQLite plan was executed. Choose the full composite index unless the specialized literal-predicate query and both engine plans are made explicit. A future implementation must update both current migration authorities and fixture parity and validate the actual PostgreSQL plan; no live PostgreSQL result is claimed here. This uses the existing database and fact owner, with no alternate fact pipeline.

For each distinct applicable external endpoint, seek its complete canonical external key. Also seek its canonical local key with a same-journal restriction. Both seeks use exact original bytes. A local-key match remains only a candidate until that candidate snapshot's effective object reference equals the endpoint in all coordinates. A changed assertion at the same local object ID is not an alias match. Do not replace prefix effectiveness with the complete source's current effective bit.

Return detached metadata `(exact snapshot, assertion identity, alias qualification)` before payload. A zero-hit lookup ends immediately: it performs **zero endpoint-by-direct-set expansion and zero root-set intersection**, even if many distinct singleton sets are attached to its groups. For a nonempty local-key candidate, resolve the candidate prefix's effective external point once, then use that exact point to select matching applicable groups from the factored group/endpoint index. Do not expand sets for groups whose old reference fails that local-point qualification. External candidates already carry the exact endpoint key. Group rows by `(scope, qualified endpoint, snapshot)` so repeated assertions at one incidence location do not repeat the root-set intersection. Fetch or mark output only after the membership and local-point tests pass. The original recorded-history row remains independently present whether or not the extension receives member/input scope.

### 4. Intersect actual candidates with direct bound sets

For member `m` and an alias-qualified **nonempty** candidate, let `A_m(a)` be the distinct direct root sets reached by joining matching applicable groups from the factored relations. Let `D(s)` be the verified direct root sets containing candidate exact snapshot `s`. The remaining policy condition is precisely `A_m(a) ∩ D(s) ≠ ∅`. Materialize or stream the alias/set join only on demand after incidence and local-point qualification. Charge every group/set link read, duplicate insertion and rejected candidate while constructing it. Many distinct sets can still make this private join expensive for nonempty candidates; it is not free preparation or required public output.

A simple indexed implementation scans the smaller of these two sets and probes the other, stopping at the first common exact set. The hit-triggered construction cost for `A_m(a)` is separate from this intersection bound. Direct-set cardinalities can be maintained when unique direct records/links are inserted; they are not obtained by a fresh uncharged full scan. Native owns the direct-set side and its source fencing. The application owns the applicable-alias side. Bounded detached ID pages avoid a cross-database attachment or exposed Native connection. An initially simpler one-sided scan is correct but has the weaker explicit bound `|A_m(a)|` per candidate snapshot; it must not be mislabeled as the smaller-degree algorithm.

Memoize a membership decision within the member turn by exact `(scope, alias, snapshot)` only after current admission. Final output is still inserted through the existing unique scope relation, so multiple witnessing histories do not duplicate public membership. No successful or failed decision is reused across a source change, incomplete coverage, changed interpretation, or lost transaction authority.

### 5. Preserve source and receiving fences

The proposed inverse provider needs an explicit context-managed **complete incidence scope**, not an unqualified global `rows` method. It pins the current build/interpretation, current completed Native owner and the exact source admissions for the member's covered snapshots. It checks its current token before page queries and checks all covered source admissions again before successful scope exit/commit. Negative results depend on that completed coverage fence too. Final publication retains its existing exhaustive source/binding check.

This scope can reuse the existing transaction and sealed-source mutation boundary; it must not assume that arbitrary providers are immutable or that a prior completed support row is current. Admission and final fence work over distinct covered sources is an explicit cost. If unrelated snapshots prepared for other members appear in the inverse index, their matching keys are rejected candidates until they belong to the current allowed scope; they never enlarge that scope. No cross-member negative cache is accepted merely because the build has not changed.

Result cursors close before detached pages escape. Failed original close remains with the original receiver and blocks ordinary reuse. Source or alias failures roll back this operation's scope/output work. Per-turn callbacks/Sessions are cleared. Generic mutable-provider fallback remains the current fresh-read policy until a caller supplies the complete scoped contract. Cold owners and retries reconstruct or replay through the existing path and are charged separately.

## Defensible work and storage account

The following is an operation account, not a claim that private work equals public output. Use byte-weighted versions in addition to row counts; exact reference, prefix, identity and proof widths are variable.

Let `W` be current physical source bytes read/validated for an attempt; `B` the unique admitted structural/proof/documentary bytes; `C` the required original assertion/entry output over distinct selected catalog snapshots; `R` the accepted direct bound-root records; and `I` the effective extension incidences over those prepared exact snapshots. Indexed construction costs for these relations are charged explicitly.

For each member `m`, record:

- `T_m`: reached node/edge visits plus their metadata bytes in the visited traversal. Shared validation does not make repeated member traversal free.
- `G_m`: all reached checked selections examined, including those rejected as noncausal, plus separately counted group-to-endpoint and group-to-direct-set rows and bytes. These factored rows are not multiplied before incidence lookup and are not assumed bounded by distinct State output.
- `S_m`: covered snapshot/source admissions, including zero-assertion snapshots, with before/after fences.
- `A_m`: distinct applicable external/local alias operands sought, including their full encoded bytes.
- `C_m`: actual inverse incidence rows examined. This includes snapshots outside the member, aliases later rejected, and all ineffective/interval candidates if a future index chooses to store unfiltered intervals instead of exact-snapshot effective keys.
- `E_m`: hit-triggered group/direct-set expansion, deduplication and exact bytes when forming `A_m(a)` only for qualified aliases with actual incidence. Zero-hit aliases have zero such work. Repeated witness links and sets that later fail membership remain charged.
- `K_m`: for every distinct examined `(scope, qualified alias, candidate snapshot)`, the actual Native/direct-set intersection probes, with an upper bound `min(|A_m(alias)|, |D(snapshot)|)` under the specified smaller-degree implementation. This excludes the separately charged `E_m` construction. Duplicate candidate rows share this decision; accepted and rejected intersections remain charged.
- `P_m`: exact local-reference checks and complete detached metadata bytes, plus scope deduplication attempts. Duplicate witnesses do not become required output.
- `L_m`: the actual required public memberships and their bytes.

A conservative baseline is current source/global validation plus indexed preparation of `B+C+R+I` (or all existing Key records for the full composite index), and the sum over members of `T_m+G_m+S_m`, alias seeks, `C_m+E_m+K_m+P_m+L_m`, with B-tree seeks/comparisons, decoding and actual field-byte traffic stated separately. `C_m` counts incidence candidates; `K_m` counts exact accepted/rejected membership intersections; neither is public `L_m`. Ordinary byte transfer, direct adjacency traversal and public output stay linear in their own consumed inputs. Projection/join work is separately visible. This is substantially more informative than accepting the trie implementation's product bound or hiding its intermediates inside `L`.

Shared storage is the original source/graph data, exact direct records and existing public snapshot/fact output plus the inverse index. The partial index duplicates only extension-key metadata; the portable full index duplicates all Key metadata. Neither duplicates canonical payload. Per-member storage is visited nodes, the factored group/endpoint and group/set relations, hit-triggered per-alias working sets and the existing deduplicated scope output; cursors/pages and in-memory buffers remain bounded. Per-alias working storage can be released after that alias's candidates complete. There is no eagerly stored State-by-root or endpoint-by-set product. An optional shared match cache would create another private relation whose size and invalidation must be charged; it is not needed for this baseline.

`T_m`, hit-triggered `E_m` and `K_m` can still exceed public output. Some exact source/proof admission and required output are unavoidable; repeated root enumeration or endpoint-by-set expansion before any incidence exists is an artifact and is removed. Reached graph traversal is a transparent baseline, not a lower bound on every possible algorithm. Likewise, smaller-degree candidate intersections are a defensible algorithm, not a claim of optimal projected-query enumeration. Research about projected joins can inform a reviewed owner bound only after the actual archive/proof geometry is established.

Each cold/restarted owner and each rolled-back retry has its own raw/read/preparation/traversal charges. Successful original acknowledgement receipt does not re-execute committed output. This account makes no amortization across arbitrary failures or unbounded retries.

## Small discriminating controls before a product implementation

| Control | Required discrimination |
| --- | --- |
| Retained zero-incidence Q family | As applicable selections/shared roots grow, incidence seeks grow with distinct aliases; no root-membership probes or root enumeration occur for a zero-hit alias. Count all point/source/fence work separately. |
| Many distinct singleton sets and zero extensions | Grow group/endpoint and group/direct-set factors independently. With zero incidence, require zero joined alias/set links, zero intersection probes and zero root enumeration; this catches moving the avoidable product one level upward. |
| Sparse positive incidences | One actual extension per chosen endpoint/root; exact selected member/input scopes match the maintained policy, and only matching candidate locations reach membership checks. |
| Dense incidences | Actual endpoint/root matches are dense; count input incidence bytes and required scopes. Large real candidate/output work is not hidden as a constant. |
| Shared and overlapping direct sets | Repeated equal alias/set links deduplicate; distinct overlapping sets remain charged. Several witnessing histories produce one membership per assertion/scope. |
| Present but outside member roots | Matching keys prepared for another member do not gain current member/input scope. Record rejected candidates and actual intersection probes even when output is zero. |
| Local/external and wrong point | External exact reference matches; local alias requires same journal and exact effective point. Same object ID at a replacement assertion must reject the old point. Count alias operands and comparison bytes. |
| Earlier versus corrected prefix | An extension contributes at its effective earlier prefix and not after retirement, while both original recorded-history rows remain. A prefix header without complete support never certifies absence. |
| Noncausal selection | Checked imported selection remains recorded history; it contributes no endpoint/root join work after the exact applicability rejection. |
| Coverage/currentness/receipt fault | Omitted support, changed source/job/build/contract, failure after yield, and original cursor-close failure cannot mark the join complete. Mutable fallback still rereads. |

Only the limited observations below were run now. The remaining rows are proposed discriminating implementation controls, not claimed passes.

## The bounded observation actually run

`q_plan_probe.py` ran once under pinned Python 3.12.3 / SQLite 3.45.1, with exact before/after source, observer and input hashes, exit code zero, and unchanged product source. No latency measurement was made.

### Prospective inverse SQL over exact retained application rows

The probe opened the prior actual n=2 causal catalog read-only, copied only its exact Fact/Key schema and rows into a disposable in-memory SQLite connection, and executed the **same prospective global inverse query** before and after adding the proposed partial index. These are not before/after product execution counts.

The source has 37 Fact rows and 61 Key rows. The prior policy issued 32 snapshot-qualified extension-subject queries; their operands contain 20 distinct keys, all with zero matching incidence in the retained catalog. One separate present context-subject key supplies positive index coverage; it is not a State-attribution test.

| Prospective query workload | Current primary key | Added target-first index | Rows, both plans |
| --- | ---: | ---: | ---: |
| 20 distinct zero-result keys | 5,308 VM steps | 254 VM steps | 0 |
| One present context key | 314 VM steps | 29 VM steps | 3 |

The current-key plan seeks only `build_id`, filters the remaining keys and uses a temporary order structure. The new plan seeks `(build_id,target)` in a covering partial index. Exact outputs match. The twenty zero operands contain 5,674 UTF-8 field octets including their build operands; the positive query returns 462 UTF-8 field octets. The new index has three key records containing 873 UTF-8 field octets; this is **not** a physical index/storage-size claim. SQLite VM steps do not count every byte comparison and are not a portable PostgreSQL or latency bound.

### Maintained Native point/effectiveness controls

The probe authored two small complete Native sources (9,525 bytes) and selected four exact prefixes. The complete corpus passed Native validation. For every prefix, completed-source `project_fact`/`fact_keys` output exactly equaled independently validated prefix-summary output. The maintained `SqliteSnapshotFacts` accessors gave:

- Local key at its original exact State point: one candidate, accepted point.
- The same local object ID after State assertion replacement: one key candidate, but equality with the old external point fails; the new exact point succeeds.
- Exact external subject: one candidate; a different external point: zero candidates.
- Retracted extension: zero effective incidence keys, with the original assertion still present for documentary output.

An explicitly injected allowed-root boolean demonstrates that a present incidence still needs a membership gate. It is **not** evidence for a new root-set membership implementation or for a fully accepted member-history combination using the wrong historical point. The existing retained causal/catalog and Q controls provide their separately stated owner/history acceptance evidence. All original Native summaries and corpus resources from this small point experiment received.

Raw journals, selections, actual projected keys, copied application facts, exact SQL plans/VM counts, process receipt and source/input/observer identities are in `attempt-01/` and `attempt-01-receipt.json`. The observer SHA-256 is `c52407f0104af718b856f2f772927bb44d96527353bcbfdec1be7d1043acee46`.

The narrow recommendation is to review this direct-record/visited-traversal plus incidence-first intersection algorithm and its explicit owner costs before implementation. It removes the demonstrated Q artifact without asking the persistent trie to prove a general projected-query bound. The complete-operation archive/proof reduction and any declaration change still require the integration owner's separate decision.
