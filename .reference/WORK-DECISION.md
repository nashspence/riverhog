# Composed work decision for candidate 52d10ef9

**Recommendation: retain this as a coordinated correctness/work reference;
do not claim the general growth gate is closed.** The frozen candidate connects
the requested Native and upload/catalog owners and removes the identified
repeated structural admission, per-member dependency traversal, and cold raw
prefix reconstruction on its maintained path. A concrete avoidable relevance
join term Q remains. Shared set-union work U also retains a separate proof
obligation. Neither is an authorized product-intent exception.

This is a read-only review of commit
`52d10ef9bc62f51500fdf4cf43a5828667e1e824`, tree
`eeb62670c872d6a94762a1e4cbc5b220344d9a91`, against the
[controlling disposition](https://github.com/nashspence/riverhog/issues/991#issuecomment-7254010799).
That disposition requests one coordinated owner boundary and preserves the hold
on latency/grant work. It does not authorize treating a counterexample to the
current implementation as an impossibility proof or a relaxed product bound.

## Full composition, with costs kept at their owners

The following is a work ledger, not a newly proved whole-program asymptotic
theorem. Rows, bytes, indexed operations, and overlapping observer layers must
not be added as interchangeable quantities.

| Phase and exact source | Work that remains charged |
| --- | --- |
| `services/collection_uploads.py::_validate_staged_canonical_journal_set`; `services/upload_primary_facts.py::UploadPrimaryFactsOwner.completed_view` | Current full raw validation, Native source indexing and the selected full-tail corpus barrier retain their complete source-byte and Native engine costs. The successful original is reused across catalog turns; terminal retries and cold reconstruction can perform this preparation again and must be counted separately. No earlier success flag substitutes for it. |
| `riverhog_provenance/history_views.py::SharedHistoryGraph.record_set`, `descriptor`, `accepted_import`, `accepted_primary`, `expand`, `complete` | D descriptors/primary selections; distinct typed set records/pages R; exact import/proof selections P; original documentary incidences I; dependency nodes V and edges E; and U, with all actual metadata/proof octets and SQL index work. Shared set nodes and completed components eliminate repeated h-wide expansion for the same original. |
| `riverhog_provenance/corpus_source.py::CorpusSnapshotView`; `canonical_discovery_catalog_facts.py::prepare_catalog_snapshot` | For each distinct exact prefix, required original assertion bytes, entry metadata, effective/retracted flags, postings and public rows, plus the associated narrow facts/keys. This scales with the actual per-prefix output obligations. It does not justify replaying non-output checkpoint/retraction frame payloads. Completed support is published only after complete staging. |
| `canonical_discovery_relevance.py::member_relevance`, `state_history`, `matches`, `mark_bound_history`; `MemberRelevance.expand` | Distinct queued State/scope work, ordinary indexed selector attempts/results, exact point results, snapshot/group enumeration, Q root/endpoint attempts, and membership writes. `expand` deduplicates exact `(snapshot, selector, target, scope)` keys; it does not eliminate different negative keys. Returned/hashed/decoded field octets remain explicit. |
| `services/upload_catalog_facts.py::UploadCatalogFacts.snapshot_facts`, `_admit`, `_current`, `reference_anchor`; `UploadCompletedHistory.require_source` | Fresh sealed-source/job/build/construction/owner checks before and after access. Their counts and field/hash bytes are paid on the actual query openings, including openings that find no extension. A warm Native or catalog result does not waive these checks. |
| `canonical_discovery_build.py::stage_relevant_member`; `canonical_discovery_index.py::complete_index_build`; `UploadCompletedHistory.verify_all_sources` | Required public membership/output writes and final dataset checks, the final complete source/history-binding check, original cursor/reader/connection receiving, and separately identified retries. Existing payload/encryption/publication work is outside the new history optimization and remains charged. |

Consequently an honest composition contains **source preparation + shared
history preparation(U) + distinct-prefix output preparation + ordinary indexed
relevance work + Q + required member output + fresh authority checks + original
receiving/retry work**. Removing old iterator counters does not remove these
replacement terms.

Point results are not uniformly constant-width records. For example,
`canonical_discovery_relevance_facts.py::project_fact` retains Activity context
IDs and separately retains binding-only materialization hints. The row-count
account must retain actual field-octet costs; it is not, by itself, an
output-sensitive byte proof. Native input bytes and Native/catalog projection
bytes observed at nested layers likewise must not be summed as independent
physical work.

## U: explicit shared-preparation work

`SharedHistoryGraph.union` increments `set_union_uncached_pairs` when both
roots are nonempty, differ, and their unordered pair has no memo result. Every
uncached recursive pair contributes to U. A same-key target-map merge in
`_merge_target_leaves` unions the two bound-root sets through this same method;
those nested pairs also contribute. Immutable node IDs distinguish different
map values, so older memo entries cannot stand for a new value.

With A top-level union operands, K_t distinct `(primary snapshot, State)` keys,
and K_s snapshot/root keys, the conservative source-level bound remains
`O(A (1 + K_t) (1 + K_s))` trie work, plus indexed operations and actual octets.
This is not a proof of `O(input + public output)`. The three-layer
Boolean-product construction explains why a general output-sensitive claim
needs a proof; it is not an impossibility theorem.

The frozen finite sparse/dense pair has the same raw journal bank and ten
member-snapshot rows per pass; proof/import rows grow 6 to 8, adjacency visits
23 to 25, and U changes 18 to 16. The earlier development pair's 14 to 13 is
also retained. **Neither decreasing finite U pair is monotonic or asymptotic
evidence.** See `HISTORY_GRAPH_ACCOUNT.md` and `frozen-history-evidence.json`.

## Target-group injection is valid, with a specific scope

The final map key is **exact primary snapshot + selected external State**;
the merged bound-root set is its value. A root-set identity is not an additional
group key. `SharedHistoryGraph.target_set` and `_merge_target_leaves` therefore
collapse overlapping ancestor selections before member enumeration.

Under the actual exact Native provider contract:

1. `record_set(..., primary=...)` checks that each descriptor's exact primary
   snapshot is a bound root. Both accepted import extents include bound roots.
2. `accepted_primary` uses the application's Native
   `CanonicalCorpusValidator.selected_delivery_support` callback to establish
   the exact selected State assertion in that snapshot.
3. `expand_history` and completed component sets include that snapshot in the
   member's selection.
4. The final loop of `member_relevance` calls `snapshot.assertion_ids()` for
   every completed snapshot and marks every original assertion
   `recorded-history`. `prepare_catalog_snapshot` stored those original rows,
   including later-retired rows.

Map each emitted group to its primary snapshot's selected State assertion row.
Different valid group keys cannot map to the same row: a valid exact assertion
has one original address in that snapshot. The map is injective. Thus G_m is
bounded by the actual recorded-history State memberships for member m. This
does **not** bound the group's root set, every point-result byte, or Q.

The overlap control directly checks the important alias case: three ancestors
with one selected State and overlapping roots become one group per member;
two members consumed twice emit four group rows and twelve root rows, with no
new preparation U on the second pass.

## Q: verified current-code counterexample

I reviewed `research-coordinated-authority/q_probe.py`, the two frozen
`final-52d10ef9/n*/result.json` records, their retained public outputs, input
manifests and original receiving flags. The observer hash is
`07d3c11e738df27972d7e7a33a0dfb2fa65690ef3bc636d86f5eb1aa22eeb618`.
Both original input manifests match their after manifests; all scoped source
hashes match; the outer frozen receipt records unchanged full source/observer
hashes and exit 0. The retained output scope counts independently sum to the
reported membership counts.

The family has n distinct valid source States in one J snapshot, n additional
small K journals with no extensions, and n valid source histories sharing the
bound roots `{J, K1, ..., Kn}`. A destination authored through the maintained
`build_member_journal(..., causal_input_states=...)` uses all n States. The
typed roots contract requires exact bound primaries and nonconflicting heads;
it does not require every K journal to contain an extension for every State.

| Actual candidate relevance work/output | n=2 | n=4 |
| --- | ---: | ---: |
| Emitted applicable inherited groups | 2 | 4 |
| Inherited root visits | 6 | 20 |
| Negative K-journal extension-subject queries | 12 | 48 |
| All extension-subject queries | 32 | 80 |
| Matching extension-subject rows | 0 | 0 |
| Distinct assertion keys returned by relevance | 37 | 57 |
| Assertion/scope memberships | 62 | 94 |

The source loop gives `n(n+1)` inherited root visits and `3n²` isolated
negative K-journal probes for these admitted controls: each distinct State,
Occurrence and Artifact yields a different external subject key. The
`found.expand` guard therefore cannot deduplicate them. Input facts, the shared
root-set records and required outputs have additive growth in this family,
apart from ordinary encoding widths. This is an explicit multiplicative
private term, not public output L. Two finite observations alone are not an
asymptotic proof; the loop and admitted input structure explain their formula.

For composition, distinguish root visits from endpoint-alias attempts:

`Q_roots = sum_m sum_applicable_g |R(g)|`

`Q_alias = sum_m sum_applicable_g sum_r |aliases(g,r)|`.

Include the own-primary group where applicable. Local/external alias checks
and root authority openings occur before selector deduplication. Actual SQL
selector queries can be fewer than Q_alias; their returned rows can be zero.
Charge the attempted point/control work and actual field octets, not merely
nonempty result rows.

The Q experiment uses actual completed Native history and actual
`member_relevance` with `SqliteSnapshotFacts`; its same-input oracle is the
current generic policy branch. It is **not** an upload/job/catalog transaction
experiment, a ciphertext source-archive publication, or the independent 6ad
all-nine-table oracle. Its raw-provider counts 24 and 50 include the later
generic oracle and are not candidate raw-work counts. The same
`mark_bound_history` loop and selector port are used by `CatalogSnapshotFacts`;
fresh application admission adds work and does not eliminate these distinct
negative selector keys.

## Narrow review decision and overclaims to avoid

**Recommended next design decision:** keep the intended bound and replace the
all-roots-per-applicable-target join inside the existing relevance/fact owners.
Evaluate actual extension-subject incidence first, then test exact bound-root
membership, or prepare/reuse the equivalent join for the shared root-set value.
Preserve exact prefixes, effective extension semantics, original documentary
closure, local/external alias equality, member/input-history scope, and current
source fences/receiving. Q demonstrates an unnecessary join order in this
family; it does not show that a product-intent relaxation is necessary.

Keep U as a separate Native review obligation. If an explicit U-dependent
preparation bound is proposed for acceptance, identify that as a **requested
bound decision**, state the conservative expression, and seek explicit review.
Do not silently adopt it as the previously intended input-plus-output bound.
No evidence here proves that all intent-preserving alternatives are impossible.

The final handoff must avoid claiming:

- General growth convergence, or permission to resume latency/grant trials,
  merely because the candidate is coordinated and finite correctness checks pass.
- Zero whole-path interpretation because catalog raw replay counters are zero;
  the original current raw barrier and Native indexing remain necessary.
- All ancestry/shared-input cost is public output; U and Q are still explicit
  private work, with failures/reconstruction charged separately.
- One F2 publication proves the causal or dense-Q case. The frozen F2 is
  documentary retained history; causal application controls need their own receipt.
- Native completed source facts are whole historical selected-corpus acceptance.
  Full-tail corpus validation and exact selected semantic scope remain separate.
- Output equality, receiving, timing, or qualification transferring to another
  tree, live PostgreSQL, production KDF settings, or an installed independent
  recovery command not actually exercised.

The final 70-case Native/contract receipt and the separate F2 publication plus
original receiving proof support their stated exact-source scopes. They do not
settle the remaining U/Q decision. No source, observer, or product files were
edited and no new experiment was run for this review.
