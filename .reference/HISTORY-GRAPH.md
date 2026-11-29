# Native shared history: ownership and work account

This account covers the coordinated `MemberHistoryClosure` implementation in
`riverhog_provenance/history.py` and `history_views.py`, with the small
archive-contract verification split in `member_history.py`, `history_store.py`,
and that package's exports. The frozen candidate is commit
`52d10ef9bc62f51500fdf4cf43a5828667e1e824`, tree
`eeb62670c872d6a94762a1e4cbc5b220344d9a91`. It does **not** establish a general
input-plus-public-output bound for complete publication. The residual union,
target-group, and applicable-root work below remains explicit.

## Authority and completed selection

`CanonicalCorpusValidator.history_closure()` retains one Native child borrowing
the original corpus connection. It creates no additional retained database.
The source owner's existing role/catalog pin applies to that child.

`current_sources()` supplies the exact immutable upload/build/source identity,
current structure and journal providers, exact imported-primary and foreign-point
resolvers, completed snapshot dependency views, and a currentness callback. It
checks currentness before work and after all views are closed. Its savepoint
rolls back newly prepared facts if work or the final fence fails. Providers and
the context token are cleared on every exit; an application Session does not
survive through the Native child. Views reject use outside their original
context. These facts do not replace the application's fresh source/job/custody
admission, and the completed history view does not silently select historical
prefixes for corpus semantic validation.

The shared path admits each exact descriptor and each complete typed
`RecordSetRef` separately. Set identity includes the complete canonical
authority; a digest collision with different authority bytes rejects. Original
page order, keys, record count, terminal page, commitment, typed records, and
bound-head uniqueness are checked by the archive-contract owner. Every
descriptor checks its own exact primary against the accepted bound-root set,
including when another descriptor admitted the same set first.

The existing combined `verify_member_history_sets` still performs roots
verification, confirmed heads cleanup, then imports verification. The new
public split methods on `MemberHistoryStore` preserve its existing verification
factory and retention callback. The existing transient `MemberHistoryHeads`
worklist remains owned and received through those ports.

Distinct import records retain distinct proof obligations. Repeated child
history identity does not waive proof verification or exact imported-State
comparison. Each exact primary/member tuple is checked independently, including
direct roots of the new completed-view path. Generic mutable-provider callers
retain the original authenticated reads and verification behavior.

## Shared graph and result sets

There is one dependency node per exact history/extent, one per accepted roots
set/extent, and one per imports set. Factoring the set nodes prevents distinct
descriptors sharing a wide set from re-enumerating its records and edges. The
two existing requested extents remain distinct; retained roots do not appear
in a bound-only selection merely because another selection previously needed
them.

Original documentary incidence comes from the Native completed-source view,
including references in subsequently retired assertions. A journal frontier
processes only new introducing-entry intervals. Dependency-only cumulative
support nodes share earlier incidence by reference. An older requested prefix
selects its predecessor support version. These support prefixes do not become
snapshot output simply because the implementation uses them internally.

Iterative Tarjan traversal uses disk-backed stacks in the same corpus storage.
A component containing an import/history cycle rejects. Documentary components
are completed as a fixed point and are allowed to contain cycles; the previous
documentary worklist did not reject such cycles. Every new adjacency is
expanded and completed before a view exposes its result set.

Completed components retain canonical persistent sets of distinct snapshots
and distinct inherited target groups. Equal sets have the same root. A member
consumes that completed set, not an ancestry DAG flattened afresh. There is no
per-member structural-path closure: the maintained terminal consumer uses the
existing global accepted-object relation. This avoids preparing an unused
ancestor-path union.

A target map is keyed by `(exact primary snapshot, checked external State)`.
Its value is a canonical bound-root set. Distinct member/delivery tuples
selecting that same semantic selection collapse only **after** each tuple has
been checked. A same-key map union merges the two bound-root sets through the
existing trie, then interns the resulting map leaf. Thus ancestors selecting
one State with different overlapping root sets produce one merged group,
rather than h groups enumerated again for each member. Exact key bytes and
value bytes are checked separately; memoization uses immutable node IDs, so a
different map value cannot reuse a stale root-pair result.

The merged root set is retained by reference. There is no State-by-root leaf
materialization. The consumer checks causal applicability before calling the
group's guarded `bound_roots()` iterator.

## Work terms and conservative bound

Keep the following quantities distinct:

| Term | Meaning |
| --- | --- |
| D | Distinct admitted descriptors and exact primary/member selections. |
| R | Records and bounded page bytes in distinct complete typed record sets. |
| P | Exact import/proof selections and their original bounded proof bytes. |
| I | Original documentary incidences processed over newly requested source intervals. |
| V, E | Shared dependency nodes and adjacency, including factored set and documentary support nodes. |
| U | Uncached nontrivial Patricia-trie root-pair union visits. |
| S_m | Distinct snapshots enumerated for member m. |
| G_m | Distinct inherited `(primary snapshot, State)` groups enumerated for member m. Counted as metadata, with the specific public-membership bound proved below. |
| Q_m | Bound-root metadata visits for applicable target groups of member m. Matching public extensions can be sparse or absent. |
| L | Actual required public catalog output. This account does not equate L with G, Q, or U. |

**Exact U primitive:** `set_union_uncached_pairs` increments once when both
operands are nonzero, their roots differ, and the memo table has no entry for
the unordered root pair. That invocation reads their trie nodes and may recurse
into child pairs. Every uncached recursive invocation also increments U.
Identity/empty unions and memo hits are separately observable in
`set_union_calls` and `set_union_cache_hits`. A same-key target-map leaf merge
is one such uncached pair; all nested bound-root-set unions also contribute to
U. `target_group_key_merges` records the same-key merge events separately.

The compressed binary Patricia trie uses 256-bit SHA-256 keys and compares
exact key bytes on a digest collision. Ordinary sets use their complete value
as the key. Target maps use the exact semantic key separately from their
root-set value. Trie depth is at most 256; map union may nest one root-set union,
so working stacks are bounded by two fixed-depth traversals, independent of
history depth. A set enumeration
visits at most `2k - 1` nodes for k distinct leaves. Exact leaf bytes and existing
typed metadata limits remain authoritative. No limit was increased. Descriptor,
page, proof and source-page byte work is charged to actual original bytes, not
treated as cost-free row counts.

For K_t distinct target keys, K_s distinct snapshot/root keys, and A top-level
union operands from input preparation and component completion, a conservative
general bound is **O(A (1 + K_t) (1 + K_s))** trie-pair work. A map union can
merge K_t keys, each requiring a union of up to K_s roots. The measured U gives
the actual primitive work, including those nested unions. Memoization and
identical-set aliases improve many families but do not prove O(E + L) for
arbitrary overlapping dependency graphs.

SQL adds its indexed lookup and write costs. Exact node/descriptor/authority
keys, source-and-successor adjacency, pending nodes, component membership,
documentary sequence predecessors, and trie roots have matching keys/indexes.
The high-level preparation account is input bytes plus
`D + R + P + I + V + E + U` indexed operations, with corresponding metadata
octets. It is not a claim of constant-cost database operations or a measured
whole-engine instruction bound. `set_enumeration_leaves` and
`set_enumeration_octets` cover internal and external set traversal; their names
deliberately do not call them public output.

Diagnostic counters record attempted work and are not rolled back with failed
authority transactions. Failed attempts and retries must be charged separately;
the successful shared-preparation account is not a bound over arbitrary
external retry sequences.

After completion, member access performs exact point lookups and enumerates
`S_m`, `G_m`, and applicable `Q_m`, plus bytes and the relevance consumer's own
indexed work. Group enumeration has a specific source-owned output bound:
every primary snapshot is an admitted bound root, hence is in the member's
completed selection. The selected State is an exact accepted assertion in that
snapshot. `member_relevance` emits recorded-history membership for every
original assertion in each selected snapshot. Mapping a group to that
snapshot's selected State assertion row is injective. Therefore G_m is bounded
by those actual recorded-history State memberships; differing ancestor root
sets cannot multiply groups for the same key.

**Q remains a residual private term.** Distinct applicable States sharing a
wide root set may cause many root probes with few matching extensions.
Factoring removes the preparation product and skips roots for noncausal groups;
it does not make Q public L. The integration decision must assess U and Q
explicitly rather than infer general output-linear acceptance.

## Why arbitrary graph union needs its own decision

For a Boolean-matrix-product construction, leaf histories select distinct small
journals. Intermediate histories share one common primary and import leaf k
when B[j,k] is true. Destination history i imports intermediate j when A[i,j]
is true. Exact valid source proofs can represent each edge. Member-to-leaf
snapshot membership then encodes the Boolean product A B. Input is
O(nnz(A) + nnz(B) + n); distinct output can be O(n²) for dense n-by-n inputs.

Consequently a general linear-input-plus-distinct-output algorithm for this
interface would also supply a quadratic Boolean-matrix-product algorithm.
This is a **reduction explaining why the proposed bound requires a proof**,
not an impossibility theorem and not permission to change product intent.

## Finite observed controls

All source comparisons below use actual validated journals, builders, typed
pages and binding proofs. Completed snapshot memberships are compared with
the unchanged generic closure path in the same candidate process on the same
source bytes. These tests do not invoke `member_relevance` and do not establish
causal input-history catalog scopes. They do not substitute for the parent's
separate baseline-process catalog/publication oracle.

| Control | Observed result |
| --- | --- |
| Shared wide roots/imports with three distinct delivery aliases | Five descriptors; ten distinct structural records verified once; two root sets and three import sets; five proof selections; four distinct primary/member tuples admitted. The three aliases share one semantic target group after admission. U = 11. |
| Two-by-two three-layer sparse/dense B, all-ones A | Same frozen raw journal bank; four member-to-leaf pairs and ten member-snapshot rows per pass in both cases. Import/proof rows 6 to 8; SCC/component edge visits 23 to 25; U 18 to 16 in the frozen run. A repeated consumption adds no new structure/proof/edge/SCC/uncached-union work. |
| Overlapping-root ancestry and repeated member aliases | Three ancestors select one State with overlapping root sets. Two distinct admitted member/delivery aliases, consumed twice, each receive one merged target group and the exact three-root union: four group rows and twelve root rows total. U = 9, including two same-key target merges. New key merges and U stop after preparation; differing ancestor root sets do not multiply per-member groups. |
| Full prefix, then older prefix, then repeat | Exactly two original documentary incidences consumed once, including a retired reference; exact per-selection snapshots; no internal support-prefix output; no raw journal replay through the supplied Native dependency port; no implicit semantic-root selection. |
| Ownership and rejection | Exact bound/retained output; changed imported State rejected despite completed child history; cached root set cannot authorize a different omitted primary; failed final source fence rolls back new completion; original cursor-close refusal retains the same cursor for explicit retry and does not close the borrowed corpus connection. |

The pre-target-map development run observed **U 14 to 13**, which is neither
monotonic nor asymptotic evidence. It is a memoized-union result on one finite
fixed-source pair, retained with its source in `development/pre-target-map/`.
No constant or growth conclusion is inferred from its direction, or from the
final map implementation's finite U measurements.

## Receiving and evidence receipt

`MemberHistoryClosure.requires_receiving` is a no-SQL status flag for an owner
frozen by actual uncertain cleanup. Ordinary authority/currentness/query
exceptions remain retryable when original cursors close and rollback succeeds.
Rollback statements register and receive their own cursors even when a previous
close refusal already froze ordinary query admission. The original corpus
receives the child before closing the borrowed connection.

The frozen focused suite comprises the ten shared-history tests plus the
existing archive-contract member-history and heads-admission tests:
**70 passed in 80.34 seconds**, with xunit1 JUnit. Every tracked source file and
the observation-only plugin were hashed before and after; the receipts are
identical and the checkout remains the exact clean candidate above. The plugin
copies test-owned raw journals and structure bytes at source-scope boundaries;
it does not intercept production providers or Native counters.

Development failures remain preserved. Before the target-map correction, one
run had 67 passes and one expected-message assertion mismatch after the corpus
owner composed its new receiving flag. The corrected single test passed; the
expected refusal changed from `closed` to `requires original history receiving`.
An earlier run had three setup errors caused by the default
xunit2/`record_property` warning policy, with 63 passes. A further target-map
development run had 70 passes. None replaces the exact frozen receipt.

Evidence copied beside this account:

- `frozen-history-evidence.json`: extracted final observed counters and exact raw-source SHA-256 values for the fixed three-layer pair.
- `frozen-history.xml`, `.log`, and `frozen-run.json`: the 70 passing cases, exact command, and unchanged-source verdict.
- `source-before.json` and `source-after.json`: identical full tracked-source and observer content hashes, candidate commit/tree, and tool versions.
- `frozen-fixtures/receipt.json`, `journals/`, and `structures/`: exact fixture bytes and their per-test/per-scope bindings, including negative controls.
- `observer/history_receipt.py` and `run_frozen_history.py`: the observation-only fixture receipt and exact frozen run launcher.
- `development/pre-target-map/`: prior source copies/hashes, observed counters, setup failures, and the corrected-message rerun.
- `shared-history-target-map.xml`, `.log`, and `-evidence.json`: intermediate target-map run, preserved separately from the frozen receipt.
- `HISTORY_GRAPH_SOURCES.json`: a compact inventory/hash receipt of this account, owned source/test files, observers, and evidence.

Ruff and targeted mypy passed. The parent integration owns the final candidate
commit identity, full catalog output comparison, upload receiving tests, and
complete-path finite controls. There is no universal growth acceptance claim
or product-intent exception in this account.
