# Actual archive geometry of the three-layer reduction

Scope: frozen candidate `52d10ef9bc62f51500fdf4cf43a5828667e1e824`, tree
`eeb62670c872d6a94762a1e4cbc5b220344d9a91`, responding to
[integration comment 7255623750](https://github.com/nashspence/riverhog/issues/991#issuecomment-7255623750).
This is an algorithm-feasibility audit. It changes no product or test source.

## Decision

The reduction is defensible for **generic publication with explicit documentary
history imports**, provided the construction and its source-transfer work are
stated precisely. It is not defensible merely by pointing at the old synthetic
proof fixture, and its claimed geometry does not describe the maintained
processing writer's causal-output workflow.

The narrow actual-origin check now succeeds: three real published archives,
four payload members, two real source binding proofs, unchanged original early
custody receipts, both complete extents and zero causal input-history scopes.
See `ACTUAL-ORIGIN-RESULT.md`. Its observed chain is a contract discriminator;
the arbitrary-matrix generalization below is a source-level construction.

The distinction matters. In a processing workflow, middle primary journals
contain a usage and derivation for every chosen leaf input. Final members that
retain those middle journals then require all of those original assertions as
recorded-history output. A would-be hidden witness product can already be
required public output. The generic API permits a different accepted input:
ordinary constant-size own primaries, with exact imported histories added to
the final structural selection after early custody. Those imports still have
real source primary States and archive binding proofs; they need not be
assertions of causality from those States to the destination State.

This supplies a conditional algorithmic reduction, **not an impossibility
theorem**. A universal input-plus-distinct-output claim needs to cover this
accepted family or explicitly justify a narrower operation/owner bound. Neither
the persistent-trie implementation nor a finite observation proves that no
intent-preserving faster algorithm exists.

## Concrete accepted construction

Let A and B be n-by-n Boolean matrices, with a and b nonzero entries, and let
C be their Boolean product with c nonzero entries. Use three history layers:

1. Publish n one-member leaf collections. Leaf k has a distinct constant-size
   ordinary primary journal J_k, one exact bound primary root and no imports.
2. Publish n one-member middle collections. Middle j has its own distinct
   constant-size ordinary primary journal P_j. Its final descriptor imports
   leaf k exactly when B[j,k]=1. Obtain each imported leaf's proof from its
   actual published archive; copy the required exact journal and structural
   objects into the middle archive. Do not set causal_input_states or a
   processing completion requirement.
3. Publish one final collection of n members with distinct constant-size own
   primary journals F_i. Import middle j into final history H_i exactly when
   A[i,j]=1. Transfer each used middle source into the shared final upload once,
   then reuse its exact import record in the relevant H_i descriptors. Source
   proofs, journals and structural pages are immutable content-addressed facts;
   the final descriptors do not inline their transitive contents.

For every descriptor the own primary is a bound root. There are no optional
retained roots. Each import explicitly chooses complete-retained-history.
Consequently both top-level extents have the same result in this family, while
the implementation still verifies every imported selection's exact extent.
The graph is acyclic. Foreign journal assertions are not used to encode A or B.

The selected journal set for final member i is exactly

`{F_i} ∪ {P_j : A[i,j]=1} ∪ {J_k : C[i,k]=1}`.

Thus leaf-journal membership determines C. Additional required middle-primary
memberships are A itself, which has at most n² entries. All primary State,
Occurrence, direct observation and delivery obligations remain present: each is
a constant-size valid component of its own journal. The construction does not
substitute an arbitrary header for an accepted primary.

One-member originating collections give zero Merkle siblings. The proof embeds
the exact archive-root and provenance-root preimages plus one binding, not all
source history pages. Root counts have their actual decimal widths. Multiple
members in a shared origin would instead require inclusion-proof construction
and logarithmic sibling bytes; `binding_inclusion` also enumerates all origin
bindings for every proof. Those costs are avoided here by the one-member layout,
not declared free.

An unused middle source need not be staged into the final upload. Scanning A
for globally used columns and B for their referenced leaves suffices to select
the final physical bank; this is not computation of C. This handles empty
rows/columns without staging unrelated journals that terminal admission rejects.

## Complete geometry, including originating archives

The table counts records with fixed-width identities first. Actual encoded
bytes, bounded-object paging, hashing and indexed lookup costs are additional
parts of the account; decimal counts can add logarithmic widths. The ordinary
representation limits remain unchanged.

| Quantity | Required size/work of this construction |
| --- | --- |
| Distinct own canonical journals across all layers | 3n, each constant size |
| Leaf physical journal copies | n |
| Middle physical journal copies, summed over their separate archives | n+b |
| Final physical journal bank | At most 3n; each journal stored once in that collection |
| Direct structural import records | b in middle descriptors and a in final descriptors |
| Structural objects copied into originating middle archives | O(n+b), including leaf descriptors, bounded pages and actual leaf proofs |
| Final physical structural bank | O(n+a+b), including middle import pages and the source proof objects they require |
| All origin and final structural/plaintext publication bytes | O(n+a+b) records, with actual field widths and framing charged |
| Proof construction for all one-member origins | O(n+b) metadata scanning across the middle source archives, plus actual root/binding bytes; no transitive proof preimage expansion |
| Final per-member selected-snapshot memberships | n+a+c |
| Recorded-history assertion memberships across all three layers | O(n+a+b+c), since every selected journal has a constant number of original assertions |
| Other ordinary member/collection memberships | O(n), for the independent constant-size primaries in this family |

Dense square matrices therefore admit quadratic input and distinct public
output in the record model. A universal O(input+distinct public output)
algorithm for this accepted operation would yield an output-sensitive Boolean
matrix product algorithm on this family. With variable-width encodings and
ordinary indexing factors the implication must retain those factors; it is
not automatically a quadratic bit-complexity statement. This is a reduction
and a proof obligation, not a lower bound.

### Costs that invalidate a careless reduction

Define `W = Σ(i,j):A[i,j]=1 deg_B(j)`, the two-edge witness count. It can be cubic
when a,b,c are quadratic.

* **Causal processing authoring:** `processing/writer.py::append` passes every
  accepted imported State into `causal_input_states`; `canonical_production.py`
  emits usage and derivation assertions for each. P_j then has size
  Θ(1+deg_B(j)). Final recorded-history assertions already include Θ(W)
  obligations. This path does not demonstrate input/output geometry that hides W.
* **Calling the current transfer helper once per A edge:**
  `CanonicalHistoryTransfer.accept` traverses and stages
  `closure.structure_objects()` every time. Its journal helper can skip exact
  already-sealed bytes, but still enumerates anchors. Transferred structural
  occurrences and traversal work can be Θ(W), despite much smaller unique
  final stored bytes. These are real operation inputs/work when that call
  pattern is used. The proposed construction copies once per distinct middle
  source, then reuses the accepted immutable import record across final members.
* **Early processing input custody:** `_select_artifact_custody` includes all
  selected input structures and journal segments when the early binding's
  history_imports_ref_json is set. Receipts and their computation must be
  charged in that workflow. Generic explicit final H is accepted after early
  own-primary custody with that field unset; it does not rewrite the receipt.
* **Separate final archives for all i:** requiring a separately self-contained
  structural copy for every final H_i would duplicate middle import pages and
  can expose Θ(W) physical structural bytes. The construction deliberately has
  one final archive containing n independently selected members.
* **Exporting every final member's complete structural closure:** that is an
  additional requested transfer operation with its own actual structural output.
  The reduction concerns final publication/catalog selection, not pretending
  those additional per-member exports have only canonical-membership output.
* **Source readers and retries:** the current claim reader can perform repeated
  journal-list/metadata scans. A construction using it must charge those calls.
  The discriminating check uses the existing prepared archive reader for one
  source export, retaining its ordinary current source authority. Every cold
  reconstruction or failed/retried attempt has its own full source validation,
  provider/check and original receiving costs; the bound is not across
  arbitrarily many attempts for the price of one.

## Source-owned acceptance evidence

All paths below are in the frozen 52d tree. They are precise source citations,
not claims inferred from an unexecuted mock.

| Required fact | Source |
| --- | --- |
| Imports have exact source identity, root, artifact/history binding, extent and external State; their key is source+history, not transitive contents | `packages/riverhog-archive-contracts/src/riverhog_archive_contracts/member_history.py:309–379` |
| Full root/import sets require typed keys, complete commitments/terminal, bound-primary inclusion and no conflicting bound heads; no destination causal-use condition | Same file, `_verify_selected_pages`, `verify_member_history_sets`, lines 505–614 |
| Source proof checks exact archive/provenance preimages and inclusion, then exact imported identity | `packages/riverhog-archive-contracts/src/riverhog_archive_contracts/source_binding_proof.py`, `__post_init__` and `verify_import` |
| Actual proof API reads authenticated published roots and computes a real binding inclusion proof under current root checks | `riverhog/src/riverhog_core/services/canonical_provenance.py:231–275`, `get_history_binding_proof` |
| Root preimages contain counts and commitments, not transitive record arrays | `provenance_archive.py:349–391` and `archive_manifest.py:827–932` in archive-contracts |
| Imported source State is checked against the actual selected primary; no destination State test is introduced | `packages/riverhog-provenance/src/riverhog_provenance/history.py:938–968`; shared path `history_views.py:499–560` |
| Generic final H preserves early primary; accepted early input extent is compared only when present; processing completion requirement is conditional | `riverhog/src/riverhog_core/services/collection_uploads.py:1900–1978`, `bind_member_histories` |
| Early original receipt includes imported history only when early input authority exists | Same file, `_select_artifact_custody`, lines 4108–4285 |
| Already-bound final descriptors are preserved; missing defaults are generated separately | Same file, `_stage_member_histories`, lines 4856–4975 |
| Exact structural bytes are stored once per collection+object identity, rejecting changed-byte retries | Same file, `_stage_provenance_structure`, lines 6485–6515 |
| Terminal reads complete current sources, resolves every final retained selection, rejects unrelated journals and performs global Native validation | Same file, `_validate_staged_canonical_journal_set`, lines 6660–6775 |
| Every original assertion in each completed selected snapshot becomes recorded-history membership | `riverhog/src/riverhog_core/canonical_discovery_relevance.py:682–729` |
| Processing authoring forces causal input assertions | `packages/riverhog-client/src/riverhog_client/processing/writer.py:332–377`; `canonical_production.py:179–235` |
| Current transfer repeats complete structural output per acceptance | `packages/riverhog-client/src/riverhog_client/processing/history_transfer.py:22–80` |
| Prepared source reads verify the whole metadata sequence once; proof construction enumerates bindings | `riverhog/src/riverhog_core/provenance_archive_read.py:167–201,328–340,461–531` |

## Finite actual-origin discriminator

The authorized observation is one leaf archive, one middle archive importing the
leaf, and one final archive with two members sharing the middle import. It uses
actual producer/HTTP publication, real root API proofs, fresh encrypted-custody
readers, explicit final imports after observed early custody, and the existing
original resource-receiving coordinator. Both extents and absent causal scopes
are checked. This closes a concrete source-origin acceptance question; it is
not a measured 2-by-2 Boolean-product family or a general work
bound.

Attempt 01 is preserved verbatim in `actual-origin-01/`: leaf publication, real
proof and both extents succeeded. The shared test fixture's default fixed
archive prefix collided on the middle's first payload, before middle history
imports. The child returned exit 1 with confirmed original cleanup and unchanged
source/observer. `MemoryArchiveStore` explicitly exposes `new_archive_prefix`;
the corrected attempt uses a different valid prefix for each collection, as
existing multi-collection tests do. No product source, authority check, format,
KDF, deadline or geometry changes accompany that fixture correction.

Attempt 02 is the sole repeat of that same discriminator. Its frozen observer,
source/input manifests, per-archive results, counters, process receipt and full
result are retained separately in `actual-origin-02/`. Final outcome is recorded
in `ACTUAL-ORIGIN-RESULT.md`; it must be read with the finite scope above.

## Consequence for the feasibility decision

The geometry audit does not authorize further trie complexity or a product
intent relaxation. It removes two misleading arguments: “the synthetic fixture
already proves physical publication” and “every accepted import must expand the
destination's causal assertion graph.” It also prevents a false small-input
claim about the current per-edge transfer workflow.

For the short algorithm decision, compare an ordinary per-member visited-graph
walk with explicit `Σ reachable edges` work and an incidence-first relevance
join before proposing another shared-set implementation. That simple walk has
an honest bound but can perform W work on the family above; it does not close a
universal input-plus-distinct-output gate. Its direct, unmerged root-set handles
can also have multiple same-State selections, so the old merged-map
group-to-recorded-State injection cannot be reused for them without a new proof.
The Q join improvement and the general closure algorithm/bound decision remain
separate. Exact source admission, retired documentary references, both extents,
current authority and original receiving are mandatory in either alternative.
