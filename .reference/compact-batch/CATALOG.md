Evidence paths in this report refer to `catalog/` inside [evidence.tar.xz](evidence.tar.xz). Links to raw evidence open that bundle; the original report is retained there unchanged.

# Compact canonical discovery: decision and boundary

Source authority for this research is Riverhog `3df618a29aa85fdee07a7825dca88e7ca126429e`, tree `c26eb97a280f91b93a2713ba23262c4ecc5cb998`. The controlling integration comments are [7258948101](https://github.com/nashspence/riverhog/issues/991#issuecomment-7258948101) and [7258713283](https://github.com/nashspence/riverhog/issues/991#issuecomment-7258713283). This is a research reference, not a production patch or growth qualification.

## Decision

The current public discovery contract does not require an expanded assertion–member table. A compact replacement is compatible with the archive and public request/response shapes if it preserves complete admission, exact scope meaning and original evidence. It must replace the internal representation and its completion identity coherently. It cannot be implemented by changing only the membership insert loop, by counting a lazily populated projection as complete, or by moving the old per-member whole-history walk into every query.

The normal completion batch is a useful discriminator: the completion journal and its direct output-State references are source facts; each member's link to that shared completion is a source fact. Their Cartesian product is not necessary to seal a catalog generation. A query can propagate a matching completion assertion backward through those shared selection links to the member roots.

This does not resolve every scope or the whole lifecycle automatically. Bound-extension attribution is a conjunction of exact causal-State applicability and selected history, rather than unrestricted reachability. Early custody, source proofs, transfer staging and archive export have their own complete-operation work. Their repeated selected-object commitments are not removed by a compact catalog.

## Owning contracts on current main

* `canonical_discovery_index.py` describes the catalog as a nonauthoritative transactional projection. Its `_EXTRACTION_POLICY` pins the four scope names and exact lexical/effective/retracted semantics. `complete_index_build` currently verifies expanded row counts and hashes all nine physical tables under `riverhog-canonical-discovery-dataset/v1`, then derives `riverhog-canonical-discovery-generation/v1`. Those are the concrete replacement boundary.
* `canonical_discovery_search.py` joins the flat membership table to matching assertions, then rechecks original canonical assertion bytes with the maintained `assertion_clause_matches`. `_read_identity` combines query identity, catalog source, authorization view, selected collection roots, generation and metadata revisions. Missing/currently mismatched complete provenance generations fail closed. Artifact pagination is ordered by collection and artifact ID and fenced by this read identity.
* `riverhog_protocol/artifact_discovery.py` defines exactly four scopes, effective/retracted/any selection, same-assertion and same-profile-section predicates, bounded clause/literal complexity, and a page bound rather than a total result bound. `riverhog_api/schemas/search.py` exposes opaque `index_generation` and `read_identity` digests and exact support; it does not expose the internal nine tables.
* `canonical_discovery_relevance.py` owns scope policy. Documentary co-residence does not imply member/input attribution. Original assertions, including retired assertions, can be member attachments and recorded history; effective relations alone drive causal traversal. The selected prefix determines effective/retracted status.
* `CanonicalCorpusValidator` already provides exact `require_source_endpoint`, retired-preserving `reference_anchor`, `historical_assertion`, `selected_delivery_support` and bounded source ingestion. None independently supplies live authorization or changes the selected semantic roots. In the reference, full source tails are the explicit global corpus selections; documentary prefixes do not silently become global semantic roots.
* `MemberHistoryStore`, `MemberHistoryBinding`, `SourceMemberHistoryBindingProof` and Native history policy own descriptor/root/import commitments, extents, source proof identities, exact imported State and import-cycle rejection. A history digest is not permission to bypass these checks.

## Representation to review

Keep the replacement in the existing Native source owner and catalog database/schema. No additional database, driver, query framework or archive format is proposed.

| Relation/factor | Contents and why it is needed |
|---|---|
| Original source assertions | Journal identity, exact introducing entry, assertion/referent/type, original canonical value, birth and retirement sequence. Store lexical/profile/core-edge facts once per original assertion, not once per prefix or member. |
| Original entry facts | Exact header, position, prefix digest/byte count and kind, retained once per original entry. |
| Exact selected prefix | A checked anchor and coordinate into the source facts. Original inclusion is birth ≤ prefix; effective inclusion additionally excludes retirement at/before the prefix. |
| Documentary incidence | Original reference with introducing journal/entry/assertion, including references in later-retracted rows and the journal fork. Use the Native documentary language, not core-edge extraction or arbitrary profile JSON traversal. |
| Entry support links | A predecessor support link plus references introduced at that entry. A selected prefix reaches its entry-support node. Predecessor support nodes carry dependency incidence; they are not additional selected snapshot outputs. |
| History descriptor/root/import links | Exact validated source descriptor, directly recorded root inclusion and import extent/proof. Each history/extent points to direct selectors; no transitive member reachability matrix. |
| Member roots | Exact member payload identity, selected primary/delivery, current collection delivery context and bound history. These remain individually checked. |
| Scope selectors | Source-local State→Occurrence→Artifact, active relation/activity/context, original attachment and observation incidence. Store source incidence and rules, not a pre-expanded State×assertion or member×State matrix. Bound extension gates retain exact selected-State and endpoint points. |
| Coverage/completion | Complete source endpoints, every required source/structure proof and direct edge, member-root coverage, complete validation receipts, policy/schema/representation identities and exact current build fences. |

All extents and integers retain their current domains. A page/row budget must not become a total history or assertion limit. Original local references resolve against the effective object at the selected prefix; an external reference retains its original entry/assertion/type coordinates. Matching object IDs or final-tail maps are insufficient substitutes.

## Four scopes as source rules

**Recorded history:** select the member's retained history, its required original documentary dependencies and forks, and all original assertions at every selected exact prefix. Preserve current same-Artifact State support and its causal-input behavior as well. Internal prefix-support predecessor nodes must not manufacture additional snapshots.

**Member:** selected primary delivery association and the current policy's State support: exact State/Occurrence/Artifact, relevant effective generation/invalidation/derivation and activity/context support, and original local attachments/observations. Include effective bound-root extensions only when their exact resolved subject is one of the selected primary's permitted State/Occurrence/Artifact/generation-Activity endpoints.

**Input history:** follow effective derivation used-State references, retaining original exact external points or selected local points. Apply the same State support policy to the resulting inputs. An inherited bound-root extension applies only when both the history is reachable through the recorded import relation and its exact selected State occurs in that member's causal set. These two predicates must remain distinct.

**Collection:** the effective selected delivery context and original extensions locally attached to it in the member's primary snapshot. It is not the set of all assertions co-resident with a collection completion.

A full implementation should compile these rules into source-local incidence and explicit applicability gates. Construction must not call current per-member `member_relevance` and then compress its expanded output. In the finite reference, current `member_relevance` runs only after compact sealing as an independent oracle.

## Query plan and accounting

The production direction is candidate-first, set-at-a-time evaluation. Use the existing scalar/profile candidate machinery and exact matcher to identify original assertion candidates; compute scope membership only for those candidates through complete compact factors. Do not precompute a free transitive `Reach` relation. A zero-hit lexical query must produce zero history/applicability expansion.

For recorded history the reference includes an executable algorithm. For each matching original assertion, effective/retracted selection defines a prefix-position interval. Sweep each journal's exact selected prefixes with a minimum-witness priority queue. Then propagate the candidate witness backward over direct dependency links. With witness rank preserved along an edge, a priority queue can settle each node once; members linked to reached history roots inherit that minimum witness. The work is charged to source assertions actually scanned by this research matcher, matching assertion intervals, selected prefix coordinates, direct factor edges and emitted members. The reference does not use the flat oracle cells for this query.

Write `A` for original assertions, `P` for exact selected prefix coordinates, `V/E` for direct factor vertices/edges, `C` for matching original assertions, and `M_q` for result members. This recorded-history implementation has an explicit conservative bound of one source assertion/byte scan plus `O((C+P) log(C+1) + (P+E) log(P+E+1) + M_q)` queue/selection work and `O(C+P+V+E+M_q)` temporary metadata. Existing posting indexes can reduce the scan but are not claimed to have executed in this reference. Zero lexical matches return before interval or graph work. Counts include rejected/expired interval entries and redundant priority-queue entries.

The reference also executes shared candidate-first queries for each of the other three single scopes. Collection queries group exact primary/context selectors. Member queries share distinct exact-State support and direct delivery seeds. Input queries build one distinct-State causal program and propagate minimum matching witnesses backward, requiring at least one causal edge for input attribution. Bound extensions first intersect exact endpoint→history incidence with direct bound-root→history incidence; inherited attribution then intersects history reachability and exact-State causal membership. A zero-hit candidate set stops before this preparation.

These methods do not consume diagnostic cells or the maintained oracle. Their difficult cases remain explicit: State support can scan one wide journal for each distinct selected State; candidate extensions can meet several selected root prefixes; and inherited applicability can traverse overlapping histories repeatedly. The ordinary fixture has separate bounded-size primary journals, one shared completion root and disjoint one-input causal groups, so those selectors and joins have linear source incidence for that family. This is a family-specific source argument, not approval of these remaining generic products. The separate `expanded_cells` evaluator still enumerates complete logical output for comparison only. Multi-scope union and multiple-clause conjunction comparisons currently use that diagnostic output; their shared production query plan remains open.

The public pagination operation also needs explicit treatment. Per-request graph evaluation, even if linear in a compact source graph, can be repeated across many pages. This reference checks current stable artifact pagination and changed-read rejection; it does not prove a complete multi-page compact query bound or propose a new query-session service. A production decision must make seek/continuation work explicit inside existing ownership rather than hiding repeated work behind page size.

## Primitive build dimensions

Count complete original journal/structure/proof bytes, original entries `T`, original assertions `A`, complete extracted posting/field bytes, original documentary incidences `D`, forks, distinct exact prefix selectors `P`, history descriptors `H`, directly recorded root/import records `R/I`, member root links `M`, and directly stored source-selector/gate records. Distinct-prefix byte sums and expanded membership cells are not free input dimensions.

The ordinary completion family has linear original sources, direct documentary/root/member links and a shared completion factor, while the logical member×recorded-history relation grows quadratically. The compact build/seal should process/store the former. Storage must include all full field widths, lexical data, predecessor links, indexes and completion/coverage commitments. Source parser/index preparation, structural proof verification and exact current source fences remain charged work. The final reference verifies each complete typed root/import set once and links histories to shared set factors. It verifies each proof's original inclusion and source coordinates once, compares all seven admitted source coordinates on reuse, and checks each distinct import's selected State separately. This prevents shared-set decoding or history→set-member expansion from rebuilding the matrix during construction.

No generic linearity claim follows just from representing the graph compactly. Historical selector compilation, conjunction gates, source authorization and Native validation each need a source-derived algorithm and bound. The reference serializes complete records, then globally sorts them before hashing: its seal hash-row/octet counts do not include all sort/comparison work. Keep this ordering term, source index terms, retained Native work and complete storage widths visible. Production should use existing bounded ordered owner relations rather than this finite in-memory representation.

The exact current owner exposes only combined root/import set verification. The reference invokes the unchanged private Native `_verify_selected_pages` checker once per complete typed set, with the original `MemberHistoryHeads` retained and received, then checks each descriptor's exact bound-primary membership through an index. This is a concrete integration gap: application production code needs a public owner port or equivalent owner-internal coordination. The research private import is not a proposed application boundary.

### Finite ordinary-batch evidence

The two source banks use maintained member/completion authors, the unchanged late relationship hook and real measured fixture input/output bytes. Their operation record preimages are placeholders, so they are Native semantic fixtures, not processing-publication proofs. The original two groups each contain three independent output roles and one causal source.

| Observation | One group / 3 members | Two groups / 6 members |
|---|---:|---:|
| Complete original journals / bytes | 5 / 98,306 | 9 / 156,417 |
| Original assertions / entries | 95 / 33 | 165 / 43 |
| Direct documentary incidences | 10 | 20 |
| Distinct exact prefix selectors | 8 | 15 |
| Direct factor vertices / edges | 54 / 67 | 83 / 111 |
| Complete sealed factor/fact rows | 689 | 1,176 |
| Complete length-framed bytes hashed | 574,690 | 977,621 |
| Logical scope cells, all four scopes | 389 | 1,174 |
| Logical recorded-history cells | 327 | 1,050 |
| Member-selected snapshot occurrences in oracle | 18 | 60 |
| Exact shared single-scope query comparisons | 9 | 9 |

Both compact builds seal before any oracle/cell enumeration. All four complete logical relations equal actual current `member_relevance` plus actual catalog staging. The nine single-scope queries independently execute shared factors and match current public search support; two additional union/conjunction cases are semantic comparisons using diagnostic cells. Each missing-term query scans 95 or 165 original assertion candidates in this research implementation, then performs zero history/State/applicability traversal. Existing posting indexes were not measured as a candidate-scan optimization.

The member/input/collection/recorded scope cell counts are respectively 35/15/12/327 and 70/30/24/1,050. One positive input query visits 4 versus 8 distinct State factors and 3 versus 6 direct causal edges; only the selected source's three outputs match. A shared late recorded query settles 13 versus 25 distinct factor nodes and examines 12 versus 24 reverse edges to return all three versus six members. Full field widths and fixed completion overhead are present; these two finite observations do not establish a generic slope or a complete production growth bound.

A separate cold source-bank reconstruction produces the identical compact generation and every serialized compact record without using the prior catalog for construction or query facts. It is a local source-bank rebuild, not authenticated archive-only recovery or a serialized compact-loader implementation. The close-failure control retains the same original Native owner, blocks all four query scopes while receiving is uncertain, then succeeds only after explicit retry receives that owner.

## Completion identity, schema and read stability

Replace the physical membership representation and the associated completeness checks together. The new complete digest must cover every source fact, original entry and lexical/profile projection; exact prefixes; all direct support/selection/root/import/gate edges; member seeds; source/structure coverage and policy/representation identity. A digest of only member roots would miss a changed projection. Expanded row count is no longer the completeness criterion; successful complete source/structure/rule compilation and checked relation coverage are.

Use a domain-separated representation/generation identity rather than keeping the old `dataset/v1`/`generation/v1` meaning while hashing different contents. Keep the extraction semantics pin distinct from physical representation policy. A changed generation naturally changes the existing read identity and invalidates older page tokens. Publication still atomically checks the exact pending build, collection epoch, archive root, provenance identity and active permissions.

`catalog_provenance_index_models.py`, `catalog_db.py` and `state_migrations` own the model, explicit schema upgrade/init and schema verification. Current pre-v1 policy is a coordinated hard cut, not a dual-format compatibility layer or silent startup rebuild. Recoverable projection rows may be rebuilt from verified archives; unrelated durable application data must survive. Contract atlas/state/growth declarations and SQLite/PostgreSQL schema fixtures must be reviewed with the owning change. No protected component/runtime boundary or archive/provenance schema change is implied by this proposal.

One existing ambiguity requires explicit review: `_exact_support` orders by journal, entry sequence, assertion ID and scope, but not selected prefix. The same original assertion can therefore have several equally ordered exact prefix supports. The reference compares the complete tied support set and records the actual maintained answer; it does not silently canonize a new prefix order. Choosing a deterministic tie-breaker is an observable evidence-selection policy decision, separate from preserving artifact matches.

## Currentness, failure and recovery

Complete indexed facts remain subordinate to the exact admitted source endpoint, upload/construction/archive root, selected contract identities and registered owner lifetime. A new prefix, changed endpoint or source generation, different contract/policy, lost current permission, rollback of a pending build, or unconfirmed Native cursor/connection receiving cannot inherit a positive completion decision. Immutable source facts may remain reusable only while their original owner and exact current fences remain valid.

The catalog build belongs to the existing transaction/epoch protocol. A lost commit acknowledgement is reconciled against that exact original build receipt; no cached “done” flag advances another actor's cursor. Original cursor, reader, transaction and owner close failures require receiving through their original owners before proceeding. Generic current providers remain the fail-closed fallback where no completed immutable-source port is available.

An archive-only rebuild must read authenticated sealed archive journals, structure objects, root-bound member histories and exact source proofs, then compile the same compact representation and digest. It must not consult the former flat catalog for missing closure/support facts. The existing independent recovery tool continues to verify/recover archive bytes and provenance without depending on this representation.
