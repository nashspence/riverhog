Evidence paths in this report refer to `review/` inside [evidence.tar.xz](evidence.tar.xz). Links to raw evidence open that bundle; the original report is retained there unchanged.

# Read-only peer review of the compact reference

## Reviewed identity and scope

Final reviewed snapshot:

- `compact_reference.py`: SHA-256 `7a87f32f066a69da9ab68a39954997fb5daf4f5099cc13bf1c761dfd5e73f54d`.
- `run_reference.py`: SHA-256 `0e721b185f823f0b9d20180fb6143e490ab8e997db57be41fd081667423b5994`.
- Verbatim copies and capture receipt: [snapshot-04](evidence.tar.xz).
- Maintained policy source: Riverhog `3df618a29aa85fdee07a7825dca88e7ca126429e`, tree `c26eb97a280f91b93a2713ba23262c4ecc5cb998`.

This review read source and compared it with maintained policy. The reviewer did not edit the implementation or run/re-run experiments. Experimental outcomes belong to the catalog observer's separate receipts. Earlier snapshots are retained because concrete defects were reported and corrected during review.

**Verdict:** no remaining blocking source defect was found for the stated finite reference. Construction/sealing and the shared single-scope evaluators do not receive oracle membership cells or an uncharged transitive reachability relation. This is not production qualification, a universal complexity proof, or approval of a new source authority.

## Construction really precedes expansion

`CompactReference.__init__` calls `_compile` and `_seal`. Only afterward does `run_reference.main` call `expanded_cells`, construct the maintained flat catalog oracle, and compare results. The compiler consumes original journal/structure bytes, exact member bindings, Native source facts, and directly recorded history selections. The supplied member histories contain direct authoritative root/import record-set references, not expanded per-member closure answers.

The final compiler stores each original assertion and its lexical/profile/edge projection once, with birth/retirement metadata; each original entry and exact selected prefix; documentary incidence and predecessor-support edges; history-to-root/import-set links; set-to-direct-selection links; and member seeds. Sealing sorts and hashes those compact records, rather than enumerating member/assertion memberships.

For the ordinary independent-group family, the shared completion is compiled once and each member contributes its small direct history/member links. The compiler does not walk the shared completion once per member. The corrected `journal_subjects` lookup also avoids scanning a whole shared primary's subject population for every member. This is a source-level work observation, not merely a small stored-row count.

The seal still has global sorting/comparison work, full field widths, Native validation/index work, structural verification, and hash work. `seal_rows_hashed` alone is not a complete work measurement. No universal input-linear claim follows from a compact record count.

## Concrete issues found and corrected

| Earlier issue | Final source correction |
| --- | --- |
| `retain` scanned the entire original-owner list on every registration. Repeated `MemberHistoryHeads` constructions made ordinary build registration quadratic. | `owner_ids` performs identity-indexed membership; exact objects remain in LIFO order and are removed only after successful close. |
| `ExitStack.close` could discard a failing callback, so another wrapper close could claim receipt without retrying that original. | The wrapper enters `receiving` before close, leaves the failing original at the top, blocks queries, and retries that same object. The runner's injection targets the actual Native owner before its close. |
| `has_history` scanned all journal-subject rows for every member. | An index keyed by journal and local Artifact targets the relevant original rows. |
| The compiler lacked the maintained terminal/recovery rejection of unrelated journals. | One union walk from all member roots over direct factors checks exact journal-set coverage; it does not construct a member-by-node matrix. |
| Shared set/proof pages were repeatedly verified and decoded; per-history root/import expansion remained possible. | `VerifiedBankStore` verifies each typed set/descriptor/proof once, and history nodes point to shared root/import-set nodes. Each set's outgoing incidence is compiled once. |
| Recursive history-cycle DFS imposed Python recursion depth and revisited expanded history/set occurrences. | Iterative DFS runs over the direct bipartite history/import-set graph. A cycle there corresponds to a structural history-import cycle. |

The memo preserves the checks that matter: the complete typed `RecordSetRef` is collision-checked, original bound-head uniqueness/record ordering/terminal/commitment verification still executes, every new descriptor requires its exact primary among bound roots, and descriptor reuse requires the exact binding. Source-proof construction/inclusion and the original `verify_import` execute once; later uses compare all seven source-coordinate fields already verified by that method. Each distinct import record still receives exact Native selected-State comparison. The adapter's use of the maintained private set-verification primitive is explicitly a research seam; production needs an owned public port.

## Prefixes, retirement, and scope gates

Selected `p:` prefix nodes are distinct from internal `c:` predecessor-support nodes. Walking predecessor support recovers references introduced earlier without manufacturing additional selected snapshots. Prefix anchors are compared with original admitted entry coordinates, not relabeled current tails.

Documentary extraction visits all original assertions, including later-retired rows, and preserves forks. It uses Native's documentary classifier, so typed opaque JSON remains terminal. Birth/retirement intervals distinguish original inclusion from effective/retracted state at each selected prefix.

The State program matches maintained scope policy: effective generation/invalidation/derivation drives causal traversal; original attachments and observations remain eligible even when retired. Other States of the same local continuity Artifact receive recorded treatment, while their derivation inputs follow the maintained input-history rule. Mere documentary co-residence does not make another group's State causal.

Inherited bound extensions require both structural history visibility and exact original selected-State causal applicability. The shared query computes these as separate conditions and intersects them. It resolves local subjects at the selected bound prefix and preserves exact external subjects; State/Occurrence/Artifact and generation-Activity endpoints match the maintained rule.

For the input-history minimum witness, only a derivation edge can first propagate State support to a member seed. Static witness ranks travel unchanged through reverse causal edges, so priority-queue settlement selects the minimum reachable witness. Recorded continuity seeds may receive downstream input support without making the continuity State itself causal. Own-history bound claims remain member support, rather than being relabeled input support.

## Query independence and remaining limits

`recorded_query` and `shared_scope_query` consume sealed source factors directly. They never call `expanded_cells` or consume oracle/diagnostic cells. Their candidate matching occurs before history/State work; an absent lexical candidate exits before graph expansion. The maintained exact matcher is reused, but memberships are independently derived.

Conjunction and multi-scope-union comparisons still use post-seal diagnostic cells. They are semantic comparisons, not executions of a completed compact conjunction planner. Stable pagination and changed-read controls still execute the maintained flat public catalog. They do not qualify compact multi-page continuation or live permission fences.

Generic remaining work is real: `_state_parts` can scan a journal's originals for multiple distinct States; candidate extensions can be compared with multiple exact root prefixes; bound applicability can revisit causal/history graphs. The ordinary disjoint-primary/single-completion-selector family avoids those particular products. The final compiler's shared set factors do not make every query join automatically linear. Full field widths and Native point-selection work also need their own accounting.

## Completeness, authority, and receiving limits

The final digest covers original facts and entry coordinates, extraction data, direct factor edges, typed structural records, source/structure byte identities, member seeds, coverage, and policy identity. It is built before diagnostic expansion. The exact-journal union check closes the earlier unrelated-source acceptance gap for the supplied bank.

Nevertheless, `bank.json` is not itself a published archive-root or permission authority. Completeness is conditional on receiving the whole authenticated bank/member inventory from the owning reader. The synthetic fixture has only its declared bank authority; the separate real-publication path must establish its actual root/ciphertext provenance. The reference has no integrated current upload epoch, principal, archive-copy, pending-generation, or permission fence, and it does not demonstrate reopening a durable compact generation after process restart.

The corrected original-owner close control is meaningful but narrow: it injects failure before the actual Native close, retains that object, blocks all query scopes, and retries it. It does not exercise unreturned construction failure, close-after-effect acknowledgment loss, or current-source mutation. Those risks must not be claimed covered by this reference merely because separate existing-main controls exercise their existing owner implementations.

No product source change, broader experiment, semantic narrowing, raised limit, or nonlinear allowance is endorsed by this review.
