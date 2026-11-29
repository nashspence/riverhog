Evidence paths in this readable copy refer to `review/` inside [evidence.tar.xz](evidence.tar.xz). The original report is retained there unchanged; local report links use the names exposed in this reference.

# Peer review: compositional custody reference

**Disposition: suitable as a qualified protected-contract research proposal; not closure of the ordinary-growth, deployed recovery, or real-publication gates.** This was read-only source/report review. I did not edit the custody owner's files or execute another publication or comparator. This review is outside the already frozen publication evidence archive and manifest.

## Reviewed snapshots

| Artifact | SHA-256 |
|---|---|
| `research-custody-commitment/observer/receipt_reference.py` (26,655 bytes) | `b2906c15d758bb2030c5960309cd03568d54314589d1b1a41bf1edc5309182c8` |
| `research-custody-commitment/observer/run_receipts.py` (15,868 bytes) | `550e22bb7cbf364dd1b55e250e714037c96b024dbf76898a6bff33a4e7a04adb` |
| `research-custody-commitment/CONTRACT.md` | `77097a9297f6e71df8dd74da208dab6824c57451b2378519eabf3612c365208b` |
| Root `riverhog-custody-query-reference/.reference/custody-query/DECISION.md` | `8bcc23fc8abd5a1c94be43282b7c32a8d95469f1d5139dd1d41fde696cb7222c` |

The compiler changed during review. Earlier findings below are classified against the exact current snapshot above, not attached to a result from another frozen observer. Matching frozen run/result identities must remain part of evidence curation.

## Resolved findings and sound boundaries

1. **Full original sealed receipt is bound.** The leaf retains the current custody item, including `sealed_receipt_sha256`. The maintained `_provenance_custody_object` computes that field from every octet of the original sealed-receipt JSON, so original stored-byte/hash identity, revision and completion time are transitively committed. `verify_witness` reconstructs this item from the archived receipt string before comparing it with the leaf. This is not a weakened plaintext-only leaf.
2. **Earlier sparse-map insertion defect is corrected.** The old conditional expression could put `current` on both sides of a right-bit insertion under an absent parent. Current explicit left/right reconstruction fixes that source defect. Earlier pre-fix results must stay separate; this review does not retroactively pass them.
3. **Repeated structure publication setup is reduced.** The initial code scanned every admitted history with `next(...)` for each history-object visit and re-parsed/re-hashed a structure before discovering its original leaf was reusable. Current code builds a measured history-path index and reuses an exact leaf immediately within the same immutable admitted source owner. Selection-side structure hashing is now counted separately. This resolves that concrete O(H)-per-lookup implementation issue without making inherited incidence free.
4. **Missing counter categories are added in current source.** `interned_nodes` records retained logical-node allocation. Span lookahead reads/parses, full original receipt hashing, selected ciphertext hashing/decryption and selected plaintext hashing now have explicit counters. These changes resolve the earlier omissions at source level; only a result frozen at this compiler revision may be credited with those counters. They do not measure all interpreter allocations or peak resident bytes.
5. **Canonical paths and a byte-read port are explicit.** Current adjustment and verification call the maintained canonical relative-path validator. The verifier receives a ciphertext reader instead of the producer's node/leaf object container. Expected physical-selection equality still comes from maintained Native closure after candidate sealing, and the hash/path/count reconstruction is separately implemented.

## Remaining material costs and gates

### Complete private-overlay enumeration remains

`ReceiptCompiler.compile` starts with its shared basis and enumerates **every item in accumulated `normal.delta` for every member and requested mode**, then looks up the base and replays each uncovered requirement. It does not retain the parent's compiled private receipt state and advance only the child's change. `compile_basis` correctly uses a persistent changed-subtree traversal, but that does not remove the separate full private-overlay scan.

One direct parent is insufficient for a linear bound in distinct source size. M siblings can import the same d-deep private lineage: there are O(d+M) distinct source descriptors/links but O(M*d) private visits here. Repeated successive-generation compilation can also replay ancestry cumulatively. `CONTRACT.md` correctly leaves private incidence I and a future source-owned private transition/memo algorithm as explicit gates, and restricts the finite example to six one-to-one lineages. That qualification must survive the handoff.

The illustrative bound should make the source-map traversal constant explicit as well: I item visits can require up to 256*I node traversal/lookup work, in addition to the stated 256*U updates. Actual source-map enumerations/diffs/lookups and public/private update counters should accompany the shorthand bound. A 256-depth map is a fixed finite construction, not a free data-structure term.

### Compression does not establish bounded production residency

Sparse maps retain interned nodes, including intermediate persistent states. Unary-span compression reduces the archived representation; it does not undo full-depth construction/hash work or retained Python nodes. Every compressed record is also individually encrypted/published by this reference. Its witness records, provider operations, ciphertext overhead, full original receipt bytes, retries and independent verification remain costs. The code is an in-memory finite comparator, not an installed bounded-residency owner.

For scale of the already durable *earlier* `result-02/candidate-seal.json` only: 18 cases caused 198 private requirement visits, 50,186 source-map node enumerations and 252 receipt-incidence updates; the public and private-count maps each recorded 64,512 update-path steps. Those counts belong to its earlier frozen compiler, not the current expanded instrumentation, and are not a final verifier-success assertion.

### Independent byte verification has explicit trusted inputs

The verifier authenticates serialized witness shape/hash/routing/counts and checks the original receipt, ciphertext and plaintext. Complete selection is a separate obligation: expected roots and selection/generation coordinates are supplied by the caller. In the finite runner, the current Native closure supplies the expected selection after candidate sealing; it still shares the admitted source and leaf-publication adapter, and its early-page supplement uses the selection compiler's page index. The expected commitment builder uses the same `SparseMap` implementation, although witness hash reconstruction is separate.

Consequently, a new-process byte-verification command using a previously received expected set is useful evidence, but it is not fresh Native admission from a deployed final archive. The proposed typed v2 envelope must authenticate collection/generation, exact selection/policy and witness roots together. The final archive's complete receipt/witness directory, terminal/count, root reachability and recovery/copy behavior remain implementation and protected-review work. The contract accurately states that this final carrier is not implemented.

None of these hashes proves historical worker/future receiving. Original ambiguous acknowledgments and safe release remain owned lifecycle gates. This is particularly relevant because the separate real corrected publication run failed without exporting its final original receiving ledger.

## Root decision review

The reviewed `DECISION.md` accurately keeps the complete lifecycle blocked. It separates the proposed public receipt/witness change from current evidence, avoids a general flat-SHA impossibility claim, rejects a generic one-parent/fanout linearity inference, preserves both failed real-publication observations, and keeps standalone archive recovery and original receiving distinct.

Its statement that hashing/indexes/retained nodes/bytes “remain charged” is best read as a design obligation, with the measured categories and unmeasured residency limits made explicit in the companion custody report. It should not imply exhaustive CPU/memory metering. Sequential lease/expiry controls must likewise remain distinct from observed concurrent scheduling; the query owner is handling that separate review.

No product format, source/history selection, quota, KDF, worker limit or deadline change is approved by this review.

## Addendum: frozen query owner and continuation controls

This addendum reviews query attempt 03 and its completed ordinary-bank evidence, without executing the comparator. It does not assign outcomes to the separate correction or staged-only runs that were still being completed when this review began.

| Reviewed artifact | SHA-256 |
|---|---|
| `research-query-plan/attempt-03/frozen-observer/query_owner.py` (25,326 bytes) | `52aae5454f10401c0043899b794bce0d8ad02f3efaf547e5a05fb5aaa497b579` |
| `research-query-plan/attempt-03/frozen-observer/run_query_reference.py` (22,930 bytes) | `9b5df37ad11b6a57b63bbfbc2a0c10839eb43ebb6f3d3ef537a740e5b661f0ee` |
| Companion `research-query-plan/QUERY.md` | `f496fcdc7a69695ffc0432878af68e432205218242f7f94a9897435799138233` |
| Revised root `DECISION.md` | `605a76a4afe6a2550972960e1553271dc561aeb2d17b63c0cb716250165720cb` |

**Disposition:** the source and recorded controls support the stated finite, synchronous, single-caller SQLite continuation observation. They do not establish a complete concurrent production query owner. I found no hidden whole-factor reevaluation on the retained page path, and no unresolved-original substitution in the exercised synchronous install/lease failure paths.

### What the completed observation supports

Attempt 03 received child exit 0 at an advisory 129.954648 seconds. Its eleven query cases each record exactly one whole factor evaluation, retained-page/replay counters do not increase the lexical/factor evaluation counters, and all eleven original query owners are recorded closed with no retained Sessions. The ordinary-bank results agree with maintained artifact membership and the declared exact support order. The runner compares collection identity, artifact identity/bytes/hash, and the full support list; any broader full-public-row comparison, including normalization of the intentionally different generation field, is separate evidence.

In source, `_ensure` returns immediately on a complete retained header. A current token with a missing spool raises before `_evaluate`. `page` then reads at most `page_size + 1` result rows through the ordered `(query_key, collection_id, artifact_id)` key. It verifies the fetched payload hashes and retains the exact incoming cursor for replay. A cold owner with no factor object is exercised against the same durable result rows. This supports retained-work reuse, not reconstruction of lost work.

Currentness is not skipped: maintained capability, allowed-collection, source/root, complete-generation and metadata/read-identity checks occur again on each page. They are not constant page-only work. There are two complete maintained selected-root scans per successful page method call, plus the install fence on initial completion. `QUERY.md` now explicitly accounts for `(2P + 1) * K` root rows under an unchanged successful view.

### Lease and original-Session handling

The protected page and expiry turns request the maintained SQLite `BEGIN IMMEDIATE` behavior. Lease extension uses a SQL `CASE` against the stored expiry, so an older issuing clock cannot shorten a later expiry. Expiry uses the conditional `DELETE ... RETURNING` mutation, with `max_token_expiry > 0` and strict `max_token_expiry < now`; payload rows are deleted only for headers actually retired in the same transaction. This preserves the codec's inclusive expiry second. The controls exercise older-clock issuance, renewal immediately before retirement mutation, exact-expiry acceptance, and rejection immediately after expiry.

For install/lease faults, the same original Session remains in `pending`; new page work is blocked while its outcome/close is unresolved. A precommit failure receives that Session's rollback and close before a fresh absence is accepted as aborted admission. A returned commit with a lost-ack injection closes the original and checks the exact header/monotone lease postimage. A failed install's subsequent reevaluation is explicitly counted; a failed lease reuses the prior cursor and existing factor result. A failed original close is retried on that original object. The controls cover these branches and do not substitute a fresh Session for original resource receiving.

These are deterministic sequential fault/interleaving controls. They do not exercise parallel threads, an unreturned database call, asynchronous late commit, killed process, cross-process duplicate admission, or ambiguous retirement commit. The report correctly distinguishes them from those production failure cases.

### Remaining production boundaries identified during review

- **Single caller is a required precondition.** One mutable `pending`/`expected_*` slot has no turn lock. Concurrent `page`/`receive` calls on one instance could overwrite original Session ownership. Database header locks do not solve that object-ownership problem. Production must serialize turns or retain separately keyed original turn owners. This is now explicit in `QUERY.md` and the root decision.
- **Unleased spool reclamation is absent.** `expire` intentionally ignores `max_token_expiry == 0`, and `close` receives Sessions rather than reclaiming those result rows. Empty queries, one-page queries, or admissions that never issue a token can therefore leave complete unleased spools. Producer-owner recovery must establish that no original first page/build or valid token still depends on them before bounded reclamation. Successful Session receiving does not establish that cleanup.
- **Compound member identity is required beyond the finite bank.** Internal factor/witness maps use artifact ID, while final SQL output uses `(collection_id, artifact_id)`. The one-collection fixture does not establish distinct histories for the same artifact ID appearing in multiple collections. Production keys must include the admitted source/root/collection generation and preserve independent support. The companion report now states this restriction.
- **Backend and resource obligations remain.** PostgreSQL header locking, concurrent admission arbitration, durable complete-result reservation, bounded/spillable intermediate state, bounded expiry scheduling and original cleanup outcome handling remain implementation gates. The adapter retains Python maps and an unbounded cleanup-key list. Its generic signing key, fixed fixture clock and illustrated SQL tables are not a production router/migration implementation.

The revised root decision now correctly calls the custody accounting categories required cost terms and explicitly says the counters are partial. It also records the query single-caller, compound-identity and unleased-spool gates. No change to the frozen publication archive or manifest was made for this addendum.
