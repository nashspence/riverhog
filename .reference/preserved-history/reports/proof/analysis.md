# Preserved history semantics: source audit and executable witnesses

## Conclusion and evidence boundary

The dense-rank reset is an implementation cost, not an established requirement of preserved history. The Native semantics admits both new vertices between previously ordered vertices and new edges between existing vertices. It does not require documentary arrival order to be a topological order. No universal impossibility of strict linear total work has been proved here.

Removing repeated Core rank resets fixes the measured implementation failure. It does not establish strict linear work for the complete path: deferred graphs use the existing Native online owner, whose accepted-stream analysis and remaining implementation costs are separate obligations.

A later independent source proof and executed component family now establish a stronger implementation-specific limit: at the final combined candidate `27f097d63efadd84125e2dd55c9271778561f214`, the retained Native level/fuel algorithm can make `k³` old adjacency visits for `2k²+6k−1` distinct accepted edges. See `native-promotion-review.md` for the exact proof, source hashes, and revised original receipt. This is an `Ω(m^(3/2))` family for that algorithm, not a universal lower bound imposed by preserved history semantics. A separate actual Core/Native two-prefix replay has now confirmed the `k=2` embedding and its eight old-path visits; it does not turn the component family into a Core scaling or archive qualification result.

The frozen baseline is commit `4a6a863e556f93e505728e21d8e6e2b9dc01190b`, tree `02c27e189eb59a2788912750a4f0483aa468f8ae`, with Python 3.12.3. The machine-readable receipts contain the authoritative identities. Every baseline witness below finished with unchanged owner hashes and a clean checkout. The candidate cross-window observation records the baseline commit plus its complete modified tracked source patch and before/after hashes; it is an intermediate source-bound observation, not a claim about subsequent edits or complete qualification.

## What the owning source permits

In [`_semantic_program.py`, line 586](https://github.com/nashspence/riverhog/blob/4a6a863e556f93e505728e21d8e6e2b9dc01190b/packages/riverhog-provenance/src/riverhog_provenance/_semantic_program.py#L586), derivation validation resolves the two State references and submits their identities to the graph checker. At line 594, an unqualified derivation ends without requiring a producing activity, an event timestamp, or a relation between assertion arrival order and State order. Specialization uses the analogous graph check at line 617.

Documentary append-only storage is distinct from effective graph monotonicity. [`_online_dag.py`, line 473](https://github.com/nashspence/riverhog/blob/4a6a863e556f93e505728e21d8e6e2b9dc01190b/packages/riverhog-provenance/src/riverhog_provenance/_online_dag.py#L473) defines an insertion-only run and gives real corrections a distinct run. [`_correction_projection.py`, line 177](https://github.com/nashspence/riverhog/blob/4a6a863e556f93e505728e21d8e6e2b9dc01190b/packages/riverhog-provenance/src/riverhog_provenance/_correction_projection.py#L177) separately charges rebuilding an active view for each real correction. A reversal after an actual retraction belongs to a new epoch; merging all historical epoch edges would reject valid histories and erase the distinction between earlier validity and later correction.

The producer constructs qualified causal edges from exact supplied source State references to the observed output State in [`canonical_production.py`, line 179](https://github.com/nashspence/riverhog/blob/4a6a863e556f93e505728e21d8e6e2b9dc01190b/packages/riverhog-client/src/riverhog_client/canonical_production.py#L179). This common producer shape does not restrict all admitted imported documentary history. `CanonicalHistoryTransfer._journal` preserves exact selected bytes and extends immutable source prefixes; it does not rewrite their derivations into a preferred assertion order.

## Native validity witnesses

The initial graph is `a → b`. These are actual public Native authoring and validation executions, not merely mathematical DAG examples.

| Added history | Observed result | What it establishes |
|---|---|---|
| Fresh `x → b`, then later `a → x` | Accepted | A formerly fresh source can later need a position between old vertices. |
| Fresh `y → b` and `a → y` in one frame | Accepted | Mixed boundaries occur within one admitted frame. |
| Add `c → d`, then existing `c → a` | Accepted | New edges between existing State identities are admitted. |
| Fresh `b → z`, `z → a` | Rejected by both validation and authoring with `derivation graph contains a cycle` | The corresponding genuine cycle remains invalid. |
| Fresh-only `x → y` in one suffix frame, then `y → a` in another | Accepted | A globally one-sided fresh block may reveal its old-graph boundary after its internal edge. |

The first four cases are in `baseline-run/results.json`, with exact `.jsonseq` files, hashes, and the original `command.json`. The last case is in `cross-window-native/results.json`; its three exact prefixes are also retained. `additional-command-receipts.json` records their original process exits and commands. These checks establish source validity; they do not by themselves establish Core rank cost.

## Actual Core rank work

`replay_cross_window_core.py` feeds the same saved bytes through the maintained service fixture. Its first selection contains only `a → b`; its second selection adds both suffix frames `x → y`, then `y → a`. Production work budgets remain unchanged.

| Source | Initial rank items | Suffix rank items | Suffix reset vertices |
|---|---:|---:|---:|
| Frozen baseline | 5 | 15 | 4 |
| Whole-suffix candidate captured in `cross-window-core-candidate/command.json` | 5 | 8 | 0 |

Both selected prefixes sealed in both runs. The final order was `x < y < a < b`. Native read the two new frames with zero old-prefix source octets, and the observed construction originals were received. Baseline script elapsed time was 18.523 seconds; the candidate original process receipt was 18.549 seconds, including 11.837 seconds inside the script boundary. These timings are diagnostic, not production budgets.

### Why whole-suffix partitioning is sound

Hold a completed old topological order fixed. Let **After** contain all fresh vertices reachable from an old-to-fresh edge through fresh-to-fresh edges. Put every other fresh vertex in **Before**. Reject this placement strategy if an old-to-old edge reverses the retained order, if an After vertex points into the old graph, or if the fresh induced graph cycles.

Otherwise, `topological(Before), old order, topological(After)` is valid. Closure rules out After-to-Before edges; the definition rules out old-to-Before edges; the explicit check rules out After-to-old edges. Every remaining edge is internal to one ordered part or goes to a later part.

The reviewed candidate accumulates fresh indegrees across all union windows, seeds only indexed pending rows, propagates the After mark during fresh-only Kahn work, and finalizes only pending labels. Its abstract continuation rank work is `3 × fresh vertices + arcs whose source is fresh`; new old-source arcs are checked while the union is built. This is independent of how the finite suffix is split into frames or pages. It is not a claim that all SQLite, I/O, custody, or correction costs are constant or linear in this same metric.

The earlier bounded-window helper is superseded. Its exact source is retained as `bounded-window-epoch-rank.py`, SHA-256 `abc2a410cc20562b57349a5830760d2b7b6060862edc9693043616f45b5de7b1`. The 196,608-case `helper-oracle.json` verifies that helper's scoped partition behavior only. It does not validate the later whole-suffix implementation.

## A measured residual family in the baseline

Start with `n` disjoint edges `u_i → v_i`, using UUIDs ordered `u0 < v0 < u1 < v1 < …`. Append `u1 → u0`, then `u2 → u1`, and so on. All prefixes are acyclic. With the baseline Kahn ordering, each new edge runs backward and triggers a reset of all `2n` vertices.

| n | Rank items for successive selected prefixes | Total reset vertices |
|---:|---|---:|
| 3 | 15, 22, 23 | 12 |
| 5 | 25, 36, 37, 38, 39 | 40 |

`old-old-core-baseline/results.json` records both actual maintained Core/Native controls, source hashes, all prefixes, and receiving receipts; the original process exited 0. Both match `2n(n−1)` reset visits for only `2n−1` final unique edges. The family demonstrates quadratic work of this reset implementation. It is not a lower bound for other implementations or for preserved history itself.

## Certificate representation and accurate Native deferral

[`graph_certificates.py`, line 119](https://github.com/nashspence/riverhog/blob/4a6a863e556f93e505728e21d8e6e2b9dc01190b/packages/riverhog-provenance/src/riverhog_provenance/graph_certificates.py#L119) checks an individual inequality `0 ≤ source_rank < target_rank < vertex_count` and exact finite source/frame binding. It does not check density, global uniqueness, or cross-edge equality of rank values. [`_generic_semantics.py`, line 1094](https://github.com/nashspence/riverhog/blob/4a6a863e556f93e505728e21d8e6e2b9dc01190b/packages/riverhog-provenance/src/riverhog_provenance/_generic_semantics.py#L1094) retains direct source/target metadata after verification, not the numeric ranks.

This does not authorize arbitrary independent rank pairs: the protocol at `graph_certificates.py:143` requires an owner-created completed rank manifest and actual point evidence. Assigning `0,1` independently to every edge would otherwise appear to certify a cycle. A correct shared order or other owned acyclicity authority remains necessary; rewriting dense stored numbers is not independently established as necessary.

An accurate per-epoch/kind **deferred** result can instead return `None` consistently and let Native check every new edge. It must preserve exact source/union bindings, distinguish unavailability from a proven cycle, and keep the completed Scan usable for finite-prefix continuation. Source/version changes invalidate earlier certificate providers.

The existing Native transition supports this route. At `_semantic_edge.py:625`, seed admission occurs only when the run has no operation ID and its certified direct-edge queue is nonempty. At line 737, each seed batch inserts direct graph metadata and consumes the queue in the same transaction. `_online_dag.py:592` assigns the first operation ID; normal completion does not clear it. Later certified edges on a used run already pass through the online owner. Correction replacement at `_online_dag.py:1008` creates a new run and fresh work, giving that corrected graph its own necessary seed/replay. The once-per-run behavior across accepted prefixes is executed below; the new-run correction statement here is source review, not an additional executed correction arm.

### Executed deferred-state candidate

`replay_deferred_native.py` completed five actual Core/Native controls. Its source is pinned by `deferred-native-candidate/source.patch` (SHA-256 `26554e641cd70fddaffbaec86d6064ebef7f9d9e5a76c2e4fd7bbe8bb304f856`), the exact baseline commit, and 89 unchanged source/helper hashes. `command.json` records exit 0 and 100.996 seconds for the original process; `results.json` records 89.591 seconds inside the script boundary. This observation precedes subsequent Native product edits and is not silently attributed to them.

| Case | Core rank items by prefix | Certified arcs seeded by prefix | Final Native outcome |
|---|---|---|---|
| Existing-vertex family, n=3 | 15, 0, 0 | 0, 3, 0 | All three prefixes sealed |
| Mixed valid `a → x → b` | 5, 3 | 0, 1 | Sealed; both new edges accepted online |
| Mixed cycle `a → b → z → a` | 5, 3 | 0, 1 | Exact cycle error |
| Existing-vertex cycle after a successful deferred prefix | 15, 0, 0 | 0, 3, 0 | Exact cycle error on the third prefix |
| Fresh block across two suffix frames | 5, 8 | 0, 0 | Sealed with finite rank certificates |

Every suffix had zero old-vertex rank writes or reset work, unchanged stored old labels, zero Native old-prefix source octets, and received construction originals. The online observer recorded actual successful DAG applications and actual cycle outcomes; the certificate observer recorded `None` on deferred graph checks. The third-prefix cycle confirms that the online graph retains an edge accepted after its one-time seed. Both cycle failures preserved `derivation graph contains a cycle`.

The source review also checked publication authority: optional-certificate reads still require exact current source, frame digest, direct Arc membership, complete Union, and matching vertex/arc totals before returning `None`. Deferred completion records the unavailable disposition with zero settled/visited/prepend counters. Exact prior-result fields and the existing source/Scan version fences guard its atomic publication. No old-rank reset path remains in this captured candidate.

### Final combined-source replay

The unchanged observer was replayed on clean commit `27f097d63efadd84125e2dd55c9271778561f214`, tree `103827ec295f1edbb3bae8287890e4f60141e62a`. `deferred-native-final-command/result.json` records original exit 0, no timeout, received original, unchanged complete source, and 58.737 seconds of diagnostic outer elapsed time. `deferred-native-final/results.json` records all five passes, 51.022 seconds inside the script, and the same 89 owner/helper hashes before and after. The observer SHA-256 is `cbe58e50eb2e1d72434240d92bd382b963d478eed070f9bf81ce9343b8ca8ed8`; its exact bytes are retained as `deferred-native-final/frozen-observer.py`.

The final rank-work and certified-seed vectors exactly match the preceding table. Both cyclic histories fail with the original `derivation graph contains a cycle` message. Every suffix retains unchanged old rank rows, zero old rank writes or reset work, zero Native old-prefix source octets, and received construction originals. This is an actual complete finite-prefix semantic gate observation for these five cases. It is not complete archive/publication qualification; the independently owned full publication gate and its failure remain separate evidence.

## Literature scope and Native algorithm correspondence

The revised direct Native observation `native-promotion-family-03/results.json` runs the actual maintained owner with all edges admitted through `start`/`advance`. It records unique edge counts `19,35,55,107` and old main-path visits `8,27,64,216` for `k=2,3,4,6`; `k=3` with row budget one gives the same `27` visits. Every insertion is accepted and an independent static DAG check passes. The original `native-promotion-command-03/result.json` records exit 0, no timeout, unchanged clean commit/tree and a diagnostic elapsed time of 3.439 seconds. These are component work measurements, not archive publication qualification. The revised construction precreates every anchor through a disjoint outgoing leaf, so later anchor joins use only existing graph endpoints.

`native-promotion-core-command/result.json` separately records an actual `k=2` Core/Native embedding on that same clean candidate, original exit 0 in 48.370 seconds. Its public semantic input initially certifies 13 arcs on 23 graph vertices, then adds an unrelated existing-vertex bridge, six anchor joins, and two cross edges in explicit assertion-ID order. Both prefixes seal. The extension records accurate deferred proof availability, zero rank work or old rank writes, one seed of 13 certified arcs, nine accepted online edges, and main-path visits `4+4=8`. Exact rows, all online edge order, the single retained run, unchanged source hashes, zero Native old-prefix source octets, and receiving of both construction originals are checked in `native-promotion-core/results.json`. This verifies the source-level embedding through the real finite-prefix gate for one bounded case, without claiming archive/publication qualification or measuring corrections/restarts.

[Guéneau et al., ITP 2019](https://drops.dagstuhl.de/storage/00lipics/lipics-vol141-itp2019/LIPIcs.ITP.2019.18/LIPIcs.ITP.2019.18.pdf), Figure 2 and Sections 5–8, analyze a truly online variant whose backward-search fuel equals the source level. Its abstract accepted-stream bound is `O(m min(√m, n^(2/3)) + n)`. The replete-level invariant bounds the maximum level; each promotion pays for the promoted vertex's outgoing traversal. The paper verifies its OCaml implementation, not Riverhog.

Riverhog's `_online_dag.py:740` sets fuel to the source level; its horizontal backward search, level promotion, forward traversal, and incoming-edge maintenance match that algorithmic structure. This correspondence supports a proof direction, not an automatic complete-operation guarantee. SQLite indexed work, bounded-page overfetch, checkpoints, cleanup, seed construction, corrections, and repeated rejected operations must be charged explicitly. Undo restores levels after rejection, so repeatedly rejected requests cannot simply consume the accepted-stream potential once. The existing declaration at `_online_dag.py:201` expressly disclaims a whole-stream bound.

Published bounds for restricted order-maintenance or local topological algorithms are not universal lower bounds for exact cycle detection. The admitted old-old family makes the general incremental problem relevant, but neither its admission nor this implementation's reset costs prove that every exact implementation must be superlinear.

A primary-source scope check on 2026-11-30 confirms that this distinction remains relevant. [Deng et al., SWAT 2026, Section 1.1](https://drops.dagstuhl.de/storage/00lipics/lipics-vol370-swat2026/html/LIPIcs.SWAT.2026.17/LIPIcs.SWAT.2026.17.html) distinguishes combinatorial algorithms that maintain topological order from the almost-linear incremental SCC result of Chen et al., which does not maintain that order. Its own prediction theorem assumes a predicted permutation of the eventual edge sequence, an additional input outside Riverhog's contract. [Kyng's MFCS 2025 invited talk](https://drops.dagstuhl.de/storage/00lipics/lipics-vol345-mfcs2025/html/LIPIcs.MFCS.2025.3/LIPIcs.MFCS.2025.3.html) also includes cycle detection among almost-linear partially dynamic graph results. Neither source proves strict linear work impossible, nor transfers a complete-operation bound to this implementation.
