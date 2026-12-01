# Preserved history: implementation repairs and the remaining algorithmic bound

This is an external reference for independent evaluation of [riverhog issue 991](https://github.com/nashspence/riverhog/issues/991). The candidate continues the same accepted-prefix, custody, transfer, query, and publication work from the previous reference. Its source is supplied as inspectable product files, a full binary patch, a delta from the previous source checkpoint, and a prerequisite-scoped Git bundle.

**Outcome:** the dense Core rank reset, bounded Native completion handoffs, repeated prepared-view restoration and missing writer-availability hint are repaired. A subsequently exposed cold-custody defect is also fixed: a selected custody child's `False` yield no longer permits catalog projection before a fresh fenced selection establishes receipt exhaustion. General linear growth remains unqualified: the current Native fallback has a proved accepted-stream family with Ω(m^(3/2)) old-edge visits, and an actual Core/Native embedding confirms that this path is reachable under the preserved history contract. This is an algorithm-specific limit, not an impossibility theorem for preserved history itself.

<!-- BEGIN LATEST_PUBLICATION -->

**Latest complete-publication witness: failed.** `publication-06` ran on `f14388c4d19f1acd547c5e849efdccff6855e456` with the unchanged 360-second process, 240-second source and one shared 240-second destination bounds. Its original exit was -15; watchdog timeout was true; the parent received the original after 360.116567 seconds.

The child recorded its complete accounting boundary at 357.253270 process seconds and 240.798276 destination seconds. Cleanup confirmed: `True`. Destination append returns recorded: 4.

**This saved child cleanup result is distinct from the later watchdog termination. No normal child exit was received; the parent received the terminated process.** The child accounting flag does not override the outer process deadline.

The original failure was `TimeoutError` in `destination.publication`: absolute observer boundary expired before API POST. That failed result is not replaced by earlier component positives.

The saved ledger records 215 physical result receipts from 215 submissions, 1186 returned maintenance originals, 36 Native construction originals/owners (35 begun, 1 unbegun), and 3 Primary owners. The [detailed handoff](preserved-history/reports/publication/publication-06-handoff.md) records the exact unfinished journal boundary, owner receipts, zero residuals and copies-only runtime inspection.

The received original and compact outcome are browsable in [publication-06-original.json](preserved-history/reports/publication/publication-06-original.json) and [publication-06-outcome.json](preserved-history/reports/publication/publication-06-outcome.json). The full archive retains the available original result, source inventories, observer, events and runtime evidence.

<!-- END LATEST_PUBLICATION -->

**The previous complete publication 05 witness failed on `27f097d63efadd84125e2dd55c9271778561f214`.** It hit the unchanged shared 240-second destination deadline during the fourth output's journal-seal loop. Source publication completed at 104.347 process seconds; three destination appends returned at 165.306, 205.765 and 267.698 seconds. The first deadline observation was at 345.878 process seconds / 240.391 destination seconds. Cleanup finished at process 347.094 seconds; the original child returned exit 1, with no watchdog timeout, and its parent received that exit at 351.275 seconds. Shared completion, next generation and independent archive recovery were not reached.

The failed run did complete original receiving: all 189 physical submissions were collected and their results received; all 1,168 maintenance originals returned; all 30 Native and three primary construction originals were received. Logical contexts, retention reservations, Native storage handles and payload inputs were empty after close. Source, inputs and both observers remained unchanged. This receiving success does not turn the failed publication into a pass.

There were zero unnotified waits of at least one second; all 262 waits requesting the full cadence returned notified. The retained fourth-output journal had accepted both frames and all 20 assertions, but its final completion marker/receipt remained outstanding. That terminal path still owes real source/currentness/binding/hash/frame checks, store freeze/summary and Core publication. A possible control-only transition fusion has not been established as a safe or sufficient further fix. This live fixture had zero retained continuations, no certified-seed runs and no online fallback workload. Its latency failure is therefore separate from the graph-family lower bound. The [publication 05 report](preserved-history/reports/publication/publication-05-handoff.md) preserves the exact observed boundary and receiving scope.

## Source identity and use

The exact final source and tree are recorded in `preserved-history/source.json`. Each experiment retains its own actual source identity, command, original exit, and available before/after hashes. A later candidate does not inherit an earlier passing receipt. Development patches and failed originals remain in the evidence archive.

The [browsable evidence index](preserved-history/reports/README.md) provides direct copies of the proof reviews, finite observations, publication handoff, cold-custody review and received originals. Their bytes and historical source labels are preserved. In particular, the semantic, rank, query and P/D/M runs at 27f are separate from the later custody-fix commit.

### New maintainer direction and campaign scope

The [new maintainer steering on issue 991](https://github.com/nashspence/riverhog/issues/991#issuecomment-7294823695) is explicitly acknowledged. **This Native reference is not a blanket dependency for campaign performance work.** The present candidate's failed growth obligation stays tracked and unqualified, so it is not ready to land; integration may nevertheless proceed with independent cost/benefit work and redesign.

The campaign completion target is aggregate **3 seconds per file plus 30 seconds of genuinely nongrowing work**, with acceptable growth. The per-file pool includes indirect preparation, publication, validation and required receiving; it is not a separate allowance for each operation. Payload, history and other independent dimensions remain explicit. [Issue 1006](https://github.com/nashspence/riverhog/issues/1006) owns the exact workload, configuration and budget qualification. No additional few-second F16 or 50 ms/member threshold is imposed here. This reference retains its original 360/240/shared 240 witness limits and does not claim a pass against the campaign target. The first campaign deliverable—a chronological cost/benefit account on integration main 806—belongs to the integration direction; this handoff does not claim to fulfill it.

Mechanisms and tests may change together under that direction, replacing obsolete private sequence/count assumptions with meaningful evidence while retaining relevant semantic, security, custody, authorization, growth and original-receiving protections. Material contract changes retain their owning review. Archive-format or major visible-experience changes require separate explicit approval. The reference does not impose its exact mechanism as a prerequisite for other campaign work. The [saved steering receipt](preserved-history/reports/integration-steering-7294823695.json) preserves the complete direction.

- Previous published reference: `abd1364390e2ca321ad9805118a745d81190b277`.
- Previous product checkpoint: `4a6a863e556f93e505728e21d8e6e2b9dc01190b`.
- Full patch and bundle prerequisite: `a0e51875a86f6a99d74ab5cacbc8b8c919e0d1af`.
- Inspected integration main: `806017f830e9be3b30b24e6a9534bf233049cd1c`.

Recovery used the **published** `abd1364390e2ca321ad9805118a745d81190b277` reference and its `4a6a863e` product checkpoint. This turn's new source chain is `4a6a863e → 9a2b7e10 → e4eb0cb9 → 27f097d6 → f14388c4`, with the exact full identities in `preserved-history/source.json`. The later unpublished 2,608-product-file follow-up mentioned in the maintainer steering was not recovered or verified here; no claim or receipt is attributed to that lost checkpoint.

Run `python .reference/preserved-history/verify.py` first. It verifies every reference file and every regular file inside the evidence archive. `--extract NEW_DIRECTORY` also extracts the verified evidence. The bundle verification receipt reconstructs the exact candidate in a fresh base-only repository, without object alternates, and runs full strict fsck. Both patches were independently applied to an isolated Git index and produced the exact source tree.

The previous evidence archive remains a companion at its immutable reference URL, with SHA-256 `dabdb232222eaf1619bab4817929c42175b2782593ea0e1f49bb3380080cf3d9`. The new archive contains this investigation's observations and recovered inputs; it does not relabel the old failures.

## 1. The repeated Core rank reset was an implementation defect

The recovered implementation assigned dense private ranks and rebuilt them when a new accepted prefix required a different order. The simple prepend example did work proportional to the retained graph. A stronger valid old-to-old family made the problem explicit: starting with `n` disjoint edges and adding `n−1` acyclic backward bridges caused `2n(n−1)` old-rank reset visits in the observed family. At `n=3`, the original work counts were `15,22,23`; at `n=5`, they were `25,36,37,38,39`. This is an implementation counterexample, not a requirement of historical identity.

The candidate preserves old private coordinates for ordinary extensions. A signed position consists of a `rank_before` bit and a nonnegative magnitude. A per-graph prepended count normalizes these private positions for the existing certificate contract. This uses the actual scalar domain; it does not reserve an artificial half-range.

New vertices remain pending across the entire finite suffix, including frame and page boundaries. The union accumulates fresh indegrees and initial old-to-fresh reachability across the complete suffix; fresh-only Kahn propagates reachability before final labels are published. Fresh vertices reachable from the old graph are placed after it; other fresh vertices are placed before it. Documentary arrival order therefore cannot prematurely freeze a fresh middle vertex. The ordinary rank-phase logical work is `3 V_new + E_new-source`, with no old rank rewrites. New old-source arcs are checked and charged by union; this formula is not total SQL or service work. The cross-window `x→y`, then `y→old-a` example changed from `5,15` work items with four resets to `5,8` with no old-rank reset.

When an old-to-old reversal or an old-reachable fresh-to-old edge requires general graph reasoning, the private result becomes explicitly **deferred**. The completed scan still records its exact source, frame, fact, arc and union bounds. The certificate provider checks these controls and returns no rank certificate; missing or damaged controls still fail closed. Future prefixes of that deferred epoch do not repeatedly rebuild private ranks.

Native already owns the general online cycle check. On transition from certified work, it seeds the previously certified direct arcs once for that retained run and then checks subsequent edges normally. A correction or replacement creates the appropriate new run. Deferred is therefore an honest statement about the availability of the optimization, not a declaration that an unchecked graph is acyclic.

The actual Core/Native semantic observers cover valid old-to-old bridges, valid mixed old/fresh edges, cycles, a cycle after an earlier deferred success, and the fresh cross-window case. They retain exact terminal error ordering, currentness, and original construction receiving. Those executed 27f receipts and their scope are listed below; they are not promoted to the later custody-fix source.

## 2. Native completion did unnecessary owner handoffs

The exact active journal saved from the failed publication was 16,957 bytes, with two frames and 20 semantic assertions. Replaying that original journal exposed fixed completion transitions in addition to the useful child work.

| Actual operation count | Recovered owner | Finish/cleanup fusion | Positive parent completion fusion |
|---|---:|---:|---:|
| Native advances | 354 | 209 | 171 |
| EntryReplay advances | 347 | 202 | 164 |
| Generic plans | 120 | 54 | 54 |
| SemanticFinish plans | 82 | 3 | 3 |
| Semantic row checks | 101 | 101 | 101 |
| Graph child plans | 11 | 11 | 11 |
| SQLite executions | 6,964 | 4,376 | 3,904 |
| Commits | 356 | 211 | 173 |

All three observations produced identical graph and materialized bytes, the same final anchor, the same assertions, and no findings. The count comparison is source-scoped in `evidence/publication/active-native-completion-comparison.json`; the final explicit typing dispatch followed that profile and has separate controls. These are operation counts on an exact saved journal, not a causal wall-time claim.

SemanticFinish now uses the unused portion of the existing row and byte allowance for fixed metadata transitions. It stops after the first content mutation, so later checks retain their committed-state boundary. GenericSemantics similarly performs empty cleanup transitions within the remaining allowance, publishing pending writes first.

For positive GenericSemantics and EntryPreparation results, the parent can complete the child after applying its one real prepared plan, under the same parent transaction and fence. It reserves the required step and control bytes, re-reads the exact applied checkpoint and prefix, and checks that obligations are empty. A one-row budget retains the previous seams. Insufficient byte allowance retains the original plan; it does not trigger a second plan. Rejection cleanup and the authentic error keep their original durable boundary. No multi-plan loop or larger work grant was added.

The 30 focused completion controls executed at the earlier clean e4eb0cb checkpoint include row budgets 1, 2, and 64, cold and warm owners, tight entry-body budgets, child mutation/error boundaries, and actual paired growth samples. The broader 1,498-sample generic growth command reached its original 360-second limit and remains incomplete.

## 3. Warm preparation checks now reuse parsed metadata safely

The retained Native slot was already warm, and the schema catalog was already cached. Profiling instead found repeated restoration of the completed epoch, topology, union and rank headers before each small Native turn. A representative staged profile recorded 66 readiness calls taking 4.389 inclusive seconds, versus one Native opening. These overlapping profile intervals are diagnostic and are not added into a latency decomposition.

The candidate stores a parsed preparation view inside the existing live slot. The first cold and first warm checks still use complete restoration. The view attaches only if its manifest equals the exact manifest already pinned by that slot's certificate provider. An existing view cannot be retargeted.

Every warm call executes one fresh snapshot and one joined query. It verifies the selected source, attempt, preparation directory, raw replay binding, full preparation manifest, Native worker identity, last epoch frame, independent topology and union facts, independent union and rank arcs, last rank vertex, and final graph result. A changed fence falls back to full restoration after closing the snapshot. A corrupt sentinel raises the same failure in the original order. This check remains outside Native `advance`'s exception cleanup, preserving the same session for repair and retry.

The new measured witness grew retained journals from `1→65→1,025`, corresponding to `17→145→2,065` rows in the probed relations. Every sample executed two application SQL statements (snapshot start plus joined query), returned one metadata row, and recorded 720 SQLite VM instructions, 5,383 bound parameter octets, and 291 detached logical metadata octets. It changed no rows, read no source payload, and performed no JSON codec or hashing work. Query plans used indexed searches without retained-history scans or temporary sorts. The declaration retains native metadata widths and an explicit logarithmic VM allowance; physical I/O, comparisons, and total replay remain separate costs.

Two review findings were corrected before freezing: the rank-vertex sentinel must precede the rank-arc sentinel, and cold restoration must reject topology/union count mixtures even if a concurrent writer reuses the same version. Corruption fixtures now use the actual preparation identity, so the intended missing-record tests execute instead of failing during fixture setup.

## 4. A real catalog-writer release was missing a wake hint

The failed publication's old busy wrapper combined several deferral causes, so its exact busy branch could not be reconstructed. A single bounded diagnostic used the actual source service, authentication, maintenance and physical owners with the existing 30-second idle cadence and original deadlines. It reproduced a specifically attributable catalog collision:

| Observed event | Process seconds |
|---|---:|
| Authentication writer begins successfully | 76.884670 |
| Scheduling writer receives SQLITE_BUSY | 76.909280 |
| Authentication commit observed | 76.915636 |
| Full maintenance sweep returns false | 76.960875 |
| Empty-ledger wait begins | 76.966468 |
| Wait expires without notification | 107.000037 |
| Next due selection / physical submission | 107.063613 / 107.074102 |

The diagnostic completed with original exit 0 in 117.113 seconds; all 103 physical originals were collected and received. It establishes the source scheduling defect, not destination or next-generation qualification.

The fix adds a single pending local availability hint. Fixed engine hooks observe a successful original SQLite `BEGIN IMMEDIATE` and the subsequent connection return after transaction receiving/reset. The two actual catalog-contention catches capture a generation before admission and arm after the failed session has unwound. This covers release-before-arm and release-after-arm. External writers and unknown or invalidated returns retain the ordinary timer fallback.

The callback belongs to the existing maintenance subscription. Unbinding serializes with an in-flight callback and releases it; listener counts do not accumulate on rebind. The hint grants no authority and clears no original or capacity charge. The next ordinary turn rechecks admission. Timers and limits are unchanged. Tests exercise commit, rollback, close failure, invalidation, external contention, callback loss, rebind, concurrent unbind, the exact authentication collision, and subsequent original receiving.

## 5. A cold custody yield was mistaken for stage exhaustion

The full 50-case wake/custody selection at 27f produced 49 passes and one real failure. Its canonical `test_retired_parent_can_receive_only_its_original_workflow_reply` failed during cold setup, before its intended lost-reply assertion, with `RuntimeError("catalog publication requires original artifact custody")`. Running that unchanged canonical test on the clean recovered 4a6a863e checkpoint reproduced the same failure in 40.463 seconds. Both original exits are 1, without timeout and with unchanged source. Matching test/helper files on integration main do not by themselves qualify integration-main runtime.

Finalization readiness already admits a closed, nonempty planner with complete payload seals; original artifact custody is work of the finalization plan itself. A dynamic custody selector deliberately chooses a member with a missing receipt. Its bounded preparation may yield a received `False` without advancing that member. The old pipeline interpreted every child `False` as permission to continue to catalog projection, whose existing original-custody guard correctly rejected the missing receipt. Priming custody before this canonical cold setup would have hidden that product boundary.

The product change adds an immutable stage disposition. Fixed stages keep their existing idle fallthrough; a selected dynamic custody child returns and caches its actual Boolean, including `False`, before any later stage is constructed. The original child and selection stay retained. Only a later workflow's fresh, claim-fenced absence result permits that dynamic stage to be skipped. The admission wrapper preserves the disposition when replacing the selector. No receipt, readiness bit, SQL query, work allowance or authority shortcut is added. Lost workflow feedback continues to receive the original `False` result without advancing or reconstructing the child; claim replacement and terminal drainage retain their existing fences.

The first controls exposed a separate direct-driver dependency. Three cold cases exhausted the unchanged 256-turn bound; both retained-False-feedback cases passed. A separately received diagnostic also failed at that bound and observed 217 refusals from the same-owner pending job's non-live branch, with flat late preparation counters. The exact job phase was not recorded in that diagnostic. These failed originals remain inspectable; the earlier diagnostic import failure also remains a setup failure.

The maintained scheduler already admits bounded primary retirement. The direct test loops had not driven that separate owner. The corrected driver now performs at most one existing primary-retirement admission after a received `False`, joins the actual worker outside SQL, and receives that original without admitting fresh retirement. The 256-turn bound, default byte allowances, product scheduler cadence and all custody checks are unchanged. It neither drains unboundedly nor fabricates or primes custody. The five corrected development controls passed in 103.114 seconds: both direct and admission-gated cold paths observed 19 real `False` yields, required fresh claim-fenced exhaustion, and published the authentic receipt bytes. Those positives are still 27f-plus-saved-patch receipts, not clean final-source qualification.

The later clean-source lint and combined wake/custody gate have their own rows below. The [independent cold-custody review](preserved-history/reports/cold-custody/review.md), its [original version](preserved-history/reports/cold-custody/review-initial.md), and [failed diagnostic summary](preserved-history/reports/cold-custody/failed-diagnostic-summary.json) preserve the causal distinction, exact reviewed files and receiving obligations. This correctness repair does not itself establish a complete-publication timing result or alter the separate Native algorithmic lower bound.

## 6. A rigorous limit of the current Native fallback

Removing Core's dense resets does not make the general Native graph algorithm linear. An independently reviewed construction exercises the actual maintained `OnlineDag.start` and `advance` implementation without inserting graph rows or levels directly.

Let `N=k²`. Build a main path with `N` edges in reverse arrival order, so all main vertices remain at level 1. Create `L=k(k+5)/2` anchor vertices, each with one disjoint outgoing leaf, then join the anchors in forward path order. The current level/fuel rules form consecutive anchor level blocks of size `i+2`. The last vertex of block `i` has level `i` and `i+1` horizontal incoming ancestors.

For `i=1..k`, insert an edge from that selected anchor to the main root. Its backward-search fuel is `i`. The first `i` visits exhaust that fuel; encountering the extra available predecessor detects zero fuel and raises the main root to `i+1`. Forward repair then traverses all `N` old main edges and promotes every main vertex. Outgoing anchor leaves do not alter this backward search. The graph remains acyclic throughout: anchor edges point toward the main path, with no path back.

The construction contains `m=2k²+6k−1` unique edges and `n=2k²+5k+1` vertices. Its cross insertions alone cause exactly `kN=k³` old-main-edge visits. Thus this implementation has an accepted-stream family requiring **Ω(m^(3/2))** old-edge visits in the ordinary growing-input model, for representable inputs. The finite scalar domain is not interpreted as an infinite machine; the formula identifies how work grows before the actual domain limit.

| k | Unique edges | Vertices | Measured old-main-edge visits |
|---:|---:|---:|---:|
| 2 | 19 | 19 | 8 |
| 3 | 35 | 34 | 27 |
| 4 | 55 | 53 | 64 |
| 6 | 107 | 103 | 216 |

All edges were accepted and passed an independent static DAG check. Repeating `k=3` at row budget 1 still produced 27 old-edge visits; smaller units change scheduling, not the total. The executed 27f receipt is `evidence/semantics/native-promotion-command-03/result.json`, with frozen observer, ordered edge streams, per-cross-edge observations and final SQLite artifacts in `native-promotion-family-03`. The [proof review](preserved-history/reports/proof/native-promotion-review.md) and [finite results](preserved-history/reports/proof/native-family-results.json) are also directly browsable.

This is a lower bound for the current Native algorithm, not a universal lower bound imposed by preserved history. The parameterized direct experiment is a Native component witness. A separate actual Core/Native k=2 embedding also passed on 27f. Its initial prefix was sealed with 13 finite proofs and 59 rank items. Its next prefix used one disjoint old-to-old reversal to select deferred mode, then the six anchor joins and two cross edges in canonical assertion-ID order. Core performed zero suffix rank items and zero old-rank writes; Native seeded exactly 13 prior arcs once, accepted all nine online edges, and visited the four-edge old main path twice. Both constructions and their storage were received, with zero Native old-prefix source octets during the extension. The original exited 0 in 48.370 seconds with the complete source unchanged. The service receipt is `evidence/semantics/native-promotion-core-command/result.json`; this finite embedding supports reachability, while the general formula is proved at the actual Native algorithm boundary. Rejected cycles, undo, corrections, cold restarts, SQL cost, archive processing and publication are outside this count formula and retain their own obligations. Neither 27f observation is relabeled as a later-source execution.

The distinction agrees with the research boundary. Haeupler et al. discuss restricted local ordering models; those lower bounds do not prove all cycle-detection methods must have the same cost. Order-maintenance data structures also show why dense numeric renumbering is not an intrinsic requirement. The Guéneau et al. analysis is relevant to the level/fuel online variant, but its verified OCaml implementation does not qualify Python, SQLite or the complete Riverhog operation. Recent almost-linear incremental cycle-detection work supplies `m^(1+o(1))` upper bounds under its own model, not a strict `O(m)` theorem for this system. The 2026 literature still distinguishes ordering, cycle/SCC maintenance and prediction assumptions.

Primary research sources:

- Haeupler, Kavitha, Mathew, Sen and Tarjan, incremental topological ordering: https://theory.stanford.edu/~virgi/cs267/papers/increm-toporder-tarjan.pdf
- Bender, Cole, Demaine, Farach-Colton and Zito, order maintenance: https://erikdemaine.org/papers/DietzSleator_ESA2002/paper.pdf
- Guéneau, Jourdan, Charguéraud and Pottier, verified incremental cycle detection: https://drops.dagstuhl.de/storage/00lipics/lipics-vol141-itp2019/LIPIcs.ITP.2019.18/LIPIcs.ITP.2019.18.pdf
- Chen, Kyng, Liu, Meierhans and Probst Gutenberg, incremental flow and cycle/SCC consequences: https://arxiv.org/abs/2311.18295
- Deng et al., incremental SCC with predictions, SWAT 2026: https://drops.dagstuhl.de/storage/00lipics/lipics-vol370-swat2026/html/LIPIcs.SWAT.2026.17/LIPIcs.SWAT.2026.17.html

## 7. Exact execution and qualification ledger

<!-- BEGIN FINAL_VALIDATION -->

| Selection | Observed result | Exact source | Original seconds |
|---|---|---|---:|
| Cold-custody source: all four maintained lint commands | passed | f14388c4 | 47.779 |
| Cold-custody source: complete focused wake/custody group | 60 passed; original passed | f14388c4 | 312.409 |
| All four maintained lint commands | passed | 27f097d6 | 48.279 |
| Rank, checkpoints, corrections and schema | 47 passed; original passed | 27f097d6 | 166.347 |
| Rank/certificate growth boundaries | 4 passed; original passed | 27f097d6 | 165.105 |
| Previous wake/custody original: cold failure | 49 passed, 1 failed; original failed | 27f097d6 | 141.817 |
| Clean recovered baseline: real cold failure | 0 passed, 1 failed; original failed | 4a6a863e | 40.463 |
| Query token and lifetime controls | 20 passed; original passed | 27f097d6 | 9.270 |
| Unchanged finite query bank | passed | 27f097d6 | 64.036 |
| Actual Core/Native semantic cases | passed | 27f097d6 | 58.737 |
| Parameterized Native component counterexample | passed | 27f097d6 | 3.439 |
| Actual k=2 Core/Native counterexample | passed | 27f097d6 | 48.370 |
| Native completion and paired growth | 30 passed; original passed | e4eb0cb9 | 22.150 |
| First cold controls | 2 passed, 3 failed; original failed | 27f097d6 + saved patch | 176.679 |
| Cold diagnostic import failure | failed | 27f097d6 + saved patch | 0.822 |
| Cold diagnostic with unchanged failing control | 0 passed, 1 failed; original failed | 27f097d6 + saved patch | 117.158 |
| Corrected direct-driver cold controls | 5 passed; original passed | 27f097d6 + saved patch | 103.114 |
| First changed-path development lint | passed | 27f097d6 + saved patch | 34.825 |
| Corrected-driver changed-path lint | passed | 27f097d6 + saved patch | 1.243 |

Prepared-view development controls passed 32 existing/import-order cases and seven new cases. Their complete before/after inventories match all 2,612 source files at 27f by path, byte count and SHA-256. The original e4eb0cb-plus-patch status and commands remain intact; `evidence/rank/prepared-view/final-27f097d6-source-match.json` records the exact tree-content mapping.

All four P/D/M originals below executed at 27f097d6, before the later cold-custody fix. Their full-source receipts are not relabeled as the latest candidate.

| P | D | M | Journals | Unique bytes | Facts | Edges | Native JSON bytes | Rank work | Old rank writes | Deferred | Native read parallelism |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2 | 2 | 2 | 10 | 59324 | 261 | 62 | 59294 | 9 | 0 | 0 | 1 |
| 3 | 2 | 2 | 12 | 73543 | 327 | 78 | 73505 | 13 | 0 | 0 | 1 |
| 2 | 4 | 2 | 12 | 62186 | 279 | 66 | 62152 | 9 | 0 | 0 | 1 |
| 2 | 2 | 4 | 14 | 84572 | 375 | 90 | 84530 | 9 | 0 | 0 | 1 |

All P/D/M arm conclusions retain their own process receipts and generated input bytes. Their controlled shapes are comparable; generated UUID byte streams are not claimed identical to earlier experiments. Each checks zero old-prefix Native JSON rereads, zero retained rank writes, exact imported States, revoked/replaced source guard rejection, original receiving, and the stated finite resource closure.

<!-- END FINAL_VALIDATION -->

The complete Native semantic and terminal gates remain in runtime code. Focused test selections are not complete package qualification. Executed PostgreSQL qualification, full integration suites, all required PR CI and independent integration acceptance remain with the integration owner. The PostgreSQL DDL fixture matches the new schema; that source check is not an executed PostgreSQL result.

The finite query bank retains its exact anchors and seven legitimate four-key support ties. Token and lifetime controls are separate. P/D/M arms measure actual transfer plus destination Native work with the stated construction and receiving scope; they do not replace the full archive witness. Planned certified-seed work is identified as planned rather than committed, and observed Native read parallelism is not a capacity claim.

## 8. Original failures remain inspectable

The prior reference contains publication01's source timeout, publication02's stale/current selection failure, and publication03's destination deadline after four appends. This investigation retains publication04's parent watchdog exit `−15` at 360.033454 seconds. Its source finished at 136.964 seconds; destination append returns occurred at 203.433, 253.375, 289.549 and 354.973 seconds. The fifth entered at 354.975 seconds. Shared completion, next generation and independent recovery were not reached. It recorded 195 physical submissions and 194 collections/result receipts, leaving one uncollected at termination. This is not a successful receiving or cleanup receipt. All original saved database and sidecar hashes were preserved while diagnosis used copies.

The first combined lint failed on explicit typing issues and was corrected in a separate commit. The broad generic growth command's timeout remains incomplete. Early prepared-view test setup failures, invalid selectors, rejected attempts to reconstruct a terminal source with an earlier replay binding, and the dirty-source preflight rejection are retained as their actual outcomes. They are not passing product evidence. Some early interactive rank development lacks a complete before/after source inventory; the report uses the recorded scope and does not fabricate one.

## Integration decision

The reference repairs concrete repeated rank work, Native completion handoffs, warm preparation restoration, a demonstrated missing writer-availability wake and premature cold-custody stage fallthrough. It preserves the original history, authority, error and receiving contracts. The remaining graph counterexample means that a blanket linear-growth acceptance for the current general fallback would be false. A future linear-growth claim requires a different proved graph method or an explicitly evaluated scope; these observations supply no authorization to weaken preservation semantics.

Use each exact source-scoped receipt to evaluate this candidate, and keep incomplete complete-operation or integration gates explicit. Independent campaign performance work may proceed without making this reference a blanket dependency. Proffer shape validation establishes record structure, not truth, acceptance, permission to integrate, or release authority.
