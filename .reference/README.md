# Issue 991: coordinated live-upload reference

**This candidate is supplied for independent evaluation. Composed growth acceptance remains withheld.** The source/transfer, live custody, compact discovery and query-owner changes are joined in one reviewable tree, but extending selected prefixes still repeats Native, epoch and topology preparation over old bytes. The real-publication observations below are separate evidence and do not override that counterexample.

Request: [comment 7264002913](https://github.com/nashspence/riverhog/issues/991#issuecomment-7264002913). Requested patch base: `a0e51875a86f6a99d74ab5cacbc8b8c919e0d1af`. Supplied Native input `2a3b05552d636fd3724300f6034ed4246ca59398` is included. The approved v2 exact destination/history-selection receipt remains in place; the withdrawn forensic provider-receipt directory and new archive carrier do not return.

Final source: `45bc378a07aa0f495177fb59312d900e331fdc38`, tree `d722012af45010427ebf08fb1f8208d39bea11c5`. The source bundle retains this exact commit and all tested arm checkpoints. A fresh repository seeded only with the requested base fetched the bundle and passed full Git object verification; see `live-upload/bundle-verification.json`. The published reference commit also contains this evidence directory; its separate publication record verifies whole-tree identity with the locally supplied reference commit.

PR #1014 merged during this work at `806017f830e9be3b30b24e6a9534bf233049cd1c`, subsequently inspected. Its only source difference from the requested base is the response-contract fixture correction already included here. The integration agent's [merge update](https://github.com/nashspence/riverhog/issues/991#issuecomment-7266828692) does not grant growth or throughput acceptance to this candidate.

## First review steps

Read the repeated-prefix counterexample before selecting integration work. Then verify the exact artifacts:

```sh
python .reference/live-upload/verify.py --extract /tmp/riverhog-991-evidence
git bundle verify .reference/live-upload/source.bundle
git fetch .reference/live-upload/source.bundle refs/heads/work/991-live-coordinated:refs/heads/reference-991-reproduce
git worktree add /tmp/riverhog-991-reproduce reference-991-reproduce
```

`source.patch` is the complete binary-capable diff from the requested base to the final source, excluding reference artifacts. `source.bundle` makes the exact local test commits reproducible even though the GitHub publication is reconstructed. `evidence.tar.xz` includes source/observer/input inventories, original test output, finite query inputs, frozen observers, failure traces, durable publication events and surviving runtime data. The archive's own SHA-256 inventory verifies every evidence file. All credentials in the fixture evidence are disposable in-process test credentials with no external service authority.

The Proffer record is `.reference/proffer.json`. Its validator is pinned to nashspence/proffer `2ce5e15c3191fcdc2be70213c0170f57c852a883`. Record validation checks shape and references, not correctness, permission to integrate, or performance acceptance.

## What the candidate coordinates

| Boundary | Implementation and ownership |
|---|---|
| Source root → prepared client source | A root-owned Native preparation streams exact selected facts and an indexed member-binding proof tree once. The SDK retains the original response and capability delegate through receiving. Each use makes fresh principal, immutable scope, claim/fence, root/member and readable-copy checks. The stream is an ordinary API transport, not an archive carrier. |
| Prepared source → processing writer | The existing claimed reader shares preparation across outputs; the existing writer retains one `CanonicalHistoryTransfer`. Structures are sent once and journals advance by actually acknowledged suffixes. A failed selection cannot be replaced by a different pending member before its original receives. |
| Open upload → direct custody | Existing Native and PrimaryFacts storage hold typed direct facts, original documentary references and prefix coverage. Incremental SCCs handle documentary cycles; invalid history-import cycles remain rejected. Actual acknowledged encrypted ranges drive readiness. SHA continuations avoid rehashing accepted physical ranges. No per-member ancestry/object enumeration or unchecked readiness flag is substituted. |
| Same facts → complete discovery | Root-qualified direct factors replace the eager membership matrix. Candidate-first frontiers, shared state/object factors and four-key minima build a complete durable query spool. Paging seeks by query/ordinal after validating the exact root-qualified anchor. The same compiler supports archive reconstruction. |
| Query/token lifetime | The application owner retains actual Sessions and failed postimage probes, signs and commits exact token expiry in the original transaction, and never replays an ambiguous write. Strict-expiry retirement locks the same query row and deletes bounded children. Different immutable scopes under one claim cannot reuse a spool; same-owner bearer refresh remains valid. |
| Maintenance receiving | Recognized writer contention during query-reaper acquisition defers only after original close. A failed maintenance sweep retains its normal full-sweep deadline while existing physical work continues through the unchanged receiving cadence. |

Immutable facts may survive sanctioned source growth; that does not make old authority current. Wrong-State rejection precedes immutable Ref acceptance. A partially admitted failed graph marks its original owner unusable until receiving completes. Stale jobs, changed source copies/construction, revoked claims and replaced scopes fail their owning fresh guards. Shutdown receives exact original constructors, streams, corpus/order connections, memo stores, physical results and namespaces. Terminal archive/catalog preparation still performs Native's complete semantic validation.

## The unresolved composed-growth counterexample

The maintained history-dependency create/append/seal path keeps one capture directory and transfers only missing bytes. Nevertheless, each longer accepted prefix starts a new Native workspace and resets epoch/topology preparation. The source-derived repeated work contains the sum of accepted prefix lengths, not just the final prefix plus newly added facts.

These axes are **initial journal frames** and **successively selected prefixes**. They are distinct from private ancestry depth D and sibling-output count M in the separate subpath fixtures.

| Initial frames | Selected prefixes | Appended/captured bytes | Native exact JSON reads | Epoch JSON reads | Topology JSON reads | Old-prefix Native JSON reread |
|---:|---:|---:|---:|---:|---:|---:|
| 2 | 2 | 7,686 | 14,206 | 14,206 | 14,206 | 6,526 |
| 4 | 2 | 9,998 | 18,822 | 18,822 | 18,822 | 8,834 |
| 2 | 3 | 8,842 | 23,040 | 23,040 | 23,040 | 14,206 |

Additional Native scan-window reads were 18,840 / 37,336 / 34,618 bytes. These counters describe overlapping layers and must not be casually summed into one I/O count. Rank preparation made six control calls per prefix but visited zero vertices/arcs in this documentary-only fixture; nontrivial rank work is unqualified.

The three-prefix receiving control recorded 1/2/3 cumulative original Native constructions and storages received, with zero pending originals, outstanding SQLite tickets or checked-out catalog connections after each prefix. A real progress-publication defect during parent retirement was corrected; the counterexample remains after that fix. Evidence: `source-transfer-evidence/final-arm-evidence.json`, the preserved original XMLs, and `prefix_extension_observer.py`; frozen counter checkpoint `f427a0a`, receiving/progress checkpoint `911bc0e`. The observer is characterization evidence, not a passing production growth gate.

The smallest remaining owner sequence is:

1. Retain accepted preparation lineage and cursors across proven same-directory appends, separately from fresh source-attempt authority.
2. After original readers/workspace leases receive, provide an explicit Native completed-prefix continuation that verifies the old accepted prefix and new authorized finite source before atomically continuing source, SHA and semantic state.
3. Account for new topology and rank obligations. New edges can invalidate finite ranks; skipping rank work or replacing it with ancestry walks does not establish the requested bound.

These are implementation changes. No product-intent exception, protected-contract relaxation or approval to weaken preservation is proposed.

## What the small direct-work controls do establish

The maintained prepared-source/transfer fixture independently varies private depth and siblings:

| Private depth | Siblings | Source preparations | Preparation bytes | Direct facts | Structures sent | Journal appends |
|---:|---:|---:|---:|---:|---:|---:|
| 2 | 2 | 1 | 27,761 | 138 | 9 | 6 |
| 4 | 2 | 1 | 30,623 | 156 | 9 | 8 |
| 2 | 4 | 1 | 53,009 | 252 | 17 | 10 |

A repeated exact selection sends no new facts, structure stages or journal bytes. Separate Native facts controls use `(D,M)=(8,8),(8,24),(24,8)` and check one original journal read per new node and exact direct-edge counts. Live readiness controls use `(2,2),(4,2),(2,4)`, hash each journal once, and count `2J−1` direct dependencies for the fixture's J journals. All source, failed-attempt and receiving counters remain scoped to their exact fixture.

Those results support the corresponding subpaths. They do not establish the primary shared ordinary-batch → next-processing-generation bound, nor a composed D+M bound after destination capture/validation, generic applicability joins and failed attempts are included. Generic candidate-prefix and history-visibility joins remain explicitly counted; zero lexical matches return before semantic graph preparation on the compiled catalog. No hidden membership matrix or universal linear query bound is claimed.

## Finite query equality and authority

At exact source `18897a9c15ed6fb9d804c39fc2ae84b5ac925348`, all 39 saved cases completed: 138 artifact rows, 147 pages, 177 calls and 30 direct continuation replays. All three generation identities match the earlier developmental comparison. Before/after inventories confirm the 2,595 tracked source files, six loaded owner modules, observer and 98 saved inputs stayed unchanged.

The existing support keys remain `journal_anchor.journal_id`, numeric `entry.sequence`, `assertion_id`, and `relationship`. Seven support chunks choose a different eligible exact prefix tied at the same four-key minimum; only `journal_anchor.through`, `prefix_bytes`, and `prefix_sha256` differ. The evidence retains both valid alternatives. This is semantic equality under the existing policy, not a new seven-key ordering or a claim that tied support bytes must match.

The finite bank uses `principal=None`. Separate maintained scope controls expose and correct the previous same-claim/different-capability replay: read identity now includes `member_scope={owner, claim_id, fence}` with fresh capability checks. Original-query Sessions, token expiry, ambiguous commit, zero/one-page cleanup and close-failure capacity have separate controls. Evidence: `research-live/final-equality`, `compact-current-evidence/scope-replay-*`, and `research-live/final-query-retirement`.

## Exact validation scopes

| Evidence directory | Frozen source | Completed result |
|---|---|---|
| `final-native-source` | `7c79ffe18a152fe939a51e88ec5c87742edfdfc1` | 49 passed |
| `final-live-boundaries` | same `7c79ffe` | 127 passed |
| `final-source-adapter` | `18897a9c15ed6fb9d804c39fc2ae84b5ac925348` | 16 passed |
| `final-query-retirement` | `abe60031389007a1acd43b2171f14054180c381b` | 20 passed |
| `final-maintenance-receiving` | `32764f15c2394e7e260b78c75529af680fa67969` | 7 passed |
| `final-stream-adapter` | final `45bc378` | 2 passed |
| `final-lint-after-stream` | final `45bc378` | reuse, Ruff format/check and mypy passed |
| `final-equality` | `18897a9` | 39 saved cases completed as described above |

All directories in this table are beneath `evidence/research-live` after extraction. Each focused group includes the exact command, source inventory, original subprocess result, log and completed JUnit when produced. The lint commands are the four pinned Python equivalents of the Makefile recipes; the make wrapper was not invoked. Later source deltas are explicit: SQLite adapter ownership, query-reaper writer deferral, failed-sweep receiving, and the in-process streaming adapter. Earlier green groups are not relabeled as executions of the final commit.

Both combined catalog groups reached their 360-second cutoff and are incomplete. The first exposed an actual `_CorpusOrder` `isolation_level` adapter mismatch; that adapter and failed-open namespace receiving were corrected and exercised by the 16-case group. The second stalled in a publication fixture. Passing progress markers are not completed test receipts. Developmental failures, dirty worktree caveats, an interrupted interface run, inherited SOCKS-proxy fixture failures and observer errors remain in their original logs/ledgers.

Static PostgreSQL compilation covered 19 statements and 21 INSERT projections, including the bounded ordinal seek. No PostgreSQL connection or execution is claimed. Full integration CI remains with the integration owner.

## Bounded real-publication observations

**No complete real-publication/retrieval/final-receiving witness passed.** All three observations remain available, including their frozen source and observer.

| Attempt | Source | Observed outcome | Receiving boundary |
|---|---|---|---|
| `publication-final-01` | `18897a9` | Source 240-second limit; one early member reclaimed; no completed publication. Original child returned at 249.34 process seconds. | Physical outcomes and primary owner received, but one finalizer logical context remained. Cleanup is not claimed. |
| `publication-final-02` | `32764f1` | Both source members reclaimed while open; source root/generation confirmed at 205.03 process seconds. Claim-scoped inputs retrieved. First destination append failed on missing `TimeoutNeutralTestClient.build_request` at 235.61 seconds. | All recorded originals and logical contexts received; `cleanup_confirmed=true`. Destination and independent recovery were not reached. |
| `publication-final-03` | final `45bc378` | Both source members reclaimed while open at 77.07 seconds; source publication and its original receiving completed at 233.72. Destination began at 263.92; two appends returned at 318.56 and 350.21; the third was entered. Parent enforced the absolute 360-second cutoff, child exit −15. |897 physical submission/collection/result events were recorded, but one of 2,612 maintenance originals has no return event. No final child result or final resource/logical-cleanup receipt exists. |

Attempt03's post-exit inventory verifies unchanged source, frozen observer and input bytes. It is explicitly a post-exit summary, not a fabricated child result or a replacement for semantic receiving. The source root, exact early receipts, generation, encrypted objects, 2 completed destination append events and surviving runtime are retained. Destination publication, later outputs, scratch-removal recovery and final cleanup remain unproved. Its 11 physical OperationalError receipts now include exact SQLite `BEGIN IMMEDIATE` contention traces in primary-fact retirement. Those failed attempts stay charged.


All attempts froze source, observer and inputs before starting and persisted phase, acknowledgement, early-receipt and original-result events as they occurred. The unchanged limits are 360 seconds for the complete process and 240 seconds for each source/destination publication; destination includes verification, receiving, teardown and independent recovery. A process exit or cancelled await is not a semantic/resource receipt.

The first failed observer omitted underlying maintenance SQL traces. The second captured maintenance traces and corrected concrete receiving/retirement boundaries. The third additionally captured original physical exception details and exercised standard build_request/send through the maintained adapter. Each rerun followed a concrete changed boundary. No unchanged legacy baseline, thousand-member campaign, watchdog increase or timing floor was used.

Resource conditions are explicit in `research-live/PLAN.md`: pinned Python 3.12.3 / uv 0.11.24, locked dependencies, source-owned numeric policy, SQLite 3.45.1, official age 1.3.1, existing KDF 1 / raw threshold 1 lifecycle fixture and a new disposable key's 1 MiB allowance. The encrypted fake-store port uses fsync-backed ciphertext files. Local test subprocesses use NO_PROXY=* because the injected SOCKS proxy is incompatible with the locked local-fixture dependencies. None of this qualifies an external provider, production security latency or full stove execution.

The final02 trace also documents a source-proven missing post-commit wake after disposition sealing. A possible missing wake after encrypted payload sealing is identified, but it does not explain the entire pair of source idle intervals. Those owner changes remain proposals, not measured improvements. The long source.finish interval had continuous turns and must not be relabeled as scheduler sleeping. See `source-transfer-evidence/final02-idle-gap-analysis.json` for exact clocks, source locations and causal limits.

## Integration disposition

Use this handoff to select and reproduce the source/readiness/query lifetime changes and their concrete counterexamples. Keep the unresolved prefix-continuation, actual due-selection/wake behavior, complete bounded publication, PostgreSQL execution and full integration gates visible. Proffer publication and record validation supply reviewable input; they do not accept this candidate or authorize merge, deployment, provider release, growth exceptions or throughput claims.
