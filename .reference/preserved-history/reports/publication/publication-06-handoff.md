# Publication 06: destination failure, recorded cleanup, watchdog process exit

The final complete-operation witness **failed** on clean source `f14388c4d19f1acd547c5e849efdccff6855e456`, tree `74a064741837b1ebeb284f181f5d3e5094714df7`. Four of six destination appends returned. The fifth was still validating its first fresh journal frame when the destination API POST deadline expired.

The child saved a complete result with `success=false` and `cleanup_confirmed=true`. Its recorded cleanup boundary was 357.253270 process seconds / 240.798276 shared destination seconds. **The parent then terminated that child at the unchanged 360-second watchdog and received exit -15 at 360.116567 seconds.** This is not a normal child exit or a passing process-bound observation. The saved child cleanup and the outer watchdog receipt are separate evidence and must both remain visible.

## Why this was a new candidate run

Publication 06 followed the concrete cold-custody correctness fix, not an unchanged trial. The selected dynamic custody stage now returns its original `False` yield instead of falling through to catalog projection; only a fresh claim-fenced absence selection permits later stages. The new source passed all four maintained lint commands and the combined 60-case wake/custody control before this run. The observer, input identity, numeric policy and original 360-second process / 240-second source / one shared 240-second destination bounds were retained.

Publication 05 and its then-current disposition remain unchanged historical evidence on 27f. Neither earlier component positives nor the new 60-case gate qualify the failed full operation.

## Exact observed boundaries

| Event | Observer process seconds | Shared destination seconds, where recorded |
| --- | ---: | ---: |
| Source publication complete | 114.546286 | — |
| Destination publication phase entered | 116.453271 | — |
| Destination append 1 returned | 180.834322 | — |
| Destination append 2 returned | 219.983007 | — |
| Destination append 3 returned | 256.511028 | — |
| Destination append 4 returned | 333.735478 | — |
| Destination append 5 entered | 333.741597 | — |
| API POST deadline check failed | 356.482521 | 240.027527 |
| Original-close return observed | 356.754894 | — |
| Child-recorded complete cleanup/accounting boundary | 357.253270 | 240.798276 |

The outer wrapper's separately measured elapsed time was 360.116567 seconds, with watchdog timeout true and original child exit -15 received. The child result's process-deadline flag describes its earlier recorded accounting point; it cannot replace the wrapper's terminated-process outcome. No cause for the interval between those observations is inferred here.

The sixth primary append, required shared completion, next processing generation, verification of that generation and independent archive recovery were not reached. The failure was raised before the next API POST in the journal-seal path. No original timing or work allowance was reset.

## Original receiving recorded before termination

All **215 physical originals** were collected and their own results received. This includes three physical SQLite contention error outcomes; receipt completeness does not imply every physical outcome succeeded. All **1,186 maintenance originals** returned. The ledger has no receiving errors or unfinished maintenance originals.

All **36 Native construction originals/owners** and their dependents were received: 35 had begun construction and one was an unbegun owner. All three Primary owners received their corpus, memo, namespace and corpus-connection lifetimes. The recorded logical contexts, retention reservations/targets, payload-input owners and bytes, and Native connections/cursors/blobs/operations/closing/unreturned counters are all zero. These are affirmative child-recorded receiving facts, preserved even though the parent subsequently received a watchdog-terminated process.

All **222 completed full-timer waits were notified**. There were no unnotified waits lasting at least one second and no observed long empty-ledger-after-busy interval. The event stream contains 1,181 maintenance turns, 1,129 full sweeps, 691 progressed turns and 1,525 wake notifications. These observations do not establish CPU cost or a causal speed comparison with previous runs.

## Exact copied-runtime boundary of the fifth primary

The retained destination catalog contains seven journal validation jobs: two imported source journals, four completed destination-primary journals, and the active fifth primary. All seven Core epoch scans, topology, union and rank preparations are complete. All fourteen graph results are complete and all fourteen rank results are acyclic. Every predecessor binding is null.

The active journal is `urn:uuid:490d7741-e9e9-48af-b74e-110d51e50847`, workspace `a078f1b1501a45e2a9060f3ea2d20eae`. Its complete source binding covers 16,957 bytes in two frames. The Native checkpoint is version 68, phase `row-admit`, frame ordinal 0, with no retained child identity. Its input checkpoint has reached byte offset 14,794 and frame count 1, remains incomplete, and retains the first 14,792-byte JSON body as pending. The accepted prefix still has **zero frames and zero octets**.

Nineteen first-frame assertions have been staged. Entry preparation and assertion staging are done, as is the most recent Generic child; row semantics, semantic finish, prefix publication, the second frame and terminal receipt are not all complete. Staged assertions are not accepted-prefix authority. This is materially different from publication 05's fourth journal, which had accepted both frames and was awaiting terminal completion. Publication 06 is not blocked solely on that earlier terminal transition.

The first four destination artifacts have authentic custody receipts; the fifth does not. Its journal remains `validating`. Both Native DAG kinds are idle at version zero, with no edge/incoming/level/queue/seen/undo/retired rows. The observer records zero retained continuation calls, zero certified seed runs, and all five certificate lookups returning a certificate. The separately proved Native fallback Ω(m^1.5) family does not explain this live fixture. Neither observation establishes impossibility of preserved-history semantics or a safe further implementation shortcut.

## Native source counters

| Metric | Source publication | Destination publication |
| --- | ---: | ---: |
| Exact Native JSON calls | 4 | 13 |
| Exact Native JSON bytes returned | 22,582 | 105,193 |
| Old-prefix JSON bytes returned | 0 | 0 |
| Framing-window calls | 4 | 13 |
| Framing-window bytes returned | 26,000 | 119,444 |

There were nine source selections, maximum simultaneous Native exact-read originals one, and zero active read originals at close. Destination counters also record 17 history-structure staging calls/16,073 sent bytes, 12 exact-source-proof verifications/29,556 bytes, and 16 published-object reads/31,574 bytes. These counters do not measure capture-page physical I/O or recovery work.

## Source and original-file preservation

The child result records unchanged source, fixture inputs and both observers. A separate **parent post-receipt observation** used the exact frozen observer's source-identity helpers after the watchdog exit was received: all 2,613 tracked files, full commit/tree identity and clean status match the pre-run inventory. This observation is saved separately and is not presented as a child result or normal process exit.

Only runtime copies were opened with SQLite. All ten matching SQLite/sidecar files were copied first, totaling 8,601,600 bytes; no sidecars were present after the recorded cleanup. All ten raw original hashes remained unchanged after inspection. The original runtime remains retained.

## Evidence and final scope

- `../publication-06/process-receipt.json`: outer watchdog exit -15, original child receiving and elapsed time.
- `../publication-06/result.json`: child failure, earlier complete cleanup point, original owner receipts and zero residuals.
- `../publication-06/source-after-parent-received.json` and `source-after-parent-received-receipt.json`: separate parent full-source comparison after termination was received.
- `publication-06-summary.json` and `publication-06-receiving-summary.json`: streamed event totals and compact original/resource receiving facts.
- `publication-06-inspection/`: copied database manifest, jobs, catalog stages, exact Native controls, decoded active summary and final raw-original hash checks.

No further expensive trial or product change follows this observation. The current candidate remains growth-unqualified and is not ready to land. The maintainer's new direction permits independent campaign performance and cost/benefit work without making this Native reference a blanket dependency. Issue 1006 owns exact qualification of the aggregate 3 seconds/file plus 30 seconds of genuinely nongrowing work; this failed witness claims no pass against that target. The chronological integration-main cost/benefit deliverable remains separate from this reference.
