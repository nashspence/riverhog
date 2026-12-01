# Publication 05: received failure and exact remaining boundary

The full publication, next-generation and recovery witness **failed** on clean commit `27f097d63efadd84125e2dd55c9271778561f214`, tree `103827ec295f1edbb3bae8287890e4f60141e62a`. The original process returned exit 1 and was received after 351.274650 seconds; it was not terminated by the 360-second watchdog. The destination's shared 240-second clock expired before the fourth primary append could finish. Source, observer, maintenance observer and fixture input identities remained unchanged.

The catalog-availability correction removed the previously demonstrated unnotified long-wait pattern from this run. That narrower success does not turn this witness into a publication pass. Shared completion, the next processing generation and independent recovery were not reached.

## Boundaries and returned operations

| Observed event | Process seconds | Destination seconds, when applicable |
| --- | ---: | ---: |
| Source publication complete | 104.347244 | — |
| Destination publication phase entered | 105.483942 | — |
| Destination append 1 returned | 165.305679 | 59.819137 |
| Destination append 2 returned | 205.764680 | 100.278137 |
| Destination append 3 returned | 267.698065 | 162.211523 |
| Destination append 4 entered | 267.704076 | 162.217534 |
| First API POST deadline check failed | 345.877590 | 240.391048 |
| Complete cleanup/accounting boundary | 347.093911 | 241.607368 |
| Original child exit received by wrapper | 351.274650 elapsed | — |

There were three of six destination append returns. The fourth append was replaying its prepared primary's fresh journal. The deadline failed in the SDK journal seal path before the next API POST. The process boundary and complete receiving fit within 360 seconds; the destination boundary exceeded 240 seconds. No deadline or numeric policy was changed.

## Original receiving and retained evidence

All 189 submitted physical originals were collected and their own results received. All 1,168 maintenance originals returned. The receiving ledger has no anomalies or receiving errors. This includes the original outcomes of two observed physical SQLite contention errors; receipt completeness is not a claim that every physical outcome succeeded.

All 30 original Native constructions and their dependent storage owners were received. All three original Primary owners received their corpus, memo, namespace and corpus-connection lifetimes. After close, the logical contexts, retention reservations/targets, payload-input owners/bytes, and Native connections/cursors/blobs/operations are all zero. `cleanup_confirmed` is true. This is a fully received failure, unlike publication 04's watchdog termination with one physical result outstanding.

Only copies of the retained SQLite files were opened. The manifest copied all nine matching database/sidecar files (7,569,408 bytes); no sidecars were present after cleanup. All nine raw original hashes remained unchanged after inspection. The copied databases and hash receipts are in `publication-05-inspection/`; the untouched originals remain in `../publication-05/runtime/`.

## Exact fresh-journal completion boundary

The retained destination catalog has six admitted journal jobs: two imported source journals, three completed destination-primary journals, and the active fourth destination-primary journal. All six have completed Core epoch scan, state, topology, union and rank preparation. All twelve graph results are complete and rank results are acyclic. Every job has a null predecessor binding.

The active journal is `urn:uuid:be1c7528-112c-472d-8afd-6f474278f24e`, workspace `5b97911ca6f342bc84fdd4945752bb33`, with 16,959 source bytes. Its Native checkpoint is version 157, phase `frame`, with two accepted frames and 16,959 accepted octets. The input checkpoint says complete, at byte offset 16,959/frame count 2. There is no pending child identity. Its entry preparation, semantic finish, Generic semantics and assertion staging children are already `done`; the journal has 20 accepted assertions and no findings.

The final source/completion marker and final receipt remain outstanding. The catalog journal is still `validating`; its published validation offset remains zero until completion. Therefore all frames having been accepted is **not** a sealed-journal result or evidence that the remaining full workflow would pass. The fourth artifact has been registered but has no custody receipt; the first three have custody receipts. The destination remains open in archive phase `uploading` without shared completion.

Both Native DAG kinds are idle at version zero, with no DAG edge/incoming/level/queue/seen/undo/retired rows. No retained continuation or Native fallback ran in this fixture. The separately demonstrated accepted-edge family with Native fallback work Ω(m^1.5) is evidence about this implementation's general growth; it does not explain this live failure, and it does not establish impossibility of preserved-history semantics.

## Coordination observations

| Observation | Publication 04 | Publication 05 |
| --- | ---: | ---: |
| Maintenance turns | 1,163 | 1,163 |
| Full sweeps | 962 | 1,104 |
| Progressed turns | 689 | 641 |
| Wake notifications | 1,087 | 1,402 |
| Completed full-timer waits | 269 | 262 |
| Full-timer waits receiving notification | 268 | 262 |
| Unnotified waits at least one second | 1 | 0 |
| Physical submissions / collected original results | 195 / 194 | 189 / 189 |

The concrete 04 unnotified interval lasted 30.033113 seconds after a busy admission and an empty observed physical ledger. A separate attributed one-member diagnostic and deterministic controls established the missing catalog-writer-release notification; 04 itself did not record its exact busy predicate. In 05, every one of the 262 completed full-timer waits was notified, and no long unnotified empty-ledger-after-busy interval appears. The longest full wait, 12.331780 seconds, was notified. These observations support elimination of the demonstrated scheduling gap in this run, not a universal guarantee that no other wait is possible.

Source producer finish still made 80 finalization submissions, as in 03 and 04. The four destination append intervals contain 173, 149, 122 and 187 maintenance turns respectively. Their elapsed turn sums are 37.10049, 32.81100, 46.97957 and 52.43857 seconds, and elapsed wait sums are 18.17500, 3.49285, 6.83975 and 17.79321 seconds. These are nested/nonexclusive wall-time observations, not CPU attribution. They do not isolate a new bounded implementation fix or establish a speed regression across different runs.

## Native source observations and scope

| Metric | Source publication | Destination publication |
| --- | ---: | ---: |
| Exact Native JSON read calls | 4 | 12 |
| Exact Native JSON bytes returned | 22,582 | 90,401 |
| Old-prefix JSON bytes returned | 0 | 0 |
| Framing-window calls | 4 | 12 |
| Framing-window bytes returned | 26,000 | 102,487 |

The observer records eight source selections, zero calls to `continue_retained`, no certified seed plans, maximum Native read parallelism one, and zero active read originals at close. All four destination graph-certificate lookups returned certificates. Destination work additionally includes 15 history-structure staging calls/14,403 sent bytes, eight exact-source-proof verifications/19,704 bytes, and 16 published-object reads/31,574 bytes. These counts do not measure physical capture-page I/O or recovery work.

The source selections include the two fresh imported source-journal validations in the destination. The four destination primary bodies have also been read and accepted as frames. There is no old-prefix JSON replay or general Native fallback to remove from this retained boundary. Completing three more primary appends, shared completion, next generation and recovery still lacks a passing witness under the unchanged destination bound.

## Evidence map and disposition

- `../publication-05/process-receipt.json`: original exit, process deadline and receiving.
- `../publication-05/result.json`: exact source identities, deadline failures, complete boundary, all owner receipts and zero residuals.
- `publication-05-summary.json`: streamed event totals, timelines, physical receiving and waits; produced only after the original receipt existed.
- `publication-05-intervals.json`: interval counters and elapsed coordination observations.
- `publication-05-inspection/copied-sqlite-manifest.json`, `active-native-snapshot.json`, `active-native-control-rows.json`, `catalog-stage-state.json`, `journal-validation-jobs.json`, and `original-hashes-after-inspection.json`: exact retained fresh-journal boundary and original preservation.

No further product edit or full-workload rerun follows this failure. The integration response must retain the failed live verdict, the completed receiving result, and the distinct algorithmic lower-bound scope. Final focused controls and the four explicitly requested composed P/D/M arms are separate evidence; their passes cannot replace the missing full-publication, next-generation and recovery gate.
