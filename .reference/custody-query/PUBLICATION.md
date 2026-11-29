Evidence paths in this report refer to `publication/` inside [evidence.tar.xz](evidence.tar.xz). The source report is retained there unchanged.

# Real processing/completion publication: corrected bounded observation

**The requested complete publication/verification/receiving gate remains open.** Exactly one corrected observation, `corrected-01`, ran against unchanged Riverhog `3df618a29aa85fdee07a7825dca88e7ca126429e`. The launcher enforced the original 360-second process cutoff and received the original child exit `-15` at **360.066612 seconds**. The destination had two completed append calls and was inside its third append. It had no published destination record/root, no complete set of six original early receipts, no completion journal, no fresh archive verification, and no final original-outcome/resource receiving receipt.

There was no second attempt. Previous failed attempt 05 remains failed and unchanged: all **89** published attempt-05 files were compared byte-for-byte with reference `53187cec7f09516263a0ceb22043c51c39bce245` and match. See `prior-attempt05-preservation.json`.

## What changed in the observer

The previous observer instantiated `TestClient(create_app(...))` without entering its context, so it did not start the maintained application's lifespan/reapers. It advanced service work through the test adapter's manual worker calls and joined custody helpers. The corrected observer entered the real application lifespan, disabled the adapter's manual workers, and used the maintained archive/retrieval/cache coordinator. It retained the current 30-second archive sweep, 100-ms receive polling, wakeups, budgets, worker limits, fixture quota, security-work setting and dependencies. No product file changed.

This was a specific driver correction justified by the maintained application and test adapter source. It was not a retry in search of a green result. The frozen plan and observer were reviewed before launch; two pure syntax/import/transform preflights did not construct an application or perform publication. The exact first preflight observer is retained separately so its receipt is not misattributed to the final observer.

Source anchors at the pinned commit:

- `riverhog/src/riverhog_api/app.py`: `_process_archive_maintenance`, `_run_archive_upload_reaper`, and application lifespan.
- `tests/unit/test_operation_lifecycle_api.py`: `_LocalApi`, `_api`, and the normal positive fixture quota setup.
- `tests/support/finalization.py`: the former manual/joined helper behavior.
- `packages/riverhog-client/src/riverhog_client/producer.py`: the original producer finish/polling boundary.
- `packages/riverhog-client/src/riverhog_client/processing/writer.py`: completion sealing before producer finish.
- `riverhog/src/riverhog_core/services/physical_execution.py`: exact original owner/key/future collection and result receipt.

The observer captured each physical slot's original key, identity, owner, worker and future in memory, and instrumented collection/result reads through the maintained objects. It also tracked actual return of original `asyncio.to_thread` functions; cancellation of an awaiting lifespan task was not treated as their return. These complete ledgers were to be exported in the child's final result. **The hard process cutoff arrived before that export/finally path, so those ledgers were not received.** A process-exit receipt does not substitute for them.

## Unchanged operation and cutoffs

The operation used the same two 76-byte PCM WAV source files as attempt 05. Each input was actually retrieved through the claimed capability and transformed into an exact media copy, a truthful 256-byte XMP description and a deterministic 542-byte stored ZIP. Six actual outputs total 1,748 bytes. The in-run transform assertions returned for both groups, and a subsequent read-only comparison found all six retained actual output files byte-equal to the frozen expected output bank.

The two input dispositions and all six exact output-to-input edges were sealed. The destination's actual writer construction and first two appends returned. The maintained completion relationship hook was present in the frozen observer but was **not reached**. Neither the four completion relationships nor the completion preimage submission can be claimed as executed in this run.

The process clock began before child spawn and covered imports/setup, source publication, claimed input retrieval, transforms, destination publication, verification and all original receiving. It was not reset. Source and destination retained their 240-second clocks at the original pre-construction points. The destination clock would have included completion sealing, finalization, fresh archive verification and cleanup. Its start at process approximately 268.191 seconds left about 91.809 seconds under the already-running 360-second whole-operation cutoff.

| Durable phase event | Whole-process seconds | Meaning |
|---|---:|---|
| Application lifespan running | 9.171 | Maintained reapers started |
| Source publication start | 9.536 | Original source 240-second clock begins |
| Both original source early receipts captured | 80.366 | Two raw receipt strings and exact primary journals saved |
| Source producer finish returns | 237.554 | Source finalization call returned |
| Source publication-originals-received assertion | 237.812 | At this phase, no retained physical slots/live workers or listed logical contexts |
| Source row/root/generation confirmed | 237.902 | Published rows and exact raw receipt equality checked in run |
| Source publication completes | 237.905 | Approximately 228.369 seconds from original source start |
| Actual transforms both returned | 238.374 | Both groups matched exact frozen expected bytes |
| Claimed input retrieval returns | 238.395 | Its context returned before destination work |
| Six-output disposition seal returns | 268.191 | Sealed claim disposition identity exists |
| Destination publication begins | 268.191 | Original destination 240-second clock begins before writer construction |
| Destination append 1 returns | 314.506 | First append call completed |
| Destination append 2 returns | 352.023 | Second append call completed |
| Destination append 3 enters | 352.023 | No corresponding return before stop |
| Original child exit received | 360.067 | `-15`, timed out; gate failed |

The source phase met its own 240-second bound. The destination was interrupted before its complete boundary; an elapsed interval shorter than 240 seconds is not a successful destination completion. No latency or throughput improvement is inferred from this observation.

## What the evidence proves

`run.log`, `launch.json` and `process-receipt.json` are the original run's durable evidence. There is no child `result.json`, no final physical result ledger, and no final maintenance-return/resource receipt. The runtime was deliberately retained following failure. The exact encrypted in-memory archive store died with the original process; the remaining SQLite rows cannot establish a fresh archive read or recreate the same original futures.

After original child exit, `postmortem.py` performed only read-only SQL/WAL queries and file identity comparisons. Its output is expressly outside the charged run and is not a new publication attempt, a substitute original owner, a receiving result or an archive recovery claim. The database main/WAL bytes were unchanged by these reads.

The read-only snapshot confirms:

- Source collection `1` is published with two members, 152 bytes, root `d5f29a3551507e9d4a2148a7467e542140a6ea5410bec661729b593c0a81cdb3`, and artifact-set identity `675f520d723216a54ad84243e53bfe06ea671e035a331f30eb89afe3d5ca70ab`. Its complete catalog generation is `74cc5a66d71088d050b8ca1b559e7dfae52639af235ab452453646a42f24df64`, dataset `c550a1b58e5b71dce467ccf5226b313d61ea34769f931a44da12181a934a36e4`.
- Both saved original source early receipt JSON strings are byte-equal to the source's actual published artifact receipt rows. The in-run check occurred before its row/root confirmation event; the postmortem independently compared the same persisted strings.
- Destination upload `2` remains `open` / `uploading`, with two payload-sealed artifacts totaling 618 bytes, zero safe-release artifacts, and zero staged custody receipts. Its completion journal/receipt and final authority are null; closure/history validation are false. There is no destination `CollectionRecord`, published member row, root or complete catalog generation.
- The actual claim remains active with fence `1`, two claimed artifacts totaling 152 bytes and no output collection settlement. The capability row has the intended `read-inputs`, `read-provenance`, `write-output` scope. The disposition set is sealed with two input dispositions and six output edges/artifacts.
- Normal quota enforcement remained active with the same isolated 1-MiB positive fixture allowance. The post-exit key accounting row shows 514 bytes accounted and no remaining key reservations. This is a fixture observation, not a product quota change.

**Receipt authority remains separated.** Current v1 archive contracts do not carry the original sealed provider-receipt JSON transcript. Exact source early-receipt preservation here is a comparison with the published artifact row. Independently verifying receipt-bound primary/payload identities from fresh archived data was a later gate and was never reached. No complete source or destination early receipt transcript is claimed as recovered from an archive.

## Gate verdict and handoff

| Required complete witness | Corrected-01 result |
|---|---|
| Same tiny actual copy/XMP/ZIP operation | Both transforms executed; six actual bytes match expected bank |
| Exact current claim, capability and dispositions | Observed; six-output disposition set sealed |
| All six original destination early receipts preserved | Not reached; post-exit staging has zero custody receipts |
| Valid completion preimages and maintained relationships submitted | Not reached |
| Published destination `CollectionRecord` / exact root | Absent |
| Fresh archive-only provenance and payload verification | Not reached |
| Every original physical outcome and resource receipt received | Not established; final in-memory ledgers lost at enforced cutoff |
| Complete destination within 240 seconds and whole process within 360 seconds | Failed whole-operation gate; no complete destination boundary |
| Original child termination outcome received | Yes, exit `-15` at 360.066612 seconds |
| Product source, observer and input identities unchanged | Yes, independently compared after exit |

The Proffer handoff must retain this negative gate alongside attempt 05. It must not use the sealed dispositions, source root, two append returns, empty quota reservations, or original process exit as evidence of complete destination publication or original cleanup. This single run is insufficient to diagnose which maintained scheduling/validation phase dominates the incomplete operation; no performance cause is assigned from wall time alone.

The observer also has a concrete evidentiary limitation: a terminal cutoff can prevent its final in-memory ledger export. Any later specifically authorized observer work should make original submission/collection/result/maintenance receipts durable as they occur and define how failure receiving fits the same complete-operation cutoff before starting a new run. That observation design issue does not justify an extra run, larger cap, different source, production work-factor reduction, or retroactive success here.

## Exact identities

- Riverhog source head: `3df618a29aa85fdee07a7825dca88e7ca126429e`; tree: `c26eb97a280f91b93a2713ba23262c4ecc5cb998`.
- Final frozen observer: 72,199 bytes; SHA-256 `7054a44a8859df43d7c4c1616a0caafb25a5f04674db080404c0ae44770de550`.
- Frozen plan: 8,911 bytes; SHA-256 `fb6b39bd69de6afcad0458a96e0a3147e700765a4d932065359bd12132cc237c`.
- Preserved failed attempt-05 observer: SHA-256 `5a3055caeb48bbfc7f7d37570c2344794bc3851592abb364b126e5974a970a73`.
- `postmortem-identities.json` confirms tracked source, observer and fixed input bank unchanged; `source-after-external.json` is explicitly an external comparison, not a child-close receipt.

Published research evidence excludes runtime databases, configuration/token files and bytecode. The runtime remains locally intact for read-only inspection; it is not promoted into reusable original execution ownership.
