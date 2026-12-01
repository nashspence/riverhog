# Final composed P/D/M observations

All four requested arms passed on clean commit `27f097d63efadd84125e2dd55c9271778561f214`, tree `103827ec295f1edbb3bae8287890e4f60141e62a`. Each arm ran once, serially, with the exact maintained `qualification_numeric_policy()` and its own unchanged 360-second original-process boundary. Every wrapper received exit 0 without timing out. Full tracked source inventories matched before and after every arm, and the shared product tree remained clean after the final receipt.

## Measured work and receiving

| P | D | M | Unique/appended/captured bytes | Direct facts | Direct edges | Native exact JSON bytes | Rank work items | Old rank writes | Deferred rank results | Native read parallelism | Native originals received |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 2 | 2 | 59,324 | 261 | 62 | 59,294 | 9 | 0 | 0 | 1 | 11 / 11 |
| 3 | 2 | 2 | 73,543 | 327 | 78 | 73,505 | 13 | 0 | 0 | 1 | 14 / 14 |
| 2 | 4 | 2 | 62,186 | 279 | 66 | 62,152 | 9 | 0 | 0 | 1 | 13 / 13 |
| 2 | 2 | 4 | 84,572 | 375 | 90 | 84,530 | 9 | 0 | 0 | 1 | 15 / 15 |

`P` counts explicit increasing-prefix selector members, `D` is documentary history depth, and `M` counts sibling members after the selectors. Every arm returned zero old-prefix Native JSON bytes. The unique source byte count equals both append and capture bytes exactly. Core epoch JSON and topology JSON counts each equal the Native JSON column. Sequence-framing octets account for the difference between total source bytes and exact JSON bytes; framing-window reads are reported separately in each result.

Rank work, old rank writes and deferred results are observations of the existing rank `_compute` plans, not a new commit authority. All four ordinary fixtures assert zero rewrites of previously ranked, nonpending vertices and zero deferred rank results. Measured read parallelism covers simultaneous maintained Native `read_exact` originals; it does not assert that every other operation in the runtime was serial.

Each arm used exactly one source preparation stream, received that stream and every preparation, and removed its transfer directory. Every original Native construction and dependent storage lifetime was received. The catalog had zero checked-out connections. Native connection, cursor, blob, operation, closing and unreturned counters were zero. There were no receiving errors. Repeat import added no work; both a revoked source and a replaced immutable scope were rejected by fresh guards.

## Original process receipts

| Arm | Original exit | Watchdog timeout | Wrapper elapsed seconds | Observer elapsed seconds | Source unchanged |
| --- | ---: | --- | ---: | ---: | --- |
| 2-2-2 | 0 | No | 53.792975 | 46.876102 | Yes |
| 3-2-2 | 0 | No | 84.598306 | 77.100764 | Yes |
| 2-4-2 | 0 | No | 65.688837 | 57.885089 | Yes |
| 2-2-4 | 0 | No | 83.235489 | 73.806846 | Yes |

The wrapper includes imports, initialization and final process receiving that lie outside the observer's inner elapsed interval. Both use their existing 360-second boundary. Elapsed measurements are advisory; independent focused checks elsewhere in the workspace may have overlapped. They are not CPU measurements or a cross-run speed claim.

Relative to the baseline, the extra selector adds 14,219 source bytes, 66 facts, 16 edges and four rank work items. Two extra documentary levels add 2,862 bytes, 18 facts and four edges without additional rank work. Two extra siblings add 25,248 bytes, 114 facts and 28 edges without additional rank work. These are finite counter differences for the specified ordinary shapes, not a universal complexity bound.

## Scope and remaining verdict

These arms cover authenticated fixture source preparation and ordinary retained transfer into a real destination's Native journal create/append/seal path. They do not execute source publication, destination required completion, a next processing generation or archive recovery. They cannot substitute for the failed full publication 05 gate, which still has only three of six destination append returns and exceeds its shared destination deadline. Publication 05 also did not invoke the separately studied Native fallback family; neither result proves impossibility of preserved-history semantics.

The four per-arm frozen observers are in `composed-final-observers/`. All four have SHA-256 `c6091198c79a4c44f0099bfcc97073d48fe33c6010eb420945e40b409e34380a`; the manifest records each path. Each `composed-final-P-D-M/` directory retains its fixture source inputs, runtime, exact command, source inventories and result. Each `composed-final-command-P-D-M/` directory retains the frozen original-command runner/helper, launch record, process start, log, full source inventories and received original result. `composed-final-summary.json` joins the counters and receipts without reopening any runtime database; `publication/summarize_composed_final.py` is its source.

All four owned original processes have returned and been received. No product files were edited for these observations. This arm is free for final packaging; no further test, profile or full-workload rerun is running or proposed.
