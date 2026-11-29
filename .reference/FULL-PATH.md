# Bounded complete-path correctness and counts

This companion witness uses the maintained `publish_shared_history` producer and
exactly one `measure_published_history` verification pass. It exercises actual
producer → in-process HTTP TestClient → SQLite → encrypted in-memory store →
final catalog projection → full ciphertext/history verification → original owner
receiving. It is a correctness and actual work-count observation, not a latency
or production-memory qualification.

The base is `3597c8a11162cfd8b737b5d8817333ec114b8fa7`. Each observation records its
intended worktree imports, source hashes before/after, locked-source identity and
observer hash. Core, API, provenance and qualification fixture modules must come
from the selected worktree; the locked shared Python 3.12.3 environment provides
unchanged dependencies. Candidate source identity is the applied working tree,
not the unchanged HEAD alone.

## Conditions and exact verification scope

- F1/F2 have one/two members, each with 65,536 payload bytes. Every member attaches
  the shared root, which documents every member's primary. There are no retained
  supplemental journals or imported histories in this full-path witness.
- Fresh fixture IDs and histories are generated for each run. Geometry matches;
  exact history bytes and archive roots do not. The separate controlled growth
  witness supplies fixed-source comparisons and history/import counterexamples.
- Logging and progress reporting are OFF, producer cache is OFF, appends are one
  member at a time, and the maintained finalization poll interval is 50 ms.
- The maintained test-only scrypt factor is **1**, observed as `n=2,r=8,p=1`.
  This preserves actual encryption/authentication while excluding any inference
  about normal-security latency, protected-object creation cost or budget fit.
- The owned publication helper asserts a finalized receipt, exact final catalog
  members/payload identities, custody receipts, exact archive root and active
  provenance generation. The probe also checks that active generation and its
  snapshot count still match the finalized fixture.
- Before verification, original payload files and upload scratch are absent.
  The producer's already-closed prepared-primary directory is explicitly removed.
- Exactly one fresh Native reader verifies the committed root, every stored
  ciphertext object/part and authenticated plaintext length, all exact history
  bindings, every physical journal, the shared documentary closure, and every
  member's complete bound-and-required and retained history. Required journal and
  entry identity sets and logical history bytes are checked by the maintained
  verifier. This does not run an independent installed recovery command.
- A fresh Native reader does not clear OS caches or every crypto/runtime cache.
  Store reads are actual reads of the fixture's encrypted in-memory bytes.

## Counter interpretation

`terminal` is the actual `_validate_staged_canonical_journal_set` invocation.
`publication` includes every other publication stage, including final catalog
work. `verification` is the single owned full-output pass. Method counters wrap
real `MemberHistoryClosure._reference_anchor` and `summary_at` calls; byte counters
wrap their actual provider iterators and `_iter_upload_journal_chunks` separately.

These layers overlap and must never be added. Bytes are counted only when yielded;
the observer neither forces exhaustion nor supplies synthetic reads. The raw
`fully_consumed_calls` field means the iterator reached StopIteration at that
wrapper, not a protocol receipt or an independent freshness verdict. Physical
stored read counts are a further, separate observer layer.

This scope can show that a narrow terminal lookup removed terminal source rereads.
It cannot establish whole-path linearity. Generic catalog/recovery closure reads,
summary validation, physical ciphertext, complete per-member history semantics,
required catalog commitments and original receiving remain visible obligations.

## Receiving correction and failed first observation

The first baseline F1 (`evidence/full-path/baseline-f1.json`) passed final catalog and full
ciphertext/history verification, but the service's close returned with one
completed physical outcome still retained and no live worker. Its verdict remains
**unsuccessful / receiving incomplete**, and its workspace is retained. No F2 ran
in that attempt. The exact original observer is preserved as
[initial observer](experiments/full_path_probe_initial_unreceived.py).

`PhysicalExecutionOwner.close()` intentionally joins workers without discarding
outcomes. The maintained fixture can observe a finalized receipt before the last
coordinator receiving turn. The corrected observer calls the existing
`tests.support.finalization.drive_finalization_turn(limit=1)` exactly once after
`producer.finish`, before fixture-controlled scratch removal. It does not assert
that the upload row still exists at that point. The helper joins actual workers
and routes outcomes through `process_due_archive_uploads`; the observer never
removes slots or substitutes a thread join for semantic receiving.

The corrected baseline F1 passed all checks with zero slots and no finalizer
contexts. Its added helper call was a no-op: that fresh observation already had
zero slots before the call. This is evidence of received completion, not evidence
that the additional turn changed that particular execution. Its exact observer is
preserved as [baseline received observer v1](experiments/full_path_probe_received_v1.py). Baseline F2 also loaded that v1
observer and had no slots at the added boundary. During its import startup, the
working observer file was edited to add local receiving IDs, so its recorded
on-disk observer hash names the newer file, not its already-loaded v1 code. This
is an observer provenance defect; product/fixture source hashes remained stable,
and the actual verification/count/receiving fields are retained without rewriting
the observation. The archived v1 is the executing observer for both corrected
baseline observations. Candidate observations use a frozen script copy, check its
hash before/after, and additionally record local slot/owner/future/identity IDs and
actual collected completions at the explicit receiving boundary. Those IDs are
diagnostics, not authority tokens. No extra full-path repetition was run merely to
obtain richer receiving IDs.

Successful observations require the original API/transport/container closes to
return without errors, all observed physical owners closed, zero remaining
physical slots/workers, no retained finalizer contexts at the explicit boundary,
actual child exit received, and then removal of that observation's workspace.
The raw results include all of these fields. Absence of a row or a worker alone
is never treated as a successful receipt.

## Observations

All four corrected baseline/candidate observations passed. Raw JSON and logs are
under `evidence/full-path/received/`; `comparison.json` extracts the fields below. There was
one corrected baseline and one candidate run per geometry. No F4 or normal-KDF
timing comparison was attempted.

### Actual terminal work

The terminal transaction ran once in every observation. The foreign-reference
method still ran once/twice for F1/F2; its candidate source callback used the
current transaction's corpus index without reopening raw provider bytes.

| Geometry | Upload-journal iterator calls, base → candidate | Upload-journal bytes, base → candidate | Foreign-reference provider calls/bytes, base → candidate | Summary provider calls/bytes, both |
| --- | ---: | ---: | ---: | ---: |
| F1 | 6 → 5 | 51,523 → 40,193 | 1 / 11,330 → 0 / 0 | 3 / 24,909 |
| F2 | 10 → 8 | 100,788 → 78,128 | 2 / 22,660 → 0 / 0 | 5 / 48,689 |

The remaining candidate terminal bytes are exactly its complete raw journal
passes plus unchanged summary provider reads: 15,284 + 24,909 for F1 and
29,439 + 48,689 for F2. This arithmetic describes disjoint byte-yield categories
inside this iterator, not an additive timing decomposition.

### Work outside the terminal transaction

Every value below was identical between baseline and candidate. These are actual
provider reads; reference and summary rows are subsets of their owning layers.

| Observed read layer | F1 calls / bytes | F2 calls / bytes |
| --- | ---: | ---: |
| Other publication upload-journal reads | 15 / 144,412 | 36 / 366,934 |
| Other publication foreign-reference reads | 1 / 11,330 | 4 / 45,320 |
| Other publication summary reads | 13 / 121,752 | 30 / 298,954 |
| Full verification foreign-reference reads | 3 / 33,990 | 10 / 113,300 |
| Full verification summary reads | 12 / 93,965 | 31 / 286,401 |
| Full verification stored-ciphertext reads | 46 / 144,435 | 64 / 269,003 |

The narrow terminal saving therefore leaves the generic publication/catalog and
reader paths visible. This experiment does not claim that complete-path growth
has become linear or that the remaining repeated reads are all removable.

### Complete output and original receiving

Both versions passed the same maintained per-run exact assertions. Fresh IDs and
roots differ; the following output geometry and counts agree.

| Verified quantity | F1, both versions | F2, both versions |
| --- | ---: | ---: |
| Payload bytes | 65,536 | 131,072 |
| Cataloged ciphertext objects | 17 | 24 |
| Whole-object / multipart-part checks | 16 / 1 | 22 / 2 |
| Actual publication scrypt calls, `n=2,r=8,p=1` | 17 | 24 |
| Physical journals / entries | 2 / 3 | 3 / 5 |
| Physical journal bytes | 15,284 | 29,439 |
| Active final catalog snapshots | 3 | 5 |
| Per-extent journal occurrences | 2 | 6 |
| Per-extent logical journal bytes | 15,284 | 55,468 |

The object and derivation counts are observations in this shared-history fixture,
not a new per-object creation trace or a replacement for the earlier ordinary-F1
fifteen-context account. Both bound-and-required and complete-retained extents
were verified for every member.

In candidate F2, the extra maintained receiving turn actually received a pending
`ArchiveFinalizerRegistry` result. The recorded original slot and returned
completion have the same owner, identity, future and physical key. The helper
then left zero physical slots and zero finalizer contexts. The other three
successful observations already had zero slots at that extra boundary; their
additional helper calls were no-ops. In every successful observation, three
original API objects, one transport and one container closed without errors;
all physical owners were closed, no physical slots/workers or temporary directory
children remained, child exit was received, and its workspace was removed.

Candidate imports came from the intended worktree (370 relevant loaded modules),
all four production hashes matched `growth-production-manifest.json` before and
after both observations, and the frozen observer SHA-256 was
`ddf6de3d02ded0c9a2855b5426a8a9668e6e5182858fbdccd1311869a9282d5a`.
Baseline imports came from the clean pinned worktree (369 relevant modules).
The baseline F2 observer-hash erratum above is retained explicitly.

Wall times remain in the raw files as diagnostics. Reduced KDF, SQLite,
in-process HTTP, the encrypted in-memory store, intrusive observation, fresh
history IDs and concurrent host activity preclude a normal-security throughput
comparison or a budget claim. The useful result is preservation of complete
output/receiving with the targeted terminal source rereads absent and unchanged
work outside that boundary.
