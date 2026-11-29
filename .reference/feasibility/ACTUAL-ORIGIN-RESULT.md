# Three actual archives: documentary imports accepted

**The single corrected discriminator succeeded on frozen 52d10ef9.** One real
leaf archive was imported into a real middle archive; that middle history was
then imported by both members of one final archive. Every member first obtained
its original own-primary custody receipt. Explicit final history imports were
then bound through the existing HTTP API without causal_input_states or a
processing completion requirement. All four original early receipts remained
byte-for-byte unchanged after final publication.

This establishes the disputed actual-origin acceptance condition. It is not a
matrix-growth trial, an independent baseline-policy oracle, a latency result or
a proof of a universal output-sensitive algorithm. The source-level matrix
construction and its necessary qualifications are in `REDUCTION-AUDIT.md`.

## Frozen source and observation

Candidate: `52d10ef9bc62f51500fdf4cf43a5828667e1e824`, tree
`eeb62670c872d6a94762a1e4cbc5b220344d9a91`. All 2,587 tracked file identities
are identical before and after; repository status remained clean.

Frozen observer: `actual-origin-02/frozen-observer.py`, 36,151 bytes,
SHA-256 `dfbba5ae8446bdacee1ad66a4df73c3f36e72784ac65864ad4423dea1112f292`.
The observer hash is unchanged during the observation. Exact source manifests,
proofs, raw journals, payload inputs, source structural banks and their before/
after reuse identities are retained. Fresh final bindings and exact catalog
membership/assertion identities are in the per-archive JSON receipts.

The unchanged test environment is CPython 3.12.3, SQLite, TestClient HTTP and the
maintained encrypted in-memory archive store. Its existing scrypt work factor
is 1 (`n=2,r=8,p=1`); no production KDF or limit is changed. The one process has
the same 360-second envelope, and each publication has at most 240 seconds.
It returned in 128.4 seconds with exit 0 and no timeout. Time is diagnostic only.

## Actual publication and required public output

| Quantity | Leaf collection | Middle collection | Final collection |
| --- | ---: | ---: | ---: |
| Own payload members | 1 | 1 | 2 |
| Physical canonical journals | 1 | 2 | 4 |
| Physical journal bytes | 11,309 | 22,618 | 45,236 |
| Selected exact snapshots per member, either extent | 1 | 2 | 3,3 |
| Catalog snapshot rows | 1 | 2 | 4 |
| Recorded-history memberships | 14 | 28 | 84 |
| Member memberships | 6 | 6 | 12 |
| Collection memberships | 4 | 4 | 8 |
| Input-history memberships | 0 | 0 | 0 |
| All memberships | 24 | 38 | 104 |
| Encrypted archive objects | 15 | 23 | 38 |
| Plaintext archive bytes, all objects | 19,145 | 37,323 | 71,241 |
| Stored archive bytes, all objects | 21,679 | 41,305 | 77,938 |

Every own primary has the same constant 14 original assertions and 11,309 journal
bytes in this run. Usage/derivation assertions are absent. Each final member
selects its own primary, the middle primary and the leaf primary; it does not
gain the other final member's primary. Both bound-and-required-history and
complete-retained-history are independently resolved and compared exactly.
There are no optional retained roots in this family, so the two results agree.

The four journals have seven physical copies across the three archives. The
table therefore charges actual source-archive construction, not only the four
globally distinct journal identities in the final archive.

## Actual source-root proofs and transfer occurrences

The leaf and middle source proofs came from
`ApiClient.get_collection_artifact_history_binding_proof` against their exact
published root identities. A fresh PublishedCanonicalProvenance instance was
used before each proof call. Each proof is 2,397 bytes and contains an 881-byte
actual archive-root preimage, 520-byte actual provenance-root preimage, one exact
member binding and zero siblings. The proof's root bytes were compared exactly
with the fresh authenticated archive-root read; synthetic root construction is
not used.

Proof construction was observed rather than declared constant work. Each
source proof API request performs two actual metadata scans, one actual binding
inclusion construction and two yielded binding rows totaling 556 octets at the
observed layer. Leaf/middle metadata descriptor yields are 8/10 rows and 5,012/
6,442 octets; these nested layers overlap. The real proof request therefore has
nonzero receiving and source scan work despite its constant proof size here.

| Explicit staging operation | Occurrences | Sent bytes | Distinct identities |
| --- | ---: | ---: | ---: |
| Leaf history+proof into middle | 5 structures | 4,778 | 5 |
| Leaf journal into middle | 1 journal | 11,309 | 1 |
| Middle complete history+proof into final | 11 structures | 10,930 | 11 |
| Middle complete journal bank into final | 2 journals | 22,618 | 2 |
| Own final descriptors/pages for 2 members | 10 structures | 7,510 | 8 |

The final source bank was staged once before binding either final member. The
same exact immutable import record was then added to both final descriptors.
The final own import pages are shared: 10 sent occurrences represent 8 distinct
objects. These transfer counters are separate from physical archive totals,
source reader replay, proof verification and canonical catalog output.

Source export used the existing prepared archive reader and generic Native
MemberHistoryClosure once per source. It yielded 4 leaf structural objects
(2,381 bytes) and 10 middle structural objects (8,533 bytes), before adding the
respective newly obtained source proof. This does not claim that repeated calls
to the current processing transfer helper are free.

## Independent custody reads and original receiving

Producer input files, the closed prepared-primary directories and upload rows
were removed before each source's fresh encrypted-custody verification. The
maintained `verify_stored_publication` checks every stored object: 72 whole-object
checks and 4 ordered multipart checks across the three archives. Fresh prepared
readers then authenticate all journal/binding bytes and both complete extents.
The observers do not give those readers a raw-input callback.

After every finalized receipt the existing
`tests.support.finalization.drive_finalization_turn(...,limit=1)` receives the
original work before source reuse. All three original upload primary owners
report their corpus connection, corpus construction, memo construction and
workspace namespace received. 303 actual physical completion receipts match
the captured original future/owner/identity/key tuples. Final close returns
cover 5 original API clients, 1 transport and 1 container, leaving 0 physical slots
and 0 live workers. The parent receives the actual child exit before removing
its runtime directory.

No source-origin archive is assumed from a typed proof alone: physical
publication, fresh encrypted source reading and the root-bound proof call all
occur in this same observation. No final policy oracle or arbitrary matrix
instance is claimed.

## Retained failed setup

`actual-origin-01/` remains a separate unsuccessful attempt. Its leaf archive,
real source proof and both extents succeeded. The middle's first payload then
collided because the MemoryArchiveStore fixture returned its default fixed
`archives/memory/new-copy` path again. This was before middle history imports.
The original resources were received, the source and observer remained
unchanged, and the child returned exit 1 without timeout.

The sole correction for attempt 02 selects distinct valid values of the
fixture's already-existing `new_archive_prefix` setting before each collection.
`MemoryArchiveStore.new_collection_archive_storage_prefix` returns this setting;
existing multi-collection tests use the same configuration mechanism. All
immutable object identity checks, authentication, formats and limits remain
active. No third attempt or further geometry was run. Runtime databases and
configuration from the failure are excluded from the curated evidence inventory.

## Evidence entry points

* `actual-origin-02/result.json`: full counters, source/input/observer identity
  results, original owner receipts and overall success.
* `actual-origin-02/leaf.json`, `middle.json`, `final.json`: exact roots, final
  bindings, unchanged early receipts, complete extents and public memberships.
* `actual-origin-02/inputs/`: exact payloads, journals, actual source proof and
  structural banks. Both origin banks are frozen before reuse and unchanged
  afterward. Final descriptor commitments are in the final bindings and were
  verified through the fresh reader; final descriptor raw bytes were not
  separately exported by this observer.
* `actual-origin-02/source-before.json`, `source-after.json`, `launch.json`,
  `process-receipt.json`, `run.log` and `frozen-observer.py`: provenance and
  actual subprocess receipt.
* `actual-origin-01/`: preserved failure, partial leaf evidence and exact older
  frozen observer, listed in the curated manifest with runtime files excluded.
