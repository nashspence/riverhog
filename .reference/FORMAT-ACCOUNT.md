# Protected objects, dependencies and residual cost

Inspected source: **`3597c8a11162cfd8b737b5d8817333ec114b8fa7`**, the PR #1011 head explicitly selected by [the assignment](https://github.com/nashspence/riverhog/issues/991#issuecomment-7248134301). This account is source inspection and interpretation of existing measurements; it ran no timing experiment and changes no format or KDF.

## The fifteen creation calls

The [intrusive F1 account](https://github.com/nashspence/riverhog/issues/991#issuecomment-7248072294) records owning contexts, not object paths. This is the **source-derived ordinary-F1 mapping consistent with those counts**, not a newly observed per-object trace.

The new [shared-history F1/F2 diagnostics](FULL-PATH.md) use different geometry and verify 17/24 cataloged ciphertext objects with 17/24 publication-time scrypt calls at test factor 1. Those derivation counts are separately observed; they are not relabeled as this earlier fifteen-creation normal-security trace or used to infer its object identities.

| Observed context | New encryptions | Required content and dependency | Growth dimension |
| --- | ---: | --- | --- |
| Provenance structures | 4 | Root-set data page, root-set terminal, empty import-set terminal, member-history descriptor: exact member/primary selection and finite set completion. | Unique descriptors, root/import pages and source proofs; shared content may deduplicate. |
| Provenance volumes | 3 | Binding payload plus binding-volume metadata and journal-volume metadata. The early journal ciphertext is received/associated, not newly encrypted in this stage. | Binding pages and journal segment volumes. |
| Provenance authority | 2 | Corpus terminal then `provenance/root.json.age`, committing complete ordered corpus, binding tree and delivery context. | One terminal/root pair; their commitments cover variable history work. |
| Payload-volume metadata | 2 | Payload-volume metadata and archive-volume terminal at `metadata/volume-<sequence>.json.age`. | Metadata per payload volume, plus a terminal. |
| Artifact custody | 1 | Early retained journal segment proving selected history custody. **Not an encrypted custody receipt:** that receipt finalizer only applies a bounded DB acknowledgement. | Selected journal ranges/segments; reuse requires exact received identities. |
| Initial tags | 1 | `tags/head.json.age`, including the empty initial set. | Head plus nodes for a nonempty tag tree. |
| Archive authority | 1 | `manifest.json.age`, binding artifact-set identity and received payload/provenance commitments. | One root per collection. |
| Payload path | 1 | Protected payload volume; the grouped trace does not distinguish raw from packed geometry. | Volume count and payload bytes. |
| **Total** | **15** | Normal configured scrypt factor 18. | Physical creations, not fifteen independent key roots. |

The exact four ordinary structural objects are emitted by [`_stage_member_histories`](https://github.com/nashspence/riverhog/blob/3597c8a11162cfd8b737b5d8817333ec114b8fa7/riverhog/src/riverhog_core/services/collection_uploads.py). [Provenance publication](https://github.com/nashspence/riverhog/blob/3597c8a11162cfd8b737b5d8817333ec114b8fa7/riverhog/src/riverhog_core/archive_provenance.py) owns object formats/paths; [volume finalization](https://github.com/nashspence/riverhog/blob/3597c8a11162cfd8b737b5d8817333ec114b8fa7/riverhog/src/riverhog_core/services/archive_provenance_volume_finalizer.py) separates physical payloads, metadata and original associations. [Provenance authority](https://github.com/nashspence/riverhog/blob/3597c8a11162cfd8b737b5d8817333ec114b8fa7/riverhog/src/riverhog_core/services/archive_provenance_authority_checkpoint.py) requires complete committed volume progress before terminal/root publication.

[Artifact custody](https://github.com/nashspence/riverhog/blob/3597c8a11162cfd8b737b5d8817333ec114b8fa7/riverhog/src/riverhog_core/services/archive_artifact_custody.py) delegates physical dependencies to journal/structure owners; its [receipt finalizer](https://github.com/nashspence/riverhog/blob/3597c8a11162cfd8b737b5d8817333ec114b8fa7/riverhog/src/riverhog_core/services/archive_artifact_custody_receipt.py) does no encryption. [Archive root/volume publication](https://github.com/nashspence/riverhog/blob/3597c8a11162cfd8b737b5d8817333ec114b8fa7/riverhog/src/riverhog_core/archive_root.py) and [collection metadata publication](https://github.com/nashspence/riverhog/blob/3597c8a11162cfd8b737b5d8817333ec114b8fa7/riverhog/src/riverhog_core/archive_collection_metadata.py) own the other protected formats.

The **plaintext recovery descriptor** is a separate real publication after the encrypted root receipt. It binds key-selection information to exact root ciphertext; it is not a sixteenth scrypt call. An absent description requires no description encryption; present description data retain separate preserved semantics. See the [recovery descriptor owner](https://github.com/nashspence/riverhog/blob/3597c8a11162cfd8b737b5d8817333ec114b8fa7/riverhog/src/riverhog_core/archive_recovery_descriptor.py).

## Necessary ordering and receiving

The [fixed finalization plan](https://github.com/nashspence/riverhog/blob/3597c8a11162cfd8b737b5d8817333ec114b8fa7/riverhog/src/riverhog_core/services/collection_uploads.py) receives original Native/immutable work, stages member histories, validates closure, writes structures, derives artifact identity, seals payload and provenance volumes, publishes provenance terminal/root, then manifest/recovery descriptor, required custody, initial metadata and final catalog projection. Early custody may publish selected segments sooner; it is real custody even when its retained state naturally supports resuming.

The [pipeline](https://github.com/nashspence/riverhog/blob/3597c8a11162cfd8b737b5d8817333ec114b8fa7/riverhog/src/riverhog_core/services/archive_finalization_pipeline.py) returns one progressing semantic step per retained turn. Stage counts alone do not show which fresh-authority or original-receiving checks can disappear. Source/ciphertext/operation identity must remain owned until original execution and required receipt/transaction acknowledgements settle. A stage boolean is not global quiescence.

[`ArchiveRootSource.capture`](https://github.com/nashspence/riverhog/blob/3597c8a11162cfd8b737b5d8817333ec114b8fa7/riverhog/src/riverhog_core/services/archive_authority_checkpoint.py) requires received payload terminal and provenance root. [Initial metadata](https://github.com/nashspence/riverhog/blob/3597c8a11162cfd8b737b5d8817333ec114b8fa7/riverhog/src/riverhog_core/services/archive_initial_metadata_basis.py) binds the received immutable root/recovery basis. Deferring those obligations or service receiving outside completion would change the operation being evaluated.

## Residual work and alternatives

The existing raw candidate F1/F2 completion observations are **61.900/114.639 s**, including required receiving. They contain actual source observation, CLI/HTTP/PostgreSQL, normal encryption and filesystem publication. One observation per setting, changing history and uncontrolled host/cache conditions do not establish a slope or causal saving. [Comparison evidence](https://github.com/nashspence/riverhog/issues/991#issuecomment-7247916896)

Priority after a concrete composed-growth witness: examine the **existing seal-owner boundary** (289 calls / 17.359 s inclusive; completed-preparation restoration 5.119 s inside it), then finalization selection/receiving granularity (73 turns / 19.015 s inclusive). Preserve unit-level currentness, bounded control work and original ownership. The five later disposable validations cost about 2.629 s in selected advance intervals; removing them alone cannot explain most completion cost. Counts do not justify a cached prepared boolean, arbitrary larger loop or new executor. [Caller account](https://github.com/nashspence/riverhog/issues/991#issuecomment-7248072294)

Retain the **15 new-object derivations** and observed 7.391 s scrypt intervals in residual accounting. They are creation work, not optional resume maintenance. Neither those intervals nor SQL/maintenance/parent/cross-thread intervals may be added into a latency decomposition or declared a timing floor. The logical K remains the reviewed independently protected key-root count, normally one; physical objects/retries do not enlarge K, V, E or M. The measured creation work makes target applicability a real review question, but does not authorize a changed format, lower KDF, inflated gate or claim of impossibility.

No ready-work backlog or p4 speedup follows from parent waits or small launch delays. Larger worker counts, a replacement executor, packed representation, lower KDF and deleting only the unused caller stamp are rejected as the present answer. Completion still includes normal encryption, complete metadata/history, fresh authority and original receiving; acceptable complete-path performance remains unqualified.

## Publication constraints

Current [Proffer contract](https://github.com/nashspence/proffer/blob/2ce5e15c3191fcdc2be70213c0170f57c852a883/schema/proffer.schema.json) is still at **2ce5e15c3191fcdc2be70213c0170f57c852a883**, verified from GitHub. [#903](https://github.com/nashspence/riverhog/issues/903) permits the explicitly requested PR head as base: `refs/pull/1011/head` at 3597c8a. A new `reference/external/991-faithful-core-growth` branch preserves prior reference history.

For patch-only delivery under `.reference/`, Proffer `source.work_state` should be `patches`, with the exact tested applied source/tree stated separately; direct product edits use `edited`. Keep the current HANDOFF short and record actual validation/limits, producer/requester distinction and a focused first step. Publication JSON belongs in the issue after exact SHA/tree verification; no consumer disposition, PR, native Development linkage or closure is implied. Reconstructed commits must preserve tree/base exactly, record local IDs separately and use `tree-identity`. This handoff does not hold PR #1011 qualification or confer integration authority.
