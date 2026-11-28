# Complete operation and integration proposal

This is a source-shaped research answer to [the complete-core assignment](https://github.com/nashspence/riverhog/issues/991#issuecomment-7239382326), at Riverhog `60612eded1e0e4e5188c28a84697435eb969fad0`. It is deliberately reviewable rather than a proposed production alternate executor.

## Executable boundary

The publisher receives an explicitly selected, SHA-256-bound input inventory, original payload files, complete selected canonical provenance and one local operator-held passphrase. It creates a disposable bounded-cache index, validates collection/member/history semantics, streams the exact selected bytes directly into standard age encryption, receives all readers and index cleanup, synchronizes the sealed ciphertext, publishes a non-replacing final name, and synchronizes its directory before returning success. No plaintext archive spool is created. Disposable SQLite indexes do contain plaintext provenance and derived semantic state in the operator's scratch space; normal completion removes them, with no secure-erasure claim. This scratch confidentiality boundary requires review alongside the proposed format.

The independent reader accepts the archive and key alone; optional ciphertext and artifact-set digests can additionally bind a known selection. It does not import the publisher, server or client or consume their databases. It authenticates the entire encryption stream and exact container terminal, writes only staged intended recovery output, checks every payload/history binding and the complete corpus, synchronizes files/directories, and publishes the verified output through Linux no-replace rename plus parent synchronization. The measured readers received both optional digests; archive+key-only recovery has a separate guarded fresh-process regression.

The experiment begins with existing original payloads and already authored canonical source history. Native source observation/authoring, ingress, HTTP, application grants and provider coordination are **not** included in its measured direct-core boundary. Real current constructors generated the frozen histories; their 2.49–40.05 s setup observations include old-layout fixture scaffolding and are retained separately. They are neither free production work nor empirical minimum costs. A complete production route must budget its actual producer work.

## Intent retained on the exercised shapes

| Outcome | Retained minimum | What fails if removed |
| --- | --- | --- |
| Exact selected members | Fixed inventory, canonical artifact-set and member-binding commitments, source byte hashes, file-change fences | Different or incomplete source bytes can be reported as preserved |
| Recorded history | Original RFC 7464/JCS journal bytes, exact predecessor/prefix anchors, typed graph semantics, selected roots/imports and source proofs | History can be lost, rewritten, misbound or attributed to a wrong source State |
| Shared/imported histories | Unique stored journal/structure objects; exact documentary cross-references; complete-retained-history source closure | Shared evidence or an imported predecessor can disappear while payload hashes still match |
| Collection information | Authenticated current-copy description/tag data in a proposed collection document | Recovery loses the information preserved with this copy; broader metadata limits below remain |
| Confidentiality and integrity | Existing age v1 scrypt18 implementation, fresh per-stream salts/file keys, complete final-tag authentication | Providers can see plaintext or incomplete/tampered data can be accepted |
| Immutable truthful success | File and directory synchronization, exclusive final publication, original resource receiving | A prior publication can be replaced or an unconfirmed outcome can be called durable success |
| Failure without upload resume | Before publication, abort the whole attempt and restart from original inputs; after possible namespace effect, report publication uncertainty and retain it | Interrupted partial work can masquerade as continuation or a published archive can be deleted |

Recorded documentary checkpoint entries are archive data and are verified. Operational upload checkpoints are absent. The three exact boolean controls are present; TRUE is explicitly unsupported in this all-off candidate rather than secretly doing work. Their implementation remains downstream.

## Representation and cryptographic decision

The proposal packs logical payloads, bindings, raw canonical journals, source proofs, structural pages and collection information into one framed encrypted stream. Each bounded canonical header identifies one object's name, kind, byte count, digest and semantic identity. A final encrypted terminal commits the complete ordered header inventory and object-byte count. The age final tag must also be received. Names, duplicates, sizes, missing required history, trailing data and invalid terminals fail before recovered output becomes public.

The byte framing is new; the cryptography is the existing pinned age implementation. Standard age uses a distinct random file key per encrypted file and supports authenticated streaming. Its [specification](https://c2sp.org/age@v1.1.0) and [age 1.3.1 batchpass guidance](https://github.com/FiloSottile/age/blob/v1.3.1/cmd/age-plugin-batchpass/plugin-batchpass.go) support investigating expensive passphrase derivation separately from bulk data encryption. This experiment uses the actual current default log-N 18; it does not lower security parameters or invent a key hierarchy.

Packing uses one KDF per publication and per fresh independent reader without counting encrypted-object multiplicity as target K. A real primitive spy observed one writer derivation and one cache-cleared same-process reader derivation in a KDF1 correctness test. Production-security observations use fresh reader processes, so a process-global cache cannot hide their required derivation; runtime cardinality is reported as source-derived.

Review consequences are material: one stream changes selective retrieval, repair/corruption granularity, independently mutable metadata, provider object geometry and old-reader interoperability. It is not a drop-in canonical archive. A segmented design with a separately protected native identity may be worth reviewing, but it was not implemented or authorized here. Every segment cannot simply earn another target K allowance. No empirical parallel speedup or cryptographic equivalence approval is asserted.

## Work and dependencies

Let O be the actual stored logical object count, F the original journal-frame count, A_f the effective assertion population after frame f, R the required reference population, and B the actual bytes read. These describe work; they do not enlarge the formula's fixed V/E/P/M.

| Owning operation | Work/state dimension | Dependency and disposition |
| --- | --- | --- |
| `Dataset.load_inventory` | One bounded header per object; indexed insertions, B-tree cost O(O log O); fixed SQLite cache | Required exact local input selection; no source discovery or full in-memory inventory |
| Direct journal reducer | Parse/hash original bytes; typed graph evaluation proportional to **sum(A_f)** with indexed semantic/DAG work | Exact per-frame semantics are required; complete repeated graph evaluation is demonstrated avoidable-design work, not a valid general growth bound |
| Current corpus/closure owners | Unique documentary identity/foreign/fork checks; repeated authenticated prefix/source reads; recursive reachability per import edge | Guarantees remain required. The repeated-read and import-graph composition still need a source-owned bound/correction |
| Binding and member commitments | Two ordered binding passes and one ordered member pass; Merkle frontier O(log N), SQLite indices and bounded parser atoms | Required complete selection and source inclusion proof |
| Writer's stream | One additional read of every selected payload/metadata object, hash + age encryption + write | One 64 KiB crypto buffer; source and parser buffers are bounded. No plaintext upload spool |
| KDF | One real scrypt18 derivation per fresh operation | Significant fixed CPU/memory cost; 256 MiB nominal scrypt working set is separate from stream buffers |
| Publication | One sealed-file fsync, one exclusive link, one staging unlink, one directory fsync | Serialized custody boundary; errors after a possible link are explicitly uncertain, with final data preserved |
| Independent recovery | One ciphertext pass; one output file per object, exact validation rereads, file/directory sync and no-replace publication | Separate full operation; no producer state; output synchronization cost belongs inside this boundary |
| Cleanup/receiving | Close actual source/index/cipher readers before success; receive original command process | Required completion, distinct from optional upload continuation |

The prototype has one synchronous application worker. The host exposed nine CPUs, but capacity admission and per-thread CPU/lock/queue profiling were not established. Parent elapsed time is not evidence of spare capacity. There are no candidate-created worker queues, polling loops, network waits or overlapped measured arms. The critical path is startup/admission → semantic validation → KDF → encrypted source stream → durable publication; reader crypto/extraction precedes complete semantic checks and final output publication. Phase times are sequential child intervals; parent process duration includes them and must not be added again.

For F16, validation performed 21 journal validations / 38 frame passes / 489 effective-row checks, 59 history reads totaling 627,976 bytes, and 440 structural reads totaling 314,337 bytes. Those rereads are real work despite the smaller unique logical metadata count. The counters measure application object opens and returned bytes, excluding SQLite traffic, inventory reads and runtime imports; they are not physical/block-I/O measurements. Stream overhead and verification passes do not increase target M.

Measured peak process RSS in the corrected ext4 series was 326,596 KiB (about 318.94 MiB). That is an observation, not a proof of arbitrary-input memory conformance. SQLite caches, bounded journal/parser atoms and a bounded snapshot cache limit core working state; arbitrary-input and import-graph memory qualification remains incomplete. The fixture generator and test oracle are intentionally small research tooling, outside that property.

## Decisions still required for a coherent production core

1. **Validate each history incrementally without upload continuation.** After reproducing frozen-F1 correctness, use the 136-versus-16 counterexample to review the complete validation design. Preserve every original frame/prefix and all retraction, foreign-reference and cycle semantics; do not batch away real history. Review one disposable semantic projection with affected-row/reverse-edge work, including corpus and import closure, then establish a composed growth witness.
2. **Select a complete archive/metadata representation.** Packing feasibility is supported, but the current single bounded description/tag atom does not represent absent-description versus unset distinctly, unbounded total tag extent, or independent metadata updates. These are explicit unsupported semantics requiring representation/segmentation work; do not reinterpret them as optional logging or silently impose a total cap.
3. **Close the actual producer and authorization boundary.** Integrate real source observation/authoring, input custody, live key validity/revocation/generation and operation-scoped grants. The local inventory and a key are not substitutes for those checks. Keep a single coherent direct core beneath the real entry path; no parallel production executor is proposed.
4. **Review the complete canonical operation and fixed limit under all.** Decide explicitly whether publication and independent recovery are separate budget operations; both and their sequential sum are reported. Reconcile current shared profile/runner/case authority and test the real integrated source on admitted Actions. The exploratory formula remains a research model, not a dynamically normalized runtime gate.

No change to archival intent has been demonstrated necessary. The evidence supports removing continuation machinery and investigating packed encrypted authority, while rejecting a claim that this candidate meets the full intended-core contract or starting performance target. Eleven of eighteen ext4 publication observations missed; every F16 publication missed. The target remains useful research guidance, and these uncontrolled samples do not justify fitting larger coefficients to accidental work. Optional ON work, RC work and 1,000+ campaigns remain downstream of the governing decision.
