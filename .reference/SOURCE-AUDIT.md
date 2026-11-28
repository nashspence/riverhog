# Minimal archive core: source audit

Audited Riverhog source: `60612eded1e0e4e5188c28a84697435eb969fad0`. This is a necessity and integration-risk account, not acceptance of a new format. The governing [#1006 decision](https://github.com/nashspence/riverhog/issues/1006#issuecomment-7239378185) explicitly permits researching changes to representation and internal mechanisms while preserving archival intent; it requires review before adoption.

## Outcomes and minimum mechanisms

| Required outcome | Minimum mechanism in a direct-core experiment | What current machinery is not thereby required |
| --- | --- | --- |
| Exact payloads, immutable published collection, truthful custody completion | Bind member identity, byte count and SHA-256 to the complete authority; stream those exact bytes; authenticate every stored byte; publish exclusively only after durable sealing and required resource completion | Catalog rows, retained upload sessions, journal replay and polling are not themselves archive authority |
| Recorded provenance preserved across transfers | Preserve exact canonical journal octets and selected prefix anchors; preserve selected roots, imported histories, source binding proofs and required documentary dependencies; reject mismatches | A second normalized graph representation need not be durable archive authority |
| Archive independently recoverable after server, database and original sources disappear | Reader consumes only copied archive and separately retained key material; validates complete payload/history coverage, exact fixity and collection information; never depends on publisher state | Server/client application imports, catalog query services and upload continuation do not belong in the recovery dependency closure |
| Intended security/authorization | Keep plaintext and recovery secrets away from archive providers; authenticated encryption and current exact operation permissions; no wrong-root or wrong-member substitution | One KDF per small encrypted metadata object is not stated as an archival outcome |
| Bounded work without a hidden collection-size limit | Bounded streaming buffers, bounded metadata records and disk-backed indexes/worklists; explicit resource exhaustion failure; complete authenticated terminal marker | Retaining all member/history records in a Python dictionary is not justified by having a small fixture |
| Prior publications survive failed unpublished work | Exclusive publication with no replacement, immutable data, durable file and directory synchronization; failure after a possible commit has an ambiguous outcome rather than permission to erase it | Upload resume/recovery and checkpoint persistence are optional under the new decision |
| Description and tags remain recoverable with archive copy | Preserve selected-copy description/tag content and versions, distinguish absent versus explicitly unset, bind them to the immutable collection identity | An isolated copy cannot establish global latest metadata, and metadata updates must not rewrite archived payload identity |

These outcomes come from [README](https://github.com/nashspence/riverhog/blob/60612eded1e0e4e5188c28a84697435eb969fad0/README.md) and [AGENTS](https://github.com/nashspence/riverhog/blob/60612eded1e0e4e5188c28a84697435eb969fad0/AGENTS.md). The current concrete format has separate encrypted roots/volumes, bounded provenance binding pages, segmented journals and immutable member-history descriptors. Changing that packaging is reviewable; silently omitting the content or verification is not.

## Actual provenance is more than opaque graph rows

The [formal invariant index](https://github.com/nashspence/riverhog/blob/60612eded1e0e4e5188c28a84697435eb969fad0/packages/riverhog-provenance-contracts/formal/invariants.json) is explicitly a selected, non-exhaustive index. It records exact journal framing/predecessors/prefix anchors, separate assertion and referent identities, immutable assertions including retired claims, typed local and pinned foreign references, no invented source identity, documentary conflicts retained as findings, and cycle rejection across journals. Unknown exact profiles remain explicitly unverified; they must not become silently validated by interpreting familiar-looking keys.

[MemberHistoryDocument/MemberHistoryImport](https://github.com/nashspence/riverhog/blob/60612eded1e0e4e5188c28a84697435eb969fad0/packages/riverhog-archive-contracts/src/riverhog_archive_contracts/member_history.py) tie exact artifact fixity to one primary delivery association and selected roots/imports. Imports name exact source archive root, artifact-set identity, artifact, history, binding proof, history extent and external input State. Equal payload hashes do not establish equal State or history identity.

[SourceMemberHistoryBindingProof](https://github.com/nashspence/riverhog/blob/60612eded1e0e4e5188c28a84697435eb969fad0/packages/riverhog-archive-contracts/src/riverhog_archive_contracts/source_binding_proof.py) checks exact root preimages, source archive/provenance authority coherence and member inclusion. [MemberHistoryClosure](https://github.com/nashspence/riverhog/blob/60612eded1e0e4e5188c28a84697435eb969fad0/packages/riverhog-provenance/src/riverhog_provenance/history.py) checks source-primary State equality, requested extent, complete dependencies and import cycles. A fixture should include both a late shared journal and an inherited complete-retained-history import, then delete the source archive before independent recovery.

## Reusable real fixture and validator entrypoints

[`tests/support/qualification/recovery_archive.py`](https://github.com/nashspence/riverhog/blob/60612eded1e0e4e5188c28a84697435eb969fad0/tests/support/qualification/recovery_archive.py) provides `write_archive(members=..., hints=..., late_shared_history=True, inherited_history=..., inherited_extent="complete-retained-history", journal_segment_bytes=...)`. It uses `BoundedSourceObserver`, `build_member_journal`, `MemberHistoryBuilder`, actual member bindings and source Merkle proofs. It returns raw `journals`, `history_objects`, `history_bindings`, `archive_root`, `provenance_root` and `members`. For custom IDs supply `hints={id: None}`. Its `_encrypt` intentionally uses KDF1: useful to prepare inputs, not production-security latency evidence. Fixture creation is input preparation and must be accounted separately if excluded from a candidate operation.

The [current independent reader](https://github.com/nashspence/riverhog/blob/60612eded1e0e4e5188c28a84697435eb969fad0/some-implementations/riverhog/recovery/src/a_riverhog_recovery_tool/recovery.py) shows the semantic composition:

1. Validate all selected canonical journals with `validate_journal_chunks`, add each to a disk-backed `CanonicalCorpusValidator`, then call `corpus.validate()`.
2. Construct `MemberHistoryClosure(MemberHistoryStore(read_structure), read_journal, member_role=COLLECTION_MEMBER_ROLE)` and resolve every root binding at `RETAINED_HISTORY_EXTENT`.
3. Check each member's exact ID/count/hash against its history binding and `selected_delivery_occurrence`, using the selected primary anchor. Preserve exact raw journals, structural objects and selected-copy metadata.
4. Publish output only after complete validation and durable completion.

Do not use `validate_journal_set_chunks` as a bounded-memory substitute: it retains a dictionary of all summaries and additional identity maps. `CanonicalCorpusValidator` is disk-backed. Public source helper reuse is compatible with an independent reader; depending on publisher-created caches or publisher result claims is not.

## Residual work hidden by straightforward validator reuse

- [`validate_journal_chunks`](https://github.com/nashspence/riverhog/blob/60612eded1e0e4e5188c28a84697435eb969fad0/packages/riverhog-provenance/src/riverhog_provenance/journal.py) invokes `JournalValidationSession` and advances it until complete. Calling this from a new transport does not demonstrate absence of current session/checkpoint machinery.
- `MemberHistoryClosure.summary_at()` consumes and hashes the complete authenticated prefix even on a summary-cache hit. `_reference_anchor()` consumes the complete source journal on each foreign-reference lookup. Thus repeated bytes can depend on reference multiplicity as well as unique journal bytes.
- `_visit_history()` runs a recursive reachability query after each accepted import edge. This is not evidence of a general `O(V+E)` cycle-check implementation. Unique input counts alone cannot normalize away actual repeated traversal.
- `CanonicalCorpusValidator` still owns indispensable documentary identity, exact foreign/fork evidence, resolved comparisons and cross-journal acyclicity. Eliminating its SQL/retention mechanism requires an equivalent validation design and adversarial witnesses.

Instrument production primitive invocations and bytes, with semantic phase time separated from packaging/crypto/sync. A transport-only improvement can be real and useful while still missing the all-off whole-core objective. The handoff should state this directly if the evidence shows it.

## Security and storage decisions to surface explicitly

**Key hierarchy / packaging:** Standard age streaming encryption already provides a per-file random key and chunk authentication. Combining many logical records into one age stream can amortize deliberate passphrase derivation without inventing cryptography. The current [`riverhog_age`](https://github.com/nashspence/riverhog/blob/60612eded1e0e4e5188c28a84697435eb969fad0/packages/riverhog-age/src/riverhog_age/resumable_age.py) defaults to scrypt log-N 18 and authenticates the final chunk. Its stream must be consumed through authenticated EOF before success. A single container changes selective-recovery granularity, corruption blast radius, update layout and old-reader interoperability; these are review consequences, not free equivalence. Segmentation adds real KDF work if every segment is separately passphrase protected; do not redefine target K to mean resulting segment count.

**Authorization:** [`app_keys.py`](https://github.com/nashspence/riverhog/blob/60612eded1e0e4e5188c28a84697435eb969fad0/riverhog/src/riverhog_core/services/app_keys.py) states a retained fence is neither credential nor permission. Exact key validity, generation, expiry/revocation and operation scope remain checks; [_payload_write_guard](https://github.com/nashspence/riverhog/blob/60612eded1e0e4e5188c28a84697435eb969fad0/riverhog/src/riverhog_core/services/collection_uploads.py) also binds original creator/tag set/claim/custody state. A local key-holding direct-core experiment may assume the operator is authorized, but it must identify the missing application authorization integration rather than claim parity.

**Durability:** The [recovery publication owner](https://github.com/nashspence/riverhog/blob/60612eded1e0e4e5188c28a84697435eb969fad0/some-implementations/riverhog/recovery/src/a_riverhog_recovery_tool/_publication.py) syncs the directory tree, uses exclusive no-replace rename and then syncs the parent. Ordinary `os.rename`/`os.replace` is not a substitute for preserving existing publications under races. An `fsync` call succeeding is a concrete local-filesystem observation, not an independent claim about remote-provider durability or power-loss behavior. After namespace publication but before confirmed directory synchronization, do not report durable success or delete possibly published authority.

**Reader output:** Validate archive entry names and types, duplicates, declared lengths and full terminal coverage. Do not allow archive-controlled paths, symlinks or traversal to write outside the selected output. Plaintext recovery output is intentional; archive provider and upload staging plaintext exposure are different boundaries.

## Small evidence with highest value

- F1/F2/F4 payload geometry with independent member, byte and history variations; retain actual P/M/V/E definitions fixed from the logical fixture, not candidate-generated wrappers.
- Shared late evidence and inherited complete history; remove original source and upload scratch before starting a fresh reader.
- Corrupt/truncate/remove a required record or terminal; wrong key; wrong imported State/proof; missing shared journal; forbidden/duplicate output path; no complete result.
- Fail before sealing, before publication and after possible publication; preserve earlier successful archive. Observe actual file/worker completion and cleanup.
- Prove disabled optional producers never run, including their state/preparation/queues/completion. Three booleans whose true values reject as unsupported are acceptable only as an explicitly all-off prototype interface, not completed optional features.
- Report exact source, phase timing, CPU/RSS/I/O, actual KDF invocations, record and byte counts, environment/storage conditions and observer costs. Keep a direct-core feasibility result separate from canonical Actions qualification and from approved product-security equivalence.

This source-account section records inspection evidence. Actual candidate execution results and limitations are in [EVIDENCE.md](EVIDENCE.md) and [VALIDATION.md](VALIDATION.md).
