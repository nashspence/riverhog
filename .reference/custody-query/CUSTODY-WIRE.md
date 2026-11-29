Evidence paths in this readable copy refer to `custody/` inside [evidence.tar.xz](evidence.tar.xz). The original report is retained there unchanged; local report links use the names exposed in this reference.

# Proposed protected custody wire and archive schemas

**PROPOSED FOR REVIEW; NOT IMPLEMENTED OR REGISTERED.** This fixes the review
surface missing from a receipt-only proposal. The research program exercises the
map and witness algorithms, not this complete product schema or archive migration.
All objects below reject missing and unknown fields. JSON uses the current
canonical JSON owner. SHA values are 64 lowercase hexadecimal characters. `N` is
the current canonical nonnegative decimal string with no total semantic cap;
`P` is `N` greater than zero. `Seq63` retains the current positive collection-ID
domain below 2^63. `Seq256` is the existing 64-hex-digit archive ordinal encoding.
Paths obey the existing canonical NFC relative-path contract, never a URL.

## ArtifactCustodyReceiptV2

Every row is required. Null is accepted only where explicitly stated. The
canonical decoded receipt is the complete original byte payload saved by the
server and producer. All retained v1 names keep their current scalar domains.

| Field | Exact proposed type/value | Required validation |
| --- | --- | --- |
| `format` | `"riverhog-artifact-custody-receipt/v2"` | Reject another version in this reader |
| `collection_id` | `Seq63` | Exact producer session collection |
| `archive_generation` | SHA | Exact incarnation pinned by the session and durable producer control |
| `artifact_id` | Current artifact ID | Exact member identity |
| `bytes` | `N` | Exact member bytes |
| `sha256` | SHA | Exact member payload SHA |
| `primary` | Current `CollectionArtifactProvenanceBindingDocument` | Exact artifact and journal anchor/delivery association; unchanged Native validity |
| `completion_requirement_sha256` | SHA or null | Exact current requirement, including absence |
| `early_inputs` | Current `RecordSetRef` or null | Exact accepted early-import authority; null means no declared import set, distinct from a declared empty set |
| `selection_policy` | `"riverhog-early-custody-selection/v1"` | Own exact primary + all verified typed early imports and required documentary dependencies; both existing import extents retain their meanings |
| `selection_sha256` | SHA | Defined exact preimage below |
| `provenance_object_algorithm` | `"riverhog-sha256-sparse-path-map/v1"` | Exact map hash rules in CUSTODY.md |
| `provenance_object_count` | `P` | Count of unique exact selected physical-object paths |
| `provenance_object_set_sha256` | SHA | Map root including the exact count |
| `witness_root` | `WitnessRootRefV1` | Root's logical node hash/count recomputes the preceding map commitment |
| `archive_object_count` | `P` | Existing unchanged selected payload-volume count |
| `archive_object_set_sha256` | SHA | Existing unchanged flat ordered payload-volume receipt commitment |
| `receipt_sha256` | SHA | Current canonical JSON SHA over all the preceding fields, excluding this field |

The exact product selector preimage is the canonical JSON object with exactly
`artifact_id`, `bytes`, `sha256`, `primary`, `completion_requirement_sha256`,
`early_inputs` and `selection_policy`, copied from the receipt. Define:

`selection_sha256 = SHA256(UTF8("riverhog-custody-selection/v1") || 0x00 || canonical_json(preimage))`.

The outer receipt separately binds collection and generation. Matching the
selection digest only binds a declaration; the verifier must authenticate and
execute that declaration to establish the expected complete object set. The
research runner additionally measures finalized-history selections under its
research-only domain; those are not alternative early receipt wire variants.

`early_inputs` uses the unchanged `RecordSetRef` fields `format`, `schema_id`,
`record_count`, `records_sha256`, with the current member-history import schema
ID. Verify its exact complete pages, terminal and records; validate every source
proof and input State and retain each declared bound/retained extent. A current
destination final history is not substituted for this early selector.

## WitnessRootRefV1 and WitnessNodeV1

`WitnessRootRefV1` has exactly these required fields:

| Field | Type/value |
| --- | --- |
| `format` | `"riverhog-custody-witness-root-ref/v1"` |
| `node_sha256` | SHA of the logical depth-zero map node |
| `object_id` | `"custody-witness-node-" + node_sha256` |
| `relative_path` | `"custody/nodes/" + node_sha256 + ".json.age"` |
| `plaintext_bytes` | `P` |
| `plaintext_sha256` | SHA of the canonical witness-node plaintext |
| `stored_bytes` | `P` |
| `stored_sha256` | SHA of the original sealed witness-root ciphertext |

A proposed witness-node storage-format literal is
`"riverhog-custody-witness-node/v1"`; its plaintext has exactly the following
discriminated field sets. These node plaintext fields are the tested research
representation. Format selection belongs to the archive-format root and object
storage assertion, so no untested extra `format` field is silently inserted into
the tested canonical node bytes.

| `kind` | Other exact required fields |
| --- | --- |
| `"leaf"` | `depth: "256"`, `key: canonical path`, `value: exact current five-field provenance custody item`, `sealed_receipt_json: exact original UTF-8 JSON string` |
| `"branch"` | `depth: N in [0,255]`, `left: SHA`, `left_count: P`, `right: SHA`, `right_count: P` |
| `"span"` | `depth: N in [0,255]`, `bits: nonempty string of 0/1, length at most 256-depth`, `child: SHA`, `count: P` |

All child logical hashes resolve through the deterministic object ID/path rule.
A leaf key must hash to the complete path it occupies. Branch children are both
nonempty, at exactly depth+1. A span must be maximal: its child is a branch or
leaf, never another span. Its encoded bits determine every empty sibling.
Counts and child hashes must recompute the committed logical node. Empty nodes
have no objects. A receipt always has at least its primary provenance and cannot
use an empty root. Duplicate paths with differing values, repeated child reuse at
another depth/path, cycles, unknown fields, noncanonical numbers or JSON, an
original-receipt SHA mismatch, wrong ciphertext identity and wrong plaintext
identity are rejected. Encrypted-object authentication alone does not replace
these checks. Saving the exact original sealed-receipt string does not claim an
independent observer witnessed its historical provider call.

Use current bounded archive structural-object reads (4 MiB per witness object).
The supported storage-adapter receipt contract already bounds revisions at 2000
characters and object paths at 4096; verify before reserving the schema that all
current supported sealed receipt representations fit the existing bound. There
is no new collection/node-count cap. If an existing supported receipt cannot fit,
the review must specify bounded chunking without dropping its original octets;
silently rejecting formerly valid receipt metadata is not authorized.

The witness's own provider receipt is not inserted into its leaf set. The outer
receipt commits the sealed root reference; canonical child logical hashes commit
all child witness contents. Existing immutable write control retains every child
seal before returning the outer receipt. There is no self-hash cycle.

## Final archive authority: ManifestV2 + complete directory

Propose `collection-archive-manifest/v2`: preserve every v1 field, type and meaning,
change only the `format` literal, and add required `custody` with exactly:

| Field | Type/value |
| --- | --- |
| `format` | `"riverhog-archive-custody-directory/v1"` |
| `archive_generation` | SHA, equal to the enclosing manifest generation |
| `artifact_set_sha256` | SHA, equal to the enclosing artifact-set commitment |
| `entries` | Current `RecordSetRef`, `schema_id="riverhog-artifact-custody-directory-entry/v1"` |

`entries.record_count` must equal the final published artifact count. There is
exactly one record for every artifact in the authenticated final artifact set,
no missing or additional key. Records retain the existing canonical strictly
increasing UTF-8 key order; each key equals its artifact ID. A record's value is
exactly `{artifact_id, status, receipt_json_base64}` with these alternatives:

| `status` | `receipt_json_base64` | Meaning |
| --- | --- | --- |
| `"accepted-v2"` | Canonical unpadded base64 of the exact original complete accepted v2 receipt bytes | Member, payload, primary, generation and directory key match the final authenticated artifact/provenance binding; verify all referenced witness data |
| `"not-issued"` | null | No early v2 custody acknowledgement was issued for this member; no early-release claim is made |

Before root publication, the existing upload owner compares this directory with
the original accepted-receipt records: it must not replace an accepted receipt
with `not-issued` or a reconstructed receipt. A verifier given an original early
receipt requires that exact byte payload in the matching accepted directory entry.
The archive root alone cannot prove that no different receipt was historically
sent outside its authenticated record. That historical observation is outside
the cryptographic completeness claim.

Pages use the current `RecordPage` schema unchanged: exactly `format`, `authority`,
`ordinal`, `records`, `terminal`. The authority is the root's exact `entries` ref;
ordinal is the current canonical nonnegative decimal `N`. Nonterminal pages have 1–128
records within the current 1 MiB record/4 MiB page bounds. The single mandatory
terminal page has the next consecutive ordinal, empty records and `terminal=true`.
No page or record follows it. The verifier recomputes the existing domain-separated
ordered record-set commitment, complete record count, record order, page sequence
and exact authority; then compares against the root ref. A truncated listing or
an unauthenticated page-location index cannot establish completeness.

Directory page object IDs are `custody-directory-page-` + records_sha256 + `-` +
the existing fixed-width hex ordinal. Paths are `custody/sets/` + records_sha256 +
`/` + that ordinal + `.json.age`. The proposed storage format is
`"riverhog-custody-directory-page/v1"`. These deterministic paths make every
page, including the terminal, discoverable from the authenticated root; readers
must not rely on a server database inventory. The directory is sealed after all
referenced witness data and before the final root. It is auxiliary metadata,
excluded from payload/artifact identities, selected provenance objects, and its
own receipt commitments. Existing provenance root/volume formats need not change
if their selected-object semantics remain exact; root manifest, storage registry,
terminal/copy/recovery lifecycle and protected release tests still require review.

V1 archive roots and receipts retain their existing versioned authority and
recovery route. This v2 schema does not invent missing v1 witness bytes, permit an
old receipt to acknowledge a new generation, or resolve re-encryption/copy policy.
Those migration/copy obligations and the inherited-private-incidence growth gate
remain blockers to any implementation approval.
