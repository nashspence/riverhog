Evidence paths in this readable copy refer to `custody/` inside [evidence.tar.xz](evidence.tar.xz). The original report is retained there unchanged; local report links use the names exposed in this reference.

# Custody commitment: protected review proposal

This research reference proposes a contract decision. It does not authorize a
product edit, format deployment, removal of old readers, narrower history, a new
service or database, or a changed growth allowance. The source is Riverhog
`3df618a29aa85fdee07a7825dca88e7ca126429e`. The executable reference and its finite
Native fixture are research artifacts, not archive publication authority.

## Decision and the existing contract

No same-contract algorithm with the required general ordinary-family bound has
been justified. The current provenance digest is SHA-256 of every exact custody
item in relative-path order, each preceded by its eight-byte big-endian canonical
JSON length. Exact whole-transcript reuse and `hash.copy()` of a genuinely shared
ordered prefix preserve that contract. An insertion or partial-segment replacement
before a common suffix changes the SHA state entering that suffix; this reference
does not have a reusable exact transformation for that arbitrary state. Caching
the objects or their individual hashes does not compute the protected flat digest.
This is an algorithm finding, not a cryptographic impossibility claim.

The proposed review cut is an explicit artifact-custody receipt v2 plus auxiliary
authenticated archive witness metadata. It retains every field of the existing
provenance leaf: `object_id`, `relative_path`, `plaintext_bytes`,
`plaintext_sha256`, and `sealed_receipt_sha256`. The last field remains the SHA of
the exact original sealed-object receipt JSON octets, including original stored
byte/hash identity, revision and completion time. The payload-volume commitment
stays unchanged. Selected provenance/history objects stay unchanged; auxiliary
witness objects do not become selected history and do not commit to themselves.

Current owners: [receipt schema and seal](https://github.com/nashspence/riverhog/blob/3df618a29aa85fdee07a7825dca88e7ca126429e/packages/riverhog-protocol/src/riverhog_protocol/collection_upload_transport.py),
[exact custody selection](https://github.com/nashspence/riverhog/blob/3df618a29aa85fdee07a7825dca88e7ca126429e/riverhog/src/riverhog_core/services/collection_uploads.py),
[path uniqueness](https://github.com/nashspence/riverhog/blob/3df618a29aa85fdee07a7825dca88e7ca126429e/riverhog/src/riverhog_core/provenance_custody_set.py).

## Proposed exact commitment and wire surface

The reference uses SHA-256 with domain `riverhog-provenance-custody-map/v1\0`.
Every invocation is `SHA256(domain || tag || 0x00 || canonical_json(value))`.
Tags and values are:

| Tag | Exact value |
| --- | --- |
| `key` | The exact canonical relative-path JSON string |
| `empty` | `{"depth": decimal_string}` for depths 0 through 256 |
| `leaf` | `{"key": relative_path, "value": full_existing_custody_item}` |
| `branch` | `{"depth": decimal_string, "left": hex_digest, "left_count": decimal_string, "right": hex_digest, "right_count": decimal_string}` |
| `root` | `{"count": decimal_string, "node": hex_digest}` |

Keys follow all 256 bits of the key digest, most-significant bit first. Leaves
are at depth 256. Both-empty branches are represented by the depth-specific empty
hash; other branches use their exact child hashes and counts. Duplicate identical
paths are idempotent in the public set. Different items at one path, a key-hash
collision between different paths, wrong routing, or wrong counts fail closed.
All archive paths retain the current canonical path rules. Numeric counts keep
the existing nonnegative decimal domain; there is no new total-item cap.

Proposed v2 fields retain current collection/member bytes/hash, primary,
completion requirement and payload-volume identity. They add `archive_generation`,
the exact early-import `RecordSetRef`, an explicit selection-policy/domain version,
and a witness-root object reference. `provenance_object_count` remains the exact
unique-object count. `provenance_object_set_sha256` becomes the above map root,
with an explicit algorithm literal distinguishing it from v1. The final receipt
SHA remains a digest of the whole canonical typed payload, excluding itself.
The source-selection digest binds the full current primary, exact early-import
authority, declared extents through that typed set, completion requirement and
policy version. For a finalized-history diagnostic it additionally binds the exact
history binding and requested extent. The research runner's `research-selection`
domain is deliberately not a product domain. [CUSTODY-WIRE.md](CUSTODY-WIRE.md) specifies the
complete proposed product field table, selection domain, archive root carrier,
directory records and terminal rules.

`archive_generation` is preferable to a new nonce: the current owner creates its
32 random bytes and persists them before initializing write control. The existing
public construction/configuration digest is not an incarnation. A v2 session and
the producer's durable prepared control must pin the generation before accepting
any v2 receipt; the full receipt binds it. Private store incarnation, prefix,
principal, epoch and current permission fences remain private owner checks.
Neither a public nonce nor a cache hit replaces them.

## Source-derived selection, not a free bank

The admitted source port must own complete immutable original journals, original
entry anchors, documentary/fork incidence, typed direct roots/imports, verified
source proofs, and exact primary selections. It must expose those facts once with
their current read/authentication fence and retained owner. It must not accept an
expanded per-member Reach table or an unexplained precomputed common-bank/delta
oracle. The current research adapter uses maintained Native verification and
existing history/proof builders; its private helper imports are not a production
integration interface.

The normalizer first counts exact direct nonprimary roots. A common completion
root and a parent's existing basis create a new basis. Exact persistent lineage
proves the old basis is already covered; newly required original entries and
their documentary references advance the basis once. A persistent structural
diff between parent and child bases skips equal subtrees and derives changed
requirements from that actual work. It does not enumerate the old common bank
for each member. Each member retains its own primary/descriptor/typed pages,
source-proof links and imported private ancestry. The current finite reference
handles one parent per history; rejecting broader input is a limitation of this
research program, not a proposed product restriction.

Every semantic historical snapshot remains exact. A separate physical selection
uses the greatest *required authenticated prefix* per journal, matching the current
closure owner. It does not replace historical selections with a latest head.
Ranges are the current exact 8 MiB segments. Extending a nonaligned prefix removes
its shorter final segment and adds the exact longer range(s); it does not merely
append a new leaf. Private reference multiplicities prevent removing a physical
content-addressed path still required by another source requirement. Structure
objects retain their current content identities. Early custody selects the own
primary, exact early input pages and accepted imported closures, excluding a future
completion or the destination's not-yet-authored final history descriptor.

### Bound and the remaining private-overlay gate

For one transfer let C be the distinct admitted common journal/requirement work,
D the distinct private requirements/structure metadata, I the number of private
requirement visits across requested member receipts, B the actual original source
bytes admitted, R the exact range bytes read/hashed, L the distinct original leaf
JSON bytes, U the resulting public-map leaf updates, and A the actual attempts.
The reference charges source admission and direct typed incidence; basis advances
and persistent diff; I private visits; exact-range/index operations; 256-step map
paths and all serialized hash input; original leaf and witness bytes; encrypted
object writes; independent comparison and retry work separately. Its main bound
includes `B + C + D + 256*I + R + 256*U + L + witness_bytes`, plus indexes, provider work
and actual retries. It is not a latency estimate or a claim that every interpreter
instruction was metered.

I is not automatically O(D). The finite two-generation bank has six independent
one-to-one lineages. For that family, or a fixed bounded media/sidecar/bundle fanout
with distinct lineage metadata, summed private ancestry is at most that fixed
fanout times distinct input metadata. Merely having one parent is insufficient:
M siblings may share one d-deep private chain, giving O(d+M) distinct source but
O(M*d) private replay in this reference. The same issue can recur across repeated
generation executions. A further source-owned persistent private-overlay
transition/memo algorithm and an ordinary-family definition remain implementation
gates. No generic fanout, multi-parent union, arbitrary-overlap or cumulative
all-generations linear bound is claimed. No additional growth allowance is proposed.

The exact-range cache keys `(journal, offset, size)`, not just a journal head.
Full segments can be reused; each distinct selected partial prefix can require
up to 8 MiB of reading/hash work. Those bytes remain R even when the source range
overlaps a previous range. Randomized encryption is real work and its bytes/object
count are measured; it is not deterministic receipt equality across reruns.

## Durable witness and independent verification

Current provenance roots, volume metadata and archived history structures do not
carry the exact original sealed receipt JSON. A v1 root alone cannot reconstruct
provider revision/completion time or the original encrypted-object identity. The
new carrier is therefore an archive-format change, not a receipt-only field edit.

The reference archives maximal unary spans, two-child branches and full leaves as
canonical encrypted witness objects through the existing immutable object and age
publication owners. Hash semantics remain the full 256-depth tree. A span stores
depth, bit string, child digest and count; adjacent spans are forbidden. A branch
stores depth and both child hashes/counts. A leaf stores depth, exact path, full
current leaf, and the exact original receipt JSON string. Canonical logical hashes
name nodes; validation rejects another depth/path placement or noncanonical shape.
Sharing may reuse these immutable records. The reference uses one encrypted object
per compressed record, no unmeasured packing optimization or new framework.

All selected provenance objects and required witness objects must have durable
immutable-object receipts before the v2 receipt can be committed or returned. The
existing original source captures the whole v2 receipt, selection and construction
generation. An ambiguous commit acknowledgement retains that exact owner and byte
payload. Retry receives the original committed receipt, or applies it under fresh
current fences; it never reselects or seals a new receipt for acknowledgement.
The client persists the accepted generation/receipt before reclaiming prepared
source. New witness/root-reachable objects participate in existing pending upload,
recovery and garbage-collection ownership; they cannot be orphan-reclaimed while
an accepted early receipt still relies on them.

Final publication must authenticate a complete per-artifact receipt/witness
directory and its terminal/count from the immutable archive root. The directory
contains the original accepted v2 receipts and exact selection preimages and
references the witness objects; it is auxiliary verification metadata, excluded
from selected provenance and from its own commitment. The root, directory, volume
and terminal contracts, recovery reader, copy owner and independent verification
all require protected review. The reference does not implement this final carrier.

Verification has two independent responsibilities. First, authenticated source
roots, original journal bytes, typed import pages/proofs, selected extents and
existing provenance range descriptors determine the complete expected set of
physical objects. The verifier derives exact keys and expected leaf contents,
checks both missing and extra objects, and compares the resulting commitment.
The receipt's own claimed selector or root is not an expected-set oracle. Second,
the verifier traverses serialized witness nodes, checks all domains, canonical
paths/counts and original receipt octets, verifies actual stored ciphertext
identity, decrypts, and checks plaintext bytes/hash against the full leaf. The
finite runner performs the first step with the current Native closure only after
candidate roots are fixed, then performs the second step from newly read encrypted
objects. A fresh-process command repeats byte verification using the separately
received finite Native expected-set result. This is distinct from implemented
independent archive recovery and from proof of historical thread receiving.

Copies require an explicit review decision. A byte-preserving copy can verify the
original ciphertext identity directly. Re-encryption changes that identity and
cannot silently regenerate an original provider receipt. To retain the strict
verification described here, the original ciphertext must remain available as
authenticated auxiliary evidence, with its bytes/storage work charged; a copy
root must separately bind its current ciphertext and recovered logical content.
Any proposal to replace that obligation with a weaker documentary copy assertion
needs separate contract review. An original-generation receipt cannot acknowledge
a new destination's custody. The current reference performs no copy migration.

Existing v1 archives and already accepted v1 early receipts retain their original
authority and byte identities. Missing historical receipt witnesses cannot be
fabricated or retroactively derived from a root. A future hard cut needs explicit
versioned read/recovery and migration policy preserving those old archives;
silent old-reader removal or rewriting old receipt commitments is outside scope.

## Owning review surface

| Owner | Review obligation |
| --- | --- |
| Protocol/client prepared controls | v2 domain/schema, generation pinning, exact input authority, durable accept before reclaim |
| Native/history owners | complete original source port, exact roots/imports/extents/proofs, source lifecycle and numeric domains |
| Collection upload/original receipt source | private incarnation/permission fences, durable witness-before-receipt ordering, original receiving and ambiguous acknowledgement |
| Archive contracts and existing object/volume owners | witness object/directory/root reachability, bounds, ciphertext identity, terminals/counts, copies and pending ownership |
| Recovery and verifier | authenticated completeness plus actual original leaf/cipher/plaintext checks, old-format authority |
| Growth/release contracts | inherited-private incidence gate, 256-depth constants, real bytes/objects/retries, explicit protected review before implementation |

Original acknowledgement owner:
[archive_artifact_custody_receipt.py](https://github.com/nashspence/riverhog/blob/3df618a29aa85fdee07a7825dca88e7ca126429e/riverhog/src/riverhog_core/services/archive_artifact_custody_receipt.py).
Existing immutable publication owner:
[archive_provenance.py](https://github.com/nashspence/riverhog/blob/3df618a29aa85fdee07a7825dca88e7ca126429e/riverhog/src/riverhog_core/archive_provenance.py).
