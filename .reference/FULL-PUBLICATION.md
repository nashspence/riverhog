# Coordinated completed-history publication and original receiving

The exact candidate `52d10ef9bc62f51500fdf4cf43a5828667e1e824`
(tree `eeb62670c872d6a94762a1e4cbc5b220344d9a91`) completed the maintained
destination publication, independent destination-custody verification, exact
baseline-policy comparison of all nine public catalog tables, and original
resource/process receiving. All 12 final owner guards also passed. Runtime
production hashes remained unchanged in both observations.

The successful complete-path receipt is
`full-path/candidate-final-01-f2.json`; the separate baseline process receipt is
`full-path/candidate-final-01-f2-oracle-process.json`. The complete actual and
expected public rows are in `full-path/candidate-final-01-f2-complete-catalog.json`.
The final guard command and results are `FINAL-OWNER-COMMAND.txt` and
`final-owner-01.{json,log,xml}`. No production changes or additional complete
publication runs followed these results.

## Geometry, limits and comparison scope

This is the same minimal F2 geometry used in the prior reference: two destination
members with 65,536 payload bytes each, one shared bound documentary root attached
to both members and documenting both destination primaries, plus one identical
frozen imported history on both members. The maintained
`publish_shared_history` fixture performs real authorized HTTP staging,
finalization, catalog projection, encrypted destination publication and finalized
receipt. The observer only attaches the maintained synthetic import through the
actual staging API and measures real methods and iterators.

The original import bank is unchanged. Its complete corrected source is 7,902
bytes with SHA-256
`9101ea44c5a64159683a31986b269b6a994b74fbff537834917c2bd18025cf5c`;
the historical primary prefix is 6,404 bytes with SHA-256
`7c4543f56acdf4333beef0832d6403403349993c9e0be3de387a4206b7ca3781`.
The later correction retires the selected original delivery association. The
fixture consequently exercises exact historical prefixes and complete retained
history over shared imported bytes. Its originating source-archive proof is the
maintained synthetic proof; only destination archive publication is claimed.

Execution uses pinned CPython 3.12.3 and frozen dependencies, SQLite,
in-process TestClient HTTP and an encrypted in-memory archive store. The maintained
test scrypt work factor is **1** (`n=2,r=8,p=1`). Logging/progress reporting and
producer cache are disabled. The unchanged limits are 240 seconds for publication
and 360 seconds for the observation process; the baseline oracle subprocess has
120 seconds within that complete-run envelope. No deadline was reached or
extended. The final guard process ran concurrently in a separate workspace;
elapsed time is diagnostic and supports no latency claim.

Destination identities, timestamps and ciphertext are freshly generated. Exact
equality is checked within this run against an independent baseline process over
the same recovered bytes. Cross-run archive byte identity is not asserted.

This F2 import is documentary retained history. Its memberships are member,
collection and recorded-history; it does not supply a causal input-history scope
witness. Native import-graph tests likewise establish closure/target-map behavior
unless they explicitly invoke application relevance. Causal application evidence
belongs to the separately identified actual catalog-owner control.

## Complete destination verification

The maintained fixture checks finalized receipt, exact final member payload
identities, custody receipts, committed archive root and active catalog
generation. Producer source files, upload scratch and the closed prepared-primary
directory are absent before verification. The reproducibility input bank remains
outside the observation workspace, but neither the verifier nor the baseline
oracle is given a callback to it.

A fresh `PublishedCanonicalProvenance` reader performs exactly one maintained
`measure_published_history` pass after those removals. This checks the committed
root preimage, every ciphertext object and multipart part, authenticated plaintext
lengths, every physical journal and binding, shared documentary closure and both
complete member extents.

| Verified quantity | Result |
| --- | ---: |
| Payload members / bytes | 2 / 131,072 |
| Encrypted archive objects | 32 |
| Whole-object / part checks | 30 / 2 |
| Physical journals / entries / bytes | 4 / 7 / 37,341 |
| Each complete extent: journal occurrences / logical bytes | 8 / 71,272 |
| Stored-ciphertext reader calls / bytes / distinct objects | 88 / 319,001 / 32 |
| Active exact catalog snapshots | 7 |

Both `bound-and-required-history` and `complete-retained-history` have the exact
extent figures above. The committed archive root is
`19ee094246d163a1a6b6b6ac0b9decd93982aef50f5239420feb004af76fb5ea`.
This is a maintained fresh Native/server archive reader, not an installed
independent recovery command or global cache-clearing experiment.

## Separate pinned-baseline oracle

Native files changed in this candidate, so the old in-process oracle's
129-dependency pin check cannot legitimately run against candidate dependencies.
The new observer therefore exports exact journals, structural objects and final
bindings through a fresh authenticated destination reader, then launches a
separate process rooted at baseline
`6ad23dfc45831d6d4a412a46faa5c786f6d86e92`. It does not weaken the old pin checks.

That child enforces all 129 original Native/contract/schema hashes and all seven
frozen policy-module hashes, and checks every selected repository import origin.
It runs the original generic history, selected-delivery, member binding,
relevance and catalog staging policy against the recovered plaintext bank. Its
SQLite catalog is a disposable backup of the candidate's completed catalog.

Every row and value in all nine public tables matches exactly. Only opaque
`build_id` is excluded; assertion bytes, prefix identities, random object IDs,
timestamps, effective flags, values, edges, postings and membership scopes remain
exact. The complete dataset hash and generation identity also match. The child
rolls its diagnostic generation back and verifies the original backup state and
rows are unchanged. The parent independently checks that the live candidate
catalog is unchanged.

| Public table | Actual and baseline-oracle rows |
| --- | ---: |
| Snapshots | 7 |
| Entries | 10 |
| Assertions | 76 |
| Profiles | 16 |
| Values | 954 |
| Text chunks | 904 |
| Edges | 79 |
| Members | 2 |
| Memberships | 146 |

Dataset SHA-256:
`3e5907fc5e421b8b44a1916b1167cc506070701b3bf69acfbd07237d399138d9`.
Generation identity:
`154332e1e8e4ed977297f675498bd2b595a899f4b3ae0aa203eaa1bc566853be`.
Complete actual/oracle rows file SHA-256:
`855ebce9ab4d96a9b9537edbf3eda9341a0d6725b88e864ad18cbd49064ae17c`.

The recovered bank contains four raw journals totaling 37,341 bytes and thirteen
structural objects totaling 11,976 bytes, plus exact final bindings and root.
Its manifest hash is
`96b0726366e1a38039cc322c699a556dff9595117dc9b9973230e6d4dca562b1`.
The baseline child does **not** reauthenticate ciphertext; the independently
recorded maintained destination-reader pass supplies that proof. Export and
oracle work have their own phase and are not publication work.

## Actual work, including replacement metadata

Counters observe actual yielded byte inputs, original rows, page admissions,
point results and shared-history primitive operations. They do not supply success
or force unused iterators to exhaustion. **These layers overlap and must not be
added.** Absence of catalog raw validation/frame reads is a measured catalog
result, not a claim of zero whole-path interpretation.

The earlier complete F2 baseline and held candidate used the same frozen import
bank and geometry. The common byte observers were retained. Their diagnostic
counts show the previously remaining historical-prefix replay is removed:

| Catalog layer | Baseline `6ad` | Held `1c88` | Coordinated `52d10` |
| --- | ---: | ---: | ---: |
| Upload-provider bytes | 336,474 | 0 | 0 |
| Disposable Native validation calls / input bytes | 18 / 154,638 | 3 / 25,654 | 0 / 0 |
| Native frame-iteration rows / encoded bytes | 60 / 377,970 | 30 / 188,985 | 0 / 0 |
| Native frame-point rows / encoded bytes | 28 / 211,227 | 13 / 88,649 | 0 / 0 |
| Complete original fact rows / field octets | Not applicable | 76 / 38,923 | 76 / 38,923 |
| Prepared SQL point rows / returned octets | Not applicable | 70 / 18,644 | 60 / 14,596 |
| Prepared SQL iterator rows / returned octets | Not applicable | 152 / 14,122 | 148 / 12,558 |

The new Native completed-prefix output is measured explicitly: seven assertion
pages return 76 original rows with 65,776 admitted octets; seven entry pages
return ten exact header rows. Application fact preparation receives 53,918
canonical original-row bytes and builds 38,923 complete fact-field octets,
including 11,856 entry octets and 19,365 projection octets. These values overlap
the Native page layer. The application emits 14 member, eight collection and 124
recorded-history memberships.

The terminal still performs one complete current raw barrier: four Native stream
validations and four upload-provider reads, each layer totaling 37,341 bytes.
It reads thirteen structural objects totaling 11,976 bytes. The shared Native
history prepares three descriptors, three root sets, two import sets, one source
proof and three selected primaries; verifies seven structural records; admits two
original documentary incidences and sixteen dependency edges; and makes nineteen
uncached set-union node-pair combinations. Its reported 96 union calls include
cached/trivial work and are a separate counter from those nineteen pairs.

The later catalog turns add no structural verification, proof verification,
documentary incidence, dependency edge, SCC traversal or uncached set-union work
in this finite case. They enumerate eighteen private set leaves (6,912 octets),
read thirty set nodes and return two bound-target group rows. Those private
metadata rows are not public membership output. The separate graph/matrix evidence
is needed to assess growth under ancestry, dependency density, distinct prefixes
and overlapping root/State groups. This single F2 is not a general growth proof.

## Original receiving and fault guards

The original upload `_PrimaryIndex` has its actual Native corpus connection,
corpus construction, memo construction and namespace received before independent
verification. The full run's one maintained
`drive_finalization_turn(limit=1)` call also observes one already-completed
`PrimaryFactsRetirementRegistry` slot and receives two actual original workspace
completions. Owner, identity, future and key match the observed originals. The
helper reports five bookkeeping progress events; this is not five physical
operations. It leaves zero physical slots, zero live workers and zero archive
finalizer contexts.

Final close returns are three original API clients, one transport and one
container. There are no close errors, physical slots or live workers; temporary
Native directories are absent. Both observation and oracle subprocesses return
exit0 with actual child-exit receipts. Only after receiving the observation child
does the parent remove its test workspace.

The final twelve guards pass on the exact same source with unchanged hashes:
terminal rollback and fresh raw revalidation; final source-job/history-binding
mutation rejection; first catalog-member commit/rollback acknowledgement loss;
changed contract and authority during a warm query; actual Native cursor-close
acknowledgement loss with unchanged catalog cursor; committed final-publication
lost acknowledgement; rolled-back final publication and cold reconstruction;
actual final connection-close acknowledgement loss; and a changed late raw tail
after an otherwise valid selected historical primary.

For the fault guards, a closed Native owner is never reopened after rollback.
The same original catalog actor can finish an unchanged-cursor receiving turn,
then the existing bounded retirement coordinator receives corpus, memo and
directory actors before a later maintained scheduler turn reconstructs. The
final JUnit properties record all three actual retirement actors and three
reconstruction turns. The guard deliberately sequences that existing coordinator
before requeueing a new writer to avoid an unrelated SQLite busy deferral; its
30-second deadline and existing work limits remain unchanged. Full F2 publication
uses the standard maintained happy-path driver.

## Provenance and retained development failures

The full observation records all 518 selected candidate repository import origins
and all 137 baseline/oracle origins, the separately identified unchanged compiled
`retained-resource` binary, source hashes before/after, frozen observer hashes,
unchanged input hashes and both process receipts. All corresponding checks pass.

Development attempts remain separate from final qualification. They include the
temporary metadata/DDL mismatch, the initial global-order factory mismatch,
SQLite `BEGIN IMMEDIATE` contention during concurrent fault reconstruction,
JUnit-family setup errors and successful intermediate guard runs on changing
development trees. `OWNER-LIFETIME.md`, the raw `owner-*` receipts/logs/XML and
`retirement-failure-01.jsonl` retain their exact outcomes. These failures are not
rewritten as final results or hidden inside fixture teardown.
