# Direct validation adapter: evidence and limits

This adapter targets Riverhog `60612eded1e0e4e5188c28a84697435eb969fad0`. It is a non-authoritative design experiment, not a replacement contract or a proof of complete semantic equivalence.

## What actually changes

`validation.py` parses bounded RFC 7464/JCS frames and applies the existing schema, exact predecessor and prefix commitments, immutable identity-domain checks and correction target checks. A disposable SQLite reducer retains original documentary frames and effective assertions. The existing pure `graph._Validator` semantic program runs over disk-backed views. Its in-memory cycle, address and conflicting-evidence aggregates are replaced by equivalent indexed SQLite operations, including a disk-backed Kahn traversal. Actual `CanonicalCorpusValidator`, member-history structure parsing, source binding proofs and closure resolution remain in use. The adapter returns existing `JournalSummary`/snapshot views with a direct `anchor_at` implementation storing ordinary completed prefix hashes, not serialized SHA continuation state.

`DirectStore` deliberately does not invoke `JournalStore.__init__` or `accept`. It reuses only immutable view and reader-lease mechanics. `DirectClosure` overrides summary validation locally; product module globals are not changed by production candidate execution. Disposable snapshot files are removed only after the original final-reader lease closes.

The retained SQLite state exists to validate documentary history and dependencies. There is no upload restart promise, retained validation ledger, row replay checkpoint, progress output, or log producer. Algorithm worklists and original documentary checkpoint records remain necessary data: a source journal's checkpoint is preserved and verified even when operational upload recovery is disabled.

## Reproducible focused evidence

From the exact audited checkout with its locked environment:

```bash
PYTHONPATH=.reference .venv/bin/python -m minimal_core.check_validation --fixture /path/to/prepared/f1
PYTHONPATH=.reference .venv/bin/python -m minimal_core.growth_probe --output /path/to/new/growth-evidence
```

The test launcher scopes substitutions to its own test process and restores them after pytest. It runs the existing journal and corpus semantic witnesses, rather than replacing their expectations. At the final adapter source, **54 tests passed**. They cover canonical framing, exact chains and anchors, retraction and identity immutability, foreign references, forks, cross-journal cycles, and documentary conflicts. These are focused witnesses, not the repository's integration CI rail.

The final F1 fixture includes a current primary journal, current shared late evidence and a complete-retained-history import with both required predecessor journals. All **four** journal materializations and every prefix anchor matched the maintained validator. The complete selected dataset also passed with construction of all seven of these owners forbidden: `JournalValidationSession`, `ValidationLedger`, `EntryReplay`, `GenericSemantics`, `EntryPreparation`, `AssertionStaging`, and `SemanticFinish`. This demonstrates absence of those continuation producers on this exercised path; it is not merely an asserted zero counter.

Final F1 validation observed 6 journal validations, 8 frame/effective-graph passes, 58 assertion rows added and 84 effective rows checked. Exact selected prefixes can require separate validation from a longer supplied journal. The current closure also performed 14 authenticated journal reads/117,496 bytes and 65 structural reads/52,752 bytes, including structural identity validation. These are mechanism counts, not a publication timing or accepted growth bound.

The growth probe holds each final assertion set fixed and compares one batched frame to one assertion per frame. For final assertion counts 1, 2, 4, 8 and 16, the scattered histories rechecked **1, 3, 10, 36 and 136** rows; batched histories checked **1, 2, 4, 8 and 16**. Every current/direct materialization and prefix matched. Exact inputs and hashes are retained. The direct reducer therefore has a demonstrated sum-of-prefix defect: for one added assertion per frame, its effective-row work is `F*(F+1)/2`. Batching a logically different documentary history cannot remove this obligation from an already supplied history.

The probe is journal-only. It does not claim a member slope, full-operation speedup, empirical latency floor or canonical Actions result. Initial fixture construction and the current comparison validator are outside candidate operation timings. Source hashes in each evidence file identify the actual implementation exercised; `--reuse-inputs` permits rechecking the same frozen bytes after a candidate edit without regenerating their history.

## Exact completeness and surplus input

`validate_dataset` checks strict collection fields/types, current description and tag atom rules, exact ordered artifact-set identity/count, exact member-binding tree/count, each selected primary's delivery context and payload fixity, and the complete required root/import closure. A missing binding, selected structural object, selected journal, foreign assertion or imported proof fails validation. Structural objects are parsed and checked against their exact content-addressed paths even when not selected by a member. Every supplied journal passes full journal and corpus validation.

Surplus valid data is permitted only when it is explicitly present in the source owner's fixed inventory, authenticated and preserved in the candidate output. The inventory is the exact local input selection; it is not application authentication. An unused structural descriptor may be structurally valid without its own closure being selected. This does not attest semantic completeness of an unselected history. Nothing is silently fetched outside the supplied inventory.

## Material remaining limitations

- The reducer rechecks a complete effective graph per frame; it is not a generally linear journal algorithm. A corrected incremental semantic projection needs explicit review and adversarial evidence. The current import closure also retains repeated authenticated prefix/source reads and a recursive reachability query per import edge. Count these independently rather than normalizing them into unique logical records.
- Private source dependencies make semantic drift a real integration concern. The 54 witnesses and representative imported fixture are not an exhaustive equivalence proof. Native storage admission, retained workspace callbacks, concurrent worker replacement and all-platform behavior are intentionally outside this local, one-owner, no-resume adapter.
- The proposed collection document stores one present/unset description state and a full tag array in a bounded metadata atom. It does not yet represent the original absent-description distinction or independently mutable, unbounded total tag storage. A metadata representation decision and segmentation are required before claiming full collection-information parity. The per-tag validation rule is retained; a small fixture does not prove arbitrary metadata extent support.
- A direct local caller supplies the exact inventory and key material. Dynamic Riverhog application grants, key generation/revocation/expiry, upload claims and concurrent input authority have not been integrated. Successful validation does not provide those permissions.
- Exact canonical provenance construction/observation occurs when preparing the frozen inputs. The new core validates and preserves those inputs; it does not measure or replace all producer-side observation/authoring work. Its timing boundary must remain explicit.

These limitations prevent a claim that the complete intended production core, growth contract and canonical all-off acceptance are already established. The adapter supplies a concrete alternative to continuation machinery and identifies the remaining hard work.
