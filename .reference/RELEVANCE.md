# Relevance candidate: actual catalog actor and exact output evidence

This supersedes the initial local-design conclusions in `FINDINGS.md` and `SECOND_PASS.md`. Those files record the research that led to the coordinated candidate; they are not the final implementation status.

**Baseline:** `6ad23dfc45831d6d4a412a46faa5c786f6d86e92`.

**Candidate:** `1c88ccf894c2effab77debf2bbaf87fc54d2f8c5`, tree `86a32bc0a501ceeda9f35ecd85dfcabe84433a6b`.

The candidate removes the demonstrated State-times-all-assertion scans through one rewritten relevance traversal. The actual upload catalog caller supplies complete, source-fenced, prefix-qualified metadata facts from its existing catalog database. The generic adapter prepares the same narrow facts in the existing `MemberRelevance` scratch owner and preserves its original Native/history-provider reads. There is no fabricated `JournalSummary`, new database owner or change to the nine public catalog output tables.

## Actual maintained caller, six finite shapes

The observer uses the ordinary observation/member-journal builder, upload sealing and history binding, then the actual `_catalog_finalization_owner(..., kind="catalog-projection")` actor. The maintained synthetic collection header isolates this actor. Each case reaches index-ready/catalog-terminal and leaves the collection unpublished. Complete publication and ciphertext/history verification are owned by the separate full-path witness.

| Shape | Original assertions | Baseline State-history scans: effective + original rows | Candidate one-time preparation rows | Candidate metadata results | Required membership output |
|---|---:|---:|---:|---:|---:|
| No added causal State | 14 | 14 + 14 | 14 | 49 | 24 |
| Four added causal States | 22 | 198 + 198 | 22 | 112 | 43 |
| Eight added causal States | 30 | 510 + 510 | 30 | 172 | 59 |
| Four States, 32 unrelated assertions | 54 | 486 + 486 | 54 | 144 | 75 |
| Four States, 32 shared Artifact attachments, 2,048-byte values | 54 | 486 + 486 | 54 | 272 | 139 |
| Four States, wide shared Occurrence hint | 22 | 198 + 198 | 22 | 112 | 43 |

Preparation and metadata queries are both observed. The empty old iterator counters are **not** presented as zero total work. Candidate metadata results include effective object points, binding object points, original exact references, indexed assertion matches and original assertion IDs. These differ in shape from full assertion rows, so the table does not assert a single interchangeable row-work ratio or elapsed-time speedup.

All six baseline cases and all six candidate cases compare their exact relevance scopes and every row/value in all nine public catalog tables against a frozen baseline oracle on the **same case source**. Only the opaque `build_id` is omitted. Each oracle build is rolled back, and every original index-state field is then checked unchanged. Fresh fixture UUIDs differ between baseline and candidate runs; cross-run catalog digest equality is not claimed. Public output counts agree for corresponding shapes.

All four final runs have matching before/after source manifests and the expected exact Git heads. The corresponding baseline/candidate observer hashes match, and the shared frozen-oracle manifest remained unchanged. Every final case confirms original actor, source-reader, Native-summary and closure receiving. These 12 successful exact-output comparisons are the final evidence; earlier harness setup failures are described in `paired-final-evidence.json` and retained separately.

## Sparse and shared-result checks

The 32 unrelated extensions attach to the observer Agent. They acquire exactly `recorded-history`, with no member/input-history result. Candidate indexed causal metadata results do not increase; only the required 32 original assertion IDs and one-time source preparation increase. The no-chain case's generation/derivation matching query returns zero rows without a complete effective-object traversal.

The shared-attachment case puts 32 extensions on the same Artifact used by all five States. Each extension has a 2,048-byte value. A naive reverse index would still return these same attachments for every queued State. The candidate's `(snapshot, selector, target, scope)` expansion deduplication instead yields 96 attachment rows: 32 for each of the three applicable scopes. The separately required bound-endpoint selector yields another 32 metadata rows once. The opaque 2,048-byte values do not cross these metadata query boundaries. Exact membership output is 139 rows, matching the baseline oracle.

## Wide hint is fetched only for binding

The hint fixture stays inside the existing schema: 32 components of 128 Unicode characters each. Its shared Occurrence is reached repeatedly by the four-State chain. The hint is stored separately from ordinary relevance projections and is included only in `binding_objects`, which supplies the unchanged selected-member binding verifier.

| Candidate measurement | Four States without hint | Same shape with wide hint |
|---|---:|---:|
| Ordinary object query results | 36 | 36 |
| Ordinary object logical bytes | 7,229 | 7,229 |
| Binding object results | 4 | 4 |
| Binding object logical bytes | 1,425 | 17,945 |
| Preparation logical bytes, including separate hint | 9,174 | 25,670 |
| Required membership rows | 43 | 43 |

Other ordinary selector/reference query extents also remain equal. The selected hint is validated and read once for binding; it is not multiplied by State visits. This is why the separate hint field is part of the concrete candidate rather than leaving the entire Occurrence payload in a nominally narrow projection.

## Exact relevance semantics retained

`SnapshotFacts` is a metadata query port, not a Native graph facade. `project_fact` retains only fields used by the traversal and selected-member verification. The catalog adapter and generic scratch adapter implement the same `objects`, `binding_objects`, `rows`, `assertion_ids` and exact `reference` queries.

Effective relation traversal filters the exact snapshot's effective rows. Original own-id, subject/target, observation and journal-subject attribution includes retired assertions wherever the baseline did. Shared Artifact/Occurrence and activity/context expansion is deduplicated within each attribution scope. External State traversal keeps the exact entry, assertion, object and type address. Bound endpoint matching preserves exact foreign references and converts a local subject only through its exact effective original address. Recorded-history still includes every original assertion in every required closure snapshot.

The generic adapter continues to call `closure.summary_at` for late primary, bound-root and recorded-snapshot reads before reusing operation-local facts. A completed local projection therefore does not silently suppress a mutable history provider's fresh check. The optimized upload adapter has a separate current-source/transaction contract supplied and tested by its own owner.

After the production freeze, the maintained generic historical external-State test passed. A separate replay of the frozen wide-hint source through the default scratch adapter matched the exact candidate scopes, observed 36 ordinary point results with no hint field, read the hint once through binding, validated all 32 components, and received the original summary and closure. This specifically checks the default adapter after its separate-hint schema change.

## Documentary references are a separate requirement

The initial research proved that existing catalog core edges cannot supply documentary closure. A valid State's segment boundaries can contain typed external references absent from core edges; retiring that State removes the current Native external map entry but retains the original documentary obligation. The candidate's source-owned documentary projection addresses this separate requirement. It must not be conflated with the narrower relevance-edge vocabulary.

Likewise, a different selected prefix still requires its own existing public entry/assertion/canonical-payload output. Necessary distinct-prefix output sums remain part of the accounting. This witness establishes the finite relevance result above; it does not approve new numerical budgets, prove complete asymptotic convergence, qualify production KDF throughput or replace the separate full-publication/source-fence/receiving evidence.

## Artifacts

- `paired-final-evidence.json`: compact paired measurements, full metadata-query breakdown, source identities, exact oracle results and limitations.
- `baseline-v2/evidence.json` and `candidate-v2/evidence.json`: four primary cases with complete source manifests.
- `baseline-supplement/evidence.json` and `candidate-supplement/evidence.json`: shared attachments and wide hint.
- `relevance_catalog_probe_v2.py`, `relevance_catalog_probe_v3.py`: matching observers for the corresponding baseline/candidate pairs.
- Each case's `result.json`, `primary.jsonseq`, and `complete-catalog-output.json`: complete detached evidence. Service/config directories are disposable fixture custody and should not be packaged.
- `frozen-observer-manifest.json`: observer/oracle hashes.
- `generic_hint_replay.py` and `generic-hint-replay.json`: same-source default-adapter hint verification.

The oracle loader and its pinned baseline source modules are supplied by the companion publication observer. The shared compiled `retained-resource` extension comes from the frozen environment; its exact path/hash and the selected Python module paths are recorded in every final run.
