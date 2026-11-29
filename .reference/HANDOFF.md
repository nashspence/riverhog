# #991: exact catalog facts under current source authority

**Decision: retain this as a reference for the measured payload/relevance improvement; keep #1007 composed-growth acceptance open and defer the next latency work.** The candidate removes the demonstrated same-prefix catalog payload multiplier and State-times-all-assertions scans. It preserves the finite actual publication path. It still re-walks shared structural history/dependencies across members, and the candidate still replays cold distinct historical prefixes. Those remaining costs are not explained by final catalog memberships alone.

This answers [the integration request](https://github.com/nashspence/riverhog/issues/991#issuecomment-7249840413) under [nashspence/proffer](https://github.com/nashspence/proffer/tree/2ce5e15c3191fcdc2be70213c0170f57c852a883). This commit changes only `.reference/`; the 20-file product candidate is supplied as [an exact proposed patch](proposed/catalog-shared-history.patch). It is review input, not integration, production Actions acceptance, or authority to merge.

## First review step

Evaluate the proposed reuse rule in [SOURCE-AUTHORITY.md](SOURCE-AUTHORITY.md): a completed exact snapshot projection may survive its catalog member transaction **only as facts belonging to the same pending catalog generation and complete sealed-source/job identity**, with fresh source admission and final currentness checks on every use. Then decide the next existing owner for reuse of an immutable history/dependency closure. Its boundary must include descriptor/page/proof validation, repeated cycle checks and documentary incidence, while each member retains its own applicability and membership output. [GROWTH.md](GROWTH.md) names the exact residual loops and required authority. No product-intent impossibility has been established.

## Exact source and patch scope

| Identity | Value |
| --- | --- |
| Requested source / patch parent | `6ad23dfc45831d6d4a412a46faa5c786f6d86e92` |
| Requested source tree | `5f600a351747f8fd2cdcab1e1ab8c6b27db6ad43` |
| Frozen local experiment commit | `1c88ccf894c2effab77debf2bbaf87fc54d2f8c5` |
| Frozen experiment tree | `86a32bc0a501ceeda9f35ecd85dfcabe84433a6b` |
| Final local proposed candidate | `bbd17e58fce3cb981b881054aea6f6044d9d1c56` |
| Final patch reconstruction tree | `b7b8d0e82c4e5acafa34cdaa2237b84163f77ede` |
| Later inspected main | `3df618a29aa85fdee07a7825dca88e7ca126429e` |
| Later inspected PR #1012 head | `860f3197cbcd67fce5da7860579c18e881e0027c` |

Both candidate commits are local identities. The proposed patch reconstructs final tree `b7b8d0e8` from the requested base. All full owner/publication observations used frozen tree `86a32bc0`; the final correction changes only 25 trailing-whitespace lines in the PostgreSQL conformance fixture. Every executed Python and migration byte is identical. The exact SQL fixture check and two adjacent migration-authority checks pass after that correction; [VALIDATION.md](VALIDATION.md) preserves the original 179-pass/four-failure broader run and its scoped resolutions. Later inspected main/PR production is byte-identical to the requested base; only locked workflow bootstrap and one terminal-growth observation shape differ. Later source was inspected, not qualified by these experiments.

The coordinated patch introduces four narrow support/fact tables **inside the existing catalog database**. Per-prefix completion is recorded only after that snapshot’s public output and narrow facts are staged in the same transaction. It adds an explicit context-managed Native dependency port, exposes the existing selected-delivery predicate over facts, and supplies indexed original/effective relevance selectors. It updates the actual upload catalog caller, existing unpublished cleanup and pre-v1 SQLite/PostgreSQL schema snapshots together. The generic archive-only/mutable-provider path retains fresh source reads. A support header or previously successful flag never substitutes for complete source/job/root/contract admission.

## Evidence that changes the decision

| Maintained witness | Observation |
| --- | --- |
| Fixed shared prefix, two members, import fanout 1 → 2 | Baseline shared returned bytes 41,420 → 82,840. Candidate Native input stays 6,404 bytes/one call; original fact preparation stays 47 rows/23,766 field octets. Required memberships rise 67 → 86. |
| Shared text width 0 → 4,096 bytes | Required payload/preparation grows; all measured candidate fact-query result counts and octets remain unchanged. |
| Actual relevance with 0/4/8 added causal steps | Each of the two old `state_history` full-row streams visits 14/198/510 rows; candidate prepares 14/22/30 original rows once per snapshot. Complete scopes and all nine public tables remain exact. Sparse/unrelated and shared-attachment/hint cases are retained. |
| Fixed source entries, selected prefixes 2 → 4 | Candidate cold Native input 14,306 → 23,206 bytes; required public assertion rows 47 → 67 and memberships 86 → 126. This remaining distinct-prefix cost is explicit. |
| Shared ancestry depth 1 → 2 | Native/payload preparation and 86 memberships stay fixed; metadata point results rise 70 → 92 rows / 18,638 → 25,140 octets. Additional history-driven metadata work is directly observed; detailed descriptor/page/cycle work remains source-derived. |
| Complete two-member destination publication | Catalog Native input 154,638 bytes/18 calls → 25,654 bytes/3 calls; frame iteration 377,970 → 188,985 bytes. Every measured noncatalog layer is unchanged. |

The last run matches all nine public tables against the frozen original-policy oracle: seven snapshots, 76 assertions and 146 memberships. A fresh archive reader verifies 32 encrypted objects after destination payload/upload/prepared-primary scratch removal. Original receiving completes with no remaining slots/workers or temporary children. This uses **diagnostic KDF1**, SQLite, in-process HTTP and an encrypted in-memory test store; the originating import proof is synthetic. It is real destination publication and archive-backed verification, not an installed independent-recovery or normal-security budget claim.

Counters report distinct, overlapping layers: provider bytes, Native validation input, Native frame accesses, fact preparation, SQL result cells and decoded query records. Do not add them or interpret zero provider bytes as zero Native work. Exact output comparison is within each fixture against original policy on the same authenticated inputs; generated destination identities differ across observations. Only opaque build IDs are excluded.

## Why growth remains open

- **Cold prefixes:** `P_cold = sum(distinct proper selected-prefix bytes)` remains. Required exact-prefix public output explains some overlap, but not every documentary frame byte. The current `JournalSummary` effective map alone lacks the historical projection needed here; historical replay cannot be replaced by a header or effective-graph cache.
- **Shared structures and cycles:** fresh per-member closures/relevance views reverify descriptor/root/import/proof sets; per-import recursive cycle queries can revisit an already-built shared chain. Distinct structure and memberships can remain smaller than those repeated visits.
- **Documentary incidence:** original reference facts are retained safely, including retired assertions, but are still enumerated per member and selected snapshot. Shared dependency-edge incidence is not automatically final membership output.

The next small witness should vary member count against ancestry depth/set width at fixed selected canonical payload, counting actual structure bytes/pages, proof checks and recursive cycle rows, then test shared documentary incidence. Keep currentness and original receiving in that boundary. Retained useful-unit grants and finalization timing follow this growth decision.

## Review map

- [Source authority, counterexamples and original receiving](SOURCE-AUTHORITY.md)
- [Composed operation/byte account and next owner decision](GROWTH.md)
- [Four-pair member/fanout/text catalog matrix](CATALOG-MATRIX.md)
- [Three-pair entry/prefix/ancestry matrix](EXTENDED-MATRIX.md)
- [Six-pair relevance/scopes/public-row evidence](RELEVANCE.md)
- [Complete publication, scratch removal and verification](FULL-PUBLICATION.md)
- [Validation, failed observations and unqualified gates](VALIDATION.md)
- [Source identities](SOURCES.json), [Proffer handoff](proffer.json), [raw evidence inventory](evidence-manifest.json), [compressed raw evidence](evidence.tar.xz)

The evidence archive retains exact observer/oracle sources, input journals, complete public-table output, before/after identity manifests, receiving receipts and failed observations. Test service configuration, runtime custody databases and bootstrap material are excluded. The indexed source journals are synthetic fixture data.
