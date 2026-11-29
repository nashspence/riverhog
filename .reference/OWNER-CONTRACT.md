# One completed-view contract across existing owners

This is a proposed reference contract for candidate `52d10ef9bc62f51500fdf4cf43a5828667e1e824`, reconstructed by the accompanying patch. It is input for independent review. The composed output-linear growth requirement still fails; see [Q-COUNTEREXAMPLE.md](Q-COUNTEREXAMPLE.md) and [WORK-DECISION.md](WORK-DECISION.md).

## Responsibilities

| Owner | Retained responsibility | Borrowed result |
| --- | --- | --- |
| Native `CanonicalCorpusValidator` | Accepted complete source atoms, exact prefix interpretation, original assertion and documentary history, selected-corpus/global validation, original connection and child receiving | Exact `CorpusSourceView` and `CorpusSnapshotView` with detached entry/assertion/documentary pages |
| Native `MemberHistoryClosure`, with the existing archive-contract store | Descriptor/root/import/proof acceptance, selected imported State binding, import and documentary dependency graph, shared sets and target map | `CompletedMemberHistory` within a fresh `current_sources(...)` context |
| Existing upload `_PrimaryIndex` / `UploadPrimaryFactsOwner` | Registered construction/epoch/job/namespace authority, sealed current source and final binding identity, transaction lifetime, terminal barrier, retirement | `UploadCompletedHistory` within `completed_view(...)` |
| Existing catalog/relevance owner | Rebuildable exact facts, member applicability and scopes, the nine public tables, final catalog transaction and durable publication receipt | Exact public rows for the current build |

Native views do not select semantic roots or establish upload/publication authority. The application cannot use an effective graph, a known snapshot header, or a success flag to substitute for complete acceptance. The original registered workspace still contains only `corpus.sqlite3` and `checks.sqlite3`; shared Native ordering and history use namespaced tables in the existing corpus connection. No new database, driver, executor or application registry is introduced.

## Admission and borrowing

1. The application checks its exact original registration, construction, epoch, namespace, open-write grant, sealed/finalizing phase and interpretation contract. It pins each independently admitted complete endpoint before Native source facts may commit.
2. Each terminal attempt freshly reads every complete current raw journal. It explicitly adds the existing full-tail semantic roots, accepts every final member history, rejects unrelated staged journals, and runs the full Native corpus barrier. Historical view construction does not enlarge that semantic root selection.
3. Native `completed_source(full_anchor)` requires the complete indexed endpoint. `snapshot(selected_anchor)` separately requires the exact prefix. Original assertion birth/retirement intervals determine the prefix's effective bit; original payloads and retired documentary references remain available.
4. `current_sources(...)` binds current structure, source, selected-delivery and dependency providers to the exact sealed source/binding identity. Native completed history shares verified sets, proofs, cycles and source-incidence support. Imported target keys are exact primary snapshot plus checked State; overlapping ancestor root sets merge before member consumption.
5. The upload/catalog borrow is scoped to the current transaction. Every query retains the appropriate currentness fences. Native callbacks, application Sessions and per-turn views are cleared on exit. Detached values do not carry authority into a later turn.
6. The final catalog transaction calls `verify_all_sources()` over all source admissions and final member bindings, exits the final borrow, receives the original primary owner, and only then deletes the upload/publishes the collection. A durable publication acknowledgement remains owned by the existing `ArchiveCatalogFinalizer`.

The original `_completed_staged_history_closure(...)` application helper supplies the same completed Native boundary to terminal and catalog work. The generic mutable-provider history and relevance branches retain their fresh reads and validations. A private provider cannot adopt upload immutability merely because the optimized application path exists.

## Invalidation

| Change or boundary | Result |
| --- | --- |
| Complete endpoint differs, source is incomplete, or selected prefix does not match | Reject the view; a previously indexed prefix is insufficient |
| Native source revision changes, including an attempted extension | Existing views become stale; construct a new exact view after current admission |
| Construction, epoch, namespace, source job, sealed history cursor/count/bytes or interpretation contract differs | Reject the application borrow and its retained preparation |
| Current final member binding or source admission changes | Initial identity/final exhaustive source fence rejects; no publication |
| Per-turn context exits or parent starts close | Borrowed view is unusable; no callbacks or Session survive |
| Ordinary authority/query failure with confirmed cursor receipt and rollback | Retry remains possible through fresh current sources |
| Actual cursor/connection/child close is uncertain | Retain the original receiver, enter receiving, and block ordinary work until it receives |

This contract relies on the sealed application's existing mutation boundary and exact source registration, not on a general immutable-provider assumption. Cold/restarted owners reconstruct through the existing maintained admission path.

## Receiving and acknowledgement loss

Every actual cursor remains attached to its original Native parent until close succeeds. `requires_receiving` is a passive public state check; it does not issue SQL against a possibly closed connection. The upload owner uses it to receive the exact original, rather than treating a newly constructed resource as evidence that the old one finished.

Final publication rollback cannot reopen a closed Native connection. The existing actor first finishes the unchanged-cursor receiving turn. Existing bounded retirement receives the corpus, memo and directory before a later maintained scheduler turn reconstructs and revalidates current sources. A committed publication with a lost reply is instead received from the same finalizer's exact durable tuple, without rerunning publication work.

The shared cycle-order adapter uses savepoints in the existing corpus connection. Its rollback cannot roll back unrelated parent work. Import cycles remain rejection conditions. Documentary cycles are accepted/collapsed according to the existing closure semantics; support prefixes preserve original dependency incidence without becoming public snapshots.

## Rebuildable facts and scope

The application retains three support relations: completed snapshot support, exact relevance facts and indexed relevance keys. The prior application documentary table is removed because Native now owns that incidence. Both SQLite/PostgreSQL migration authorities and the exact PostgreSQL fixture change together; no live PostgreSQL execution is claimed.

Original Native assertion pages feed both public rows and query facts once per distinct selected snapshot. Checkpoint/correction-purpose bodies are not replayed per prefix. Member output remains selected per member, and an inherited State is subjected to the application's causal applicability test. Shared global preparation is not a global union of member scopes.

## Review boundaries

The patch is 36 files, 6,784 additions and 817 deletions against the requested base, including tests and the earlier useful payload/fact slice. Its size is disclosed rather than characterized as a small integration change. The interface is coordinated across the requested owners, but the implementation is still a research prototype with an explicit growth failure. The first review should decide the owner boundary and remaining work terms before any adoption or broad qualification cycle.

Detailed Native source/currentness analysis is in [SOURCE-OWNER.md](SOURCE-OWNER.md), shared graph/set analysis in [HISTORY-GRAPH.md](HISTORY-GRAPH.md), and actual publication/receiving receipts in [FULL-PUBLICATION.md](FULL-PUBLICATION.md) and [OWNER-LIFETIME.md](OWNER-LIFETIME.md).
