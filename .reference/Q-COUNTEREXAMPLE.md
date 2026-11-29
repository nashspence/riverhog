# Remaining applicable-State by bound-root work

The new completed history view groups equal exact primary-State/root-set selections and stores each bound-root set once. `member_relevance.mark_bound_history` still enumerates every applicable group's roots and performs extension-subject probes for each selected State, Occurrence, Artifact and generation Activity. This remaining join work is not bounded by public membership output.

## An accepted family

For parameter `n`, the finite experiment constructs:

1. One valid complete Native journal `J` containing `n` independently observed States, their distinct Occurrences/Artifacts, and `n` valid member delivery associations. Each source member selects a different State in the same exact `J` snapshot.
2. `n` additional valid constant-size Native journals `K1 ... Kn`, each containing an Agent and no extension assertions.
3. `n` source member histories, each with the same exact bound-root set `{J, K1, ..., Kn}` and no imports. Each descriptor and source proof selects its own exact artifact/delivery/State tuple. All histories reuse the same typed structural root-set authority.
4. One destination produced with the maintained `build_member_journal(..., causal_input_states=...)` API, causally using all `n` source States, and a destination member history importing all `n` source histories.

`MemberHistoryRoot` and `verify_member_history_root_set` permit this family: the exact primary is bound, each journal has one bound head, roots are correctly keyed and committed, and there is no rule requiring every additional bound journal to contain an extension matching every selected State. Each selected source State is causal to the destination, so the applicability test succeeds for all `n` groups.

The root set is shared rather than copied at Native target construction. The remaining loop in `canonical_discovery_relevance.py::member_relevance.mark_bound_history` therefore visits `n(n+1)` inherited bound roots. The source observations have no generation relations, so each `Ki` receives three distinct external subject lookups per State: State, Occurrence and Artifact. All `3n²` of those lookups return zero rows. The primary `J` also receives external/local alias probes, and the destination's own primary adds constant work.

The input fact rows, distinct root-set records, source descriptors/proofs/imports and required public output rows all grow linearly in this family. Decimal/identity encoding widths are separate. The negative `Ki` lookups therefore give a concrete avoidable multiplicative private term; they cannot honestly be called output membership `L`.

## Final frozen-candidate execution

The final run used candidate commit `52d10ef9bc62f51500fdf4cf43a5828667e1e824`, tree `eeb62670c872d6a94762a1e4cbc5b220344d9a91`, with a clean worktree before and after. The identical frozen observer is `q_probe.py`, SHA-256 `07d3c11e738df27972d7e7a33a0dfb2fa65690ef3bc636d86f5eb1aa22eeb618`.

The successful final run is `final-52d10ef9/`. `final-52d10ef9-launch.json` and `final-52d10ef9-receipt.json` retain the command, Python/SQLite versions, exact source commit/tree/status, observer hash and all 2,587 tracked-file hashes before and after execution. All were unchanged. Each case's `result.json` additionally retains identical before/after scoped source and original input manifests. The full journals, typed structural bytes, destination member/primary/history binding and source history bindings remain in each case's `inputs/` directory.

The SHA-256 of each compact sorted JSON input manifest is `f23e0cc6809fedaea8adc49268a5e298bfb5d6419776af2b76d332f8d5da4dcb` for n=2 and `fdd05401266bc86b002448e2b69c7be9f388b0680a015523154b88d6c0e58114` for n=4. These identify the respective path-to-file-hash manifests, not replacements for the retained original bytes.

| Actual measured quantity | n = 2 | n = 4 |
| --- | ---: | ---: |
| Valid complete source journals | 4 | 6 |
| Original source entries | 5 | 7 |
| Original source bytes | 28,656 | 43,872 |
| Original source assertions | 37 | 57 |
| Unique structural objects | 12 | 16 |
| Unique structural bytes | 13,954 | 23,900 |
| Shared source bound-root sets | 1 | 1 |
| Inherited target groups emitted | 2 | 4 |
| Inherited bound-root visits | 6 | 20 |
| Negative extension-subject queries against K journals | 12 | 48 |
| All extension-subject queries in this member relevance call | 32 | 80 |
| Extension-subject result rows | 0 | 0 |
| Public unique assertion rows | 37 | 57 |
| Public membership rows | 62 | 94 |

For these cases, inherited root visits exactly equal `n(n+1)` and the isolated negative K-journal queries exactly equal `3n²`. The member relevance call uses the actual `CompletedMemberHistory`, actual `member_relevance`, and the maintained exact `SqliteSnapshotFacts` adapter. The independent **current generic policy branch** uses the original raw journal/provider/structural path and yields exactly the same assertion scopes and public memberships in both cases. This is distinct from the root's separate frozen full-baseline, all-nine-table application oracle. No timing claim is made.

All complete source journals passed Native validation. The explicit full-tail selected corpus passed the global Native barrier before history use. Source descriptors, typed root/import sets, source proofs and imported selected States were admitted by the existing history owner. All original result summaries, MemberHistoryHeads owners and the corpus storage received successfully. The experiment makes no application upload/job or catalog transaction claim; the root's full application experiment covers that composition.

The source archive-root proofs use the same maintained typed synthetic proof construction as the existing owner fixtures. They are real validated proof objects for this experiment, but no source ciphertext archive publication is claimed.

The successful `query_counters.raw_journal_provider_reads` values of 24 and 50 include the later independent generic output oracle and are deliberately excluded from candidate raw-work claims. The observed extension-subject query counters instrument only the candidate adapter. No production behavior was changed for this experiment.

The earlier successful `development-02/` evidence remains intact, as does `development-01.log`, which failed before fixture construction because the observer had not created its runtime-config directory. The final candidate reproduces every count in the table above with the same observer bytes. The final inputs were freshly authored and frozen before their measured queries; their exact original bytes and hashes are retained independently of the development fixtures.

## Narrow composed statement and next decision

Let `Gm` be a member's distinct applicable exact selected-State/root-set groups, `R(g)` the group's bound roots, and `E(g,r)` the external/local endpoint aliases attempted at a root. A conservative source-level bound for the present loop must include

`Q = sum_m sum_{g in Gm} sum_{r in R(g)} |E(g,r)|`

with separately charged exact point/reference fields and indexed database work. `found.expand` avoids repeating equal selector keys within one member; it does not collapse the distinct negative keys in this family. Root-context admission/point work also occurs before extension matches can be empty. Thus an honest coordinated account includes original source preparation, required output, structural set-union work `U`, **and** `Q`; neither `U` nor `Q` is renamed `L`.

The narrow remaining design decision belongs to the existing relevance/fact owner: whether to query actual extension-subject incidences first and test exact bound-root membership, or to prepare/reuse that join for a shared root-set identity. Either approach must preserve original assertion/effective-snapshot semantics, local/external alias equality, member versus input-history scopes, exact source fences and original receiving. It can stay within existing owners and indexed relations. An all-root scan per target is unnecessary for this family because the existing fact indexes know that no extension subject matches.

This experiment is a counterexample to closing the general growth gate on the current loop. It is not a product-intent impossibility proof, a proof that all possible joins can be output-linear, or a reason to relax correctness. The next handoff should name this exact Q decision and retain the separate U obligation rather than resume latency acceptance on an unproved whole-path bound.

## Separate application causal control

A subsequent single n=2 run on the same frozen candidate reused these exact source journals and source histories but authored a new destination with the actual upload delivery context/construction. The real terminal and catalog owners reached ready through the application's `CatalogSnapshotFacts`. It produced eight input-history memberships containing exactly the two source States and thirteen member memberships containing the destination State. A separate exact 6ad process matched all nine complete public tables under all 129 declared dependency pins; original actors, Native corpus/memo/namespace and catalog views received. The observed application adapter also made 32 extension-subject queries returning zero rows. `CAUSAL-CATALOG.md` and `catalog-causal-01/` retain this control's exact scope, inputs, oracle and receiving. It is a catalog-only control with an unpublished maintained fixture header, not a publication or wider growth experiment.
