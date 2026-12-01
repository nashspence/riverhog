# Independent review: successful parent/child completion

## Source identity and review scope

This read-only review covers the successful Generic/Entry completion fusion in commit `9a2b7e10557a2df78b2f8f8e1ec65eeb50b9e2f6`, tree `f9d7f70daf7fbbe46eb332478ca601204866f47a`. The checkout at `/workspace/scratch/c629a31b842a/riverhog` was clean when these identities and file hashes were checked. The reviewer did not modify product source or execute the final five-case observer during this review.

| Reviewed owner file | SHA-256 |
|---|---|
| `packages/riverhog-provenance/src/riverhog_provenance/_entry_replay.py` | `b9034576d680833d8622471d3c1a60cf70db5d9fe7f8072917d4cf332a4e2b10` |
| `packages/riverhog-provenance/src/riverhog_provenance/_generic_semantics.py` | `c353fa3bcb0478563f9d361325efdcd8fe2e1f3de7157a346484513a13765482` |
| `packages/riverhog-provenance/src/riverhog_provenance/_entry_preparation.py` | `9938e0706bb5616682ed0d2e4a0ca7624c855b604be4ee377f333f8c4cd05e08` |

No remaining correctness defect was identified in this narrow change. The review checks transaction ownership, exact postimage/currentness checks, positive versus rejected completion, optional capacity admission, and the source of each metered byte allowance. Test execution, publication deadlines, and complete-path qualification belong to their separately recorded receipts.

## Transaction and completion authority

[`EntryReplay._child_step`](https://github.com/nashspence/riverhog/blob/9a2b7e10557a2df78b2f8f8e1ec65eeb50b9e2f6/packages/riverhog-provenance/src/riverhog_provenance/_entry_replay.py#L2515) still loads and verifies the retained child digest, prepares at most one child proposal, and applies it once. An eligible successful child can now have its parent completion received immediately after application. The parent clears the child identity/digest and advances its phase only if the child helper returns true.

The work remains inside [`EntryReplay._commit`](https://github.com/nashspence/riverhog/blob/9a2b7e10557a2df78b2f8f8e1ec65eeb50b9e2f6/packages/riverhog-provenance/src/riverhog_provenance/_entry_replay.py#L2300): begin the existing owner transaction, fence the exact incoming snapshot, apply the child and verify completion, publish the parent checkpoint, and commit. Any exception rolls the transaction back. Neither completion helper commits or rolls back independently.

[`EntryPreparation._complete_applied`](https://github.com/nashspence/riverhog/blob/9a2b7e10557a2df78b2f8f8e1ec65eeb50b9e2f6/packages/riverhog-provenance/src/riverhog_provenance/_entry_preparation.py#L782) requires an open owner transaction and matching attempt/binding. For a completed postimage, it re-reads the durable checkpoint and current prefix and compares them with the applied return value and proposal prefix. `_read_checkpoint` repeats `_boundaries`, including admitted identity metadata and the empty changed-identity queue. This retains the detached result's checks without opening a second transaction.

[`GenericSemantics._complete_applied`](https://github.com/nashspence/riverhog/blob/9a2b7e10557a2df78b2f8f8e1ec65eeb50b9e2f6/packages/riverhog-provenance/src/riverhog_provenance/_generic_semantics.py#L2047) requires the exact attempt/binding, a positive `done` phase, durable state equal to both the returned postimage and proposal postimage, and the same prefix. [`_read_checkpoint`](https://github.com/nashspence/riverhog/blob/9a2b7e10557a2df78b2f8f8e1ec65eeb50b9e2f6/packages/riverhog-provenance/src/riverhog_provenance/_generic_semantics.py#L1486) repeats the current subject/catalog check. [`_require_no_pending`](https://github.com/nashspence/riverhog/blob/9a2b7e10557a2df78b2f8f8e1ec65eeb50b9e2f6/packages/riverhog-provenance/src/riverhog_provenance/_generic_semantics.py#L2027) checks all three pending owners: traversal frames, duplicate keys, and outputs.

The Generic subject kind used by `_next` is therefore freshly verified before it selects row admission or lifecycle. The public detached `_load` methods still reject open transactions; the newly factored private `_read_checkpoint` supplies the same reads for this owner-controlled transaction.

Unfinished and rejected children return false. A rejection therefore commits its existing cleanup/checkpoint before ordinary detached result handling reconstructs the authentic error. No error reconstruction or graph traversal is added to the completion helper.

## Capacity defect found during review and corrected

An earlier uncommitted draft enabled completion reservation whenever remaining bytes were at least `reserve + 16384`. This was insufficient: if the original next child atom required `M > 16384` bytes and the optional reserve was `R`, a remaining allowance of `M + R - 1` admitted the original child but left only `M - 1` after reserving completion. Entry source-body admission was a concrete affected shape.

The reviewed committed [`_completion_allowance`](https://github.com/nashspence/riverhog/blob/9a2b7e10557a2df78b2f8f8e1ec65eeb50b9e2f6/packages/riverhog-provenance/src/riverhog_provenance/_entry_replay.py#L2490) fixes this optional-admission defect:

- Entry preparation is eligible only in `changes`, whose next unit does not require the source body. Its child floor is `reserve + 90 × (rows - 1)`, dominating its existing control and changed-identity byte allowance.
- Generic eligibility is restricted to `walk`, `keys`, and `outputs`; graph-row walking for derivation/specialization, graph-child phases, and rejection phases keep their original turns.
- For eligible Generic work, the child floor is `reserve + (rows - 1) × (16 × len(atom.encoded) + 8192)`. The separate completion reserve must also fit. The exact admitted canonical atom supplies the variable source width.
- If the conservative floor and completion reserve do not fit, the helper returns zero, preserving the original child row and byte allowances. No second planning attempt is made.

The byte-floor review traced every Generic meter source. Non-graph source-derived output copies and duplicate-key operations are bounded by the admitted atom's encoding; stack mutations cost 512 metered bytes each. Historical projections supply bounded UUID/type/timestamp/lifecycle metadata under the existing admitted-workspace contract. Key cleanup charges `key length + 512`; successful output cleanup charges `2 × key length + 512`. The chosen per-step floor conservatively covers these sources. Graph certificate and handoff work is excluded from this optional path.

Fusion reserves one parent row step before the single reduced child plan. A parent budget of one therefore retains its existing seam. Other child families are unchanged. The reviewer requested targeted Entry-body and large-first-key controls from the implementation owner; their execution results must be taken from the owner's receipts, not inferred from this source review.

## Integration boundary

The original review is tied to the exact committed bytes above. It supplies no observed wall-clock result. The final unchanged five-case Core/Native observer was subsequently executed after the root agent received the full publication original; its separate final-source receipt is documented in `analysis.md`.

This Native scheduling repair is also separate from the rank-work conclusion in `analysis.md`. Removing repeated Core rank resets fixes the measured reset failure. Deferred graphs continue through the Native online owner, so removing those resets does not establish complete-path strict linearity; no universal impossibility of preserving history semantics is claimed.

## Final-source follow-up

The final source is commit `27f097d63efadd84125e2dd55c9271778561f214`, tree `103827ec295f1edbb3bae8287890e4f60141e62a`. The Generic and EntryPreparation owner hashes above are unchanged. `_entry_replay.py` now has SHA-256 `209bc934456417c777802e4469a9dfaec69e62652422506a78a30b1b3979b62f`.

An independent read of the exact commit-to-commit diff found one change in that owner: `_child_step` expresses Generic and EntryPreparation application/completion in separate typed branches. Eligibility still sets `receive` only for those two child classes outside admission. Each eligible branch calls its original `_apply` once, then `_complete_applied` once; admission and all other branches retain their single existing application. The same `completed` Boolean controls the same parent checkpoint transition inside the same commit fence. This typing dispatch introduces no second plan, new budget, or completion authority. The final read-only review found no new correctness issue in this change.

The later Native promotion-family proof in `native-promotion-review.md` gives an explicit superlinear logical-work family for the current general fallback. That result is distinct from this scheduling review and still is not a universal impossibility theorem for preserved history semantics.
