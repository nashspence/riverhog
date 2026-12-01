# Independent review: cold custody yield versus stage exhaustion

## Outcome and source boundary

The reviewed product change fixes a real distinction in the fixed finalization
pipeline: selecting an artifact that still lacks its original custody receipt
does not permit later catalog stages to run merely because that artifact's
bounded preparation turn returned `False`. A later fresh, claim-fenced selection
must establish that no missing receipt remains.

No correctness defect was found in the stable diff. This is a read-only review,
not a test execution receipt. The implementation owner runs the focused controls;
their actual original exits and source inventories remain authoritative for
execution claims. No product or test files were modified by this reviewer, and
the prior semantic reports and `semantics/final-index.json` remain unchanged.

The first version of this source review is preserved byte-for-byte as
`evidence/cold-custody-stage-review-initial.md`, SHA-256
`9dcefb3b27a21415906a2cf233eb84ad949e056d5f897bee3c3d5b42bad0c5af`.
Subsequent controls exposed a missing retirement-driving dependency in the
direct test loops. The revised driver and its exact source hashes are reviewed
below; the two product files are unchanged.

The reviewed working-tree diff is based on commit
`27f097d63efadd84125e2dd55c9271778561f214`, tree
`103827ec295f1edbb3bae8287890e4f60141e62a`. The binary Git diff restricted to the
two product files has SHA-256
`4faa24af68134d336512205bb321f0318a19825afd2fa1ae50ab3db8571c77d1`.
Paths below are relative to the Riverhog checkout.

| Reviewed file | SHA-256 |
|---|---|
| `riverhog/src/riverhog_core/services/archive_finalization_pipeline.py` | `de1d916f3b8bfd4a780a5b6890c372b02f8332bc16b2922cb16eda69730d0741` |
| `riverhog/src/riverhog_core/services/collection_uploads.py` | `f2f1de3c469efe3af566600236758b6bcafad94259f603956a968ddf09a70921` |
| `tests/unit/test_collection_finalization_plan.py` | `8c4aafe6ab4e1095ebcaf184c48f700011e13f72ecd44dc7887cd3ebbad4e3aa` |
| `tests/unit/test_archive_finalizer_registration.py` | `d01caf5ca3c870727aca7dd9ed2ad42db899364bf284e30cd3004de4c708433b` |
| `tests/unit/test_finalization_custody_yield.py` | `0683b5180780488ab7b638e82c85ffc89e07f3c1f575851e8efdcce18f94475f` |

## Why this is a product boundary

The original canonical test
`test_retired_parent_can_receive_only_its_original_workflow_reply` fails during
its cold `_until(... catalog_phase == "terminal")` setup, before its intended
lost-workflow-reply assertion. The clean baseline receipt
`evidence/baseline-registration-custody/result.json` records the same
`RuntimeError("catalog publication requires original artifact custody")` at
commit `4a6a863e556f93e505728e21d8e6e2b9dc01190b`, original exit 1, no timeout,
and unchanged source. That establishes a preexisting failure; it does not
qualify integration-main runtime merely because its test/helper files match.

Original custody is not an admission prerequisite that this test forgot to
supply. At the reviewed base, `collection_uploads.py:7532–7555` requires only a
closed, nonempty planner and complete payload seals for finalization readiness.
The direct claim path at `3690–3721` and maintained due-registration path at
`3872–3914` add no artifact-custody predicate. The fixed plan includes custody
before catalog projection, and `_select_finalization_custody` at `4063–4088`
deliberately selects an artifact whose `custody_receipt_json` is missing.

The existing source chain is:

1. `upload_primary_facts.py:623–630` defines `None` as finishing a bounded
   scheduling turn without advancing the member cursor. Source preparation can
   commit one preparation atom and return `None` at `993–1007`; capacity refusal
   also has a received yielding path.
2. `_select_artifact_custody` propagates that result, and
   `archive_artifact_custody.py:115–119` returns a received `False` result when no
   immediate custody step is selectable.
3. The prior pipeline treated every child `False` as permission to advance to
   later stages (`archive_finalization_pipeline.py:89–97` at the base).
4. The catalog projection's original-custody guard correctly rejected the
   missing receipt (`collection_uploads.py:5727–5729`).

Priming custody before the canonical test would avoid that source path. It may
be useful as a separately scoped receiving diagnostic, but would not repair the
product boundary. The reviewed change preserves the canonical cold setup and
fixes the product distinction instead.

## Product behavior and original ownership

`ArchiveFinalizationStagePlan` now has immutable
`continue_when_idle=False`. Its `fixed()` constructor explicitly sets that flag
to `True`, preserving the existing behavior of fixed stages. The repository
search found custody as the only production dynamic-stage construction; other
direct constructors are pipeline controls in tests.

After a selected child returns, the pipeline first retains its existing
`has_pending` check. It then caches and returns the child's actual Boolean if
the child progressed **or** if the stage does not permit idle fallthrough.
Consequently a selected custody child that yielded or received a capacity
refusal finishes this workflow turn with `False`. It does not claim progress,
declare the graph or custody complete, or start a later metadata child.

On this path `_original`, `_selected_create`, and `_index` remain retained, just
as they already did for a progressing child. A repeated call on the same
pipeline returns its cached `False`; it does not reselect the artifact or
re-advance the child. After the workflow result is received, a fresh workflow
turn performs the selector again. Only that selector's fresh absence result
allows the dynamic custody stage to be skipped.

The selector continues to check the exact workflow claim and current missing
receipt rows in its existing catalog session. No new unguarded readiness bit,
stored absence claim, row write, additional SQL query, or receipt substitute is
introduced. Catalog projection retains all its original receipt validation and
byte-preserving publication checks.

### Maintained admission wrapping

`_finalization_owner.gated` previously rebuilt a stage using only its wrapped
selector. That would have lost any stage-specific disposition. The reviewed
change uses `dataclasses.replace(stage, select=...)`, preserving the immutable
`continue_when_idle` field while retaining the exact existing admission wrapper.
Thus both the direct claim path and the maintained scheduled path receive the
same custody barrier.

### Lost feedback, claim changes, and terminal drainage

`ArchiveFinalizerProgress` already distinguishes `False` from an unavailable
result using `is None` checks. After the pipeline returns `False`, its progress
owner retains that exact result until the original workflow callback returns.
An acknowledgement failure leaves the same progress owner pending. Retrying
feedback invokes its original receiver without calling the pipeline or child
again. The new product branch fits this existing ownership protocol; it does
not require a fabricated `True` result to keep the original alive.

The change adds no alternative claim or terminal authority. Fresh selection
still uses the current claim. Existing retained feedback can be received after
a claim or gate change under the existing registry rules, without applying the
old claim to fresh work. Terminal drainage still delegates to the retained
original child and prevents subsequent forward advancement after drainage.
The `False` result does not authorize disposal, provider closure, or publication.

## Control review

The canonical registration test remains cold and reaches its intended terminal
boundary through actual owners. It now additionally captures the authentic
staged custody receipt before retirement and checks that the published
`CollectionArtifactRecord` contains exactly those bytes after the original
publication transition. It never installs a synthetic receipt or bypasses the
projection guard.

The shared `_until` driver still executes at most 256 owner turns. It now accepts
an actual Boolean result, including a received `False`, while still requiring
that the owner has no pending work after the call. The final readiness predicate
and all downstream receiving assertions remain. This accommodates the newly
correct yielding behavior without extending the turn bound or any product
work allowance. After a received `False`, the revised direct driver also performs
one bounded turn of the existing primary-retirement owner, as detailed below.

The new `test_finalization_custody_yield.py` controls are substantive source-level
checks of the affected obligations:

- The complete cold plan is exercised both directly and through the actual
  `OriginalFinalizationAdmission` wrapper. It requires a real `False` yield,
  retains the same original on cached-result replay, and asserts that catalog
  projection is never constructed while any receipt is absent.
- Fresh exhaustion is checked after real receipts exist, then the workflow claim
  is replaced and the old selector must reject. The eventual publication must
  preserve the exact original receipt bytes.
- A real cold selected custody child is driven through the registry and physical
  receiving path. Lost workflow feedback retains the original `False` result.
  Replacement claims and a closed gate cannot cause new construction or child
  advancement during acknowledgement retry; the test forbids those calls and
  checks the unchanged claim snapshot.
- The closed-gate arm exercises terminal drainage and checks that forward work
  is subsequently fenced while the original identity remains retained.

These controls were read, not executed by this reviewer. Their outcome must be
taken from the implementation owner's original command receipts. The two-file
product change does not itself requalify the earlier publication deadline,
next-generation or independent-recovery gates, and does not alter the separately
proved Native fallback complexity limit.

## Follow-up: the direct driver must also receive bounded retirement

The first development controls are retained at
`evidence/rank/cold-custody/controls-01`: three cold cases exhausted the unchanged
256-turn bound, while both original `False`-feedback cases passed. Its original
exit is 1, with no watchdog timeout and unchanged source. This is a failed
original, not a passing qualification inferred from the source review.

The separate bounded diagnostic at `diagnostic-02` also retained its failed
original. Its `returns.jsonl` contains 217 `None` returns from
`UploadPrimaryFacts._registered_index` at line 548: the branch refusing a pending
job that is no longer in a live state. This reviewer independently counted those
records. The barrier prevented premature catalog projection; the direct driver
then repeatedly encountered the pending retirement instead of running the
separate retirement owner.

The actual source explains the dependency:

- `collection_uploads.py:5327–5335` retires derived primary preparation before
  recording complete current provenance closure.
- `upload_primary_facts.py:1122–1143` first receives/closes local originals, then
  stages bounded namespace retirement. It does not perform all physical
  retirement inline.
- `_registered_index` at `544–548` correctly refuses to open or adopt a pending
  non-live job. A later custody preparation must wait until the existing
  retirement owner finishes that original job.
- The maintained `process_due_finalizations` at
  `collection_uploads.py:3635–3661` admits bounded primary retirement once per
  call, alternating its opportunity before and after forward work.
  `process_due_archive_uploads` at `3623–3629` performs receiving-only retirement
  coordination. The direct `_until` and new cold loops had not driven that
  separate coordinator.

The revised `_retire_primary_turn` mirrors this existing dependency without
altering any product policy. It calls
`service._primary_facts_retirement.advance(limit=1)`, joins the actual admitted
physical workers outside SQL, checks their original returned results, then calls
the same owner's `advance(limit=1, admit=False)` to receive without admitting
fresh retirement. It asserts that no physical slot remains afterward. The
helper runs at most once after each received `False` within the existing
256-iteration driver; it does not run an unbounded drain loop.

The default retirement byte allowance and all metadata/resource admissions stay
unchanged. The driver does not delete job rows or workspace files, adopt another
owner's namespace, reopen a retiring index, fabricate receipt bytes, or prime
artifact custody. Actual disposal, currentness checks, original joining, and
resource receiving remain owned by the existing retirement implementation.
The test still requires genuine cold custody yields and exact receipt
publication; its additional snapshots retain job phase, owner identity,
construction/epoch comparisons, local-index state, and primary metrics.

This distinction is confined to direct test driving. It does not add another
retirement call to the product scheduler, change its alternation or cadence, or
waive the original failed control. The fresh execution after this driver change
must be assessed from its separately received original receipt.
