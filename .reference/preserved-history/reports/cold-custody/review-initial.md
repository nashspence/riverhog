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
| `tests/unit/test_collection_finalization_plan.py` | `cffff4f9b0872a8915db2092a29922d6fe01ef5cb38e6671f4c29bd9e016dc6a` |
| `tests/unit/test_archive_finalizer_registration.py` | `d01caf5ca3c870727aca7dd9ed2ad42db899364bf284e30cd3004de4c708433b` |
| `tests/unit/test_finalization_custody_yield.py` | `7b582569318e5b68110b8b127fbdbde2a9aecff7602a83681d7fbb4d8cd7f1e8` |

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
work allowance.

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
