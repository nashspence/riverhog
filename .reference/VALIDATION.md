# Validation, exact source and retained failures

## Source and conditions

Base: `3597c8a11162cfd8b737b5d8817333ec114b8fa7`. The proposed applied source/test tree is **`5f600a351747f8fd2cdcab1e1ab8c6b27db6ad43`**. [source-identity.json](evidence/source-identity.json) records all eight changed file hashes and patch SHA-256 `25a3e38418c7fd70539fe4b5b511bdc224e842e20c4d23fdf2e834a53c069f04`. Applying the patch to a fresh index of the exact base reproduced that tree exactly. The reference commit itself leaves product paths at the base.

Publication-time main `b575d19237bbba853e12748dbe13b977f09d1cb5` was inspected after it advanced from `60612eded1e0e4e5188c28a84697435eb969fad0`. Its complete tree equals the explicit base's `7edd34351b93927fa5f94d56cd3619292daf0a37`; `git diff` is empty. No rebase, repeated experiment or additional qualification is inferred from this content identity.

Checks used CPython **3.12.3**, uv **0.11.24**, and the unchanged lock SHA-256 `16b64145aa11bfbd6d2076a7a5adc783ed7d2e000237f9c31e9977ef48815f24`. The environment was installed with `uv sync --frozen --all-packages --group dev`. [Environment details](evidence/environment.json) distinguish the workspace ext4 filesystem from `/tmp` tmpfs. This is not an admitted production profile.

Final production hashes stayed constant before/after the focused package/service observations and both candidate full-path runs. The matrix predecessor has its own [source window](evidence/growth/candidate/source-window.json): its production manifest was reconstructed after execution from the unchanged three owners and recorded history guard delta, rather than captured at runtime. Catalog residual work ran during development, with the exact catalog owner/corpus and generic `summary_at` source bodies verified identical to the base. Neither is silently relabeled as a final-tree run.

## Focused first reproduction

From a clean checkout at the pinned base, with this reference's `.reference` directory available:

```bash
git apply --check .reference/proposed/terminal-reference.patch
git apply .reference/proposed/terminal-reference.patch
```

Use the locked environment for this finite owner selection. The inline wrapper binds the repository's existing qualification **numeric arithmetic** policy; it does not create a production performance approval:

```bash
PYTHONPATH=. .venv/bin/python - <<'PY'
import os
import pytest
from scripts.validation_numeric import bind_numeric_environment, qualification_numeric_policy

bind_numeric_environment(os.environ, qualification_numeric_policy())
raise SystemExit(pytest.main([
    '-q', '-o', 'junit_family=legacy',
    'packages/riverhog-provenance/tests/test_corpus_reference_anchor.py',
    'packages/riverhog-provenance/tests/test_history_reference_resolver.py',
    'packages/riverhog-provenance/tests/test_corpus_source_endpoint.py',
    'packages/riverhog-provenance/tests/test_history.py',
    'packages/riverhog-provenance/tests/test_history_snapshot_admission.py',
    'tests/unit/test_upload_terminal_reference.py',
    '-k', 'not journals_larger_than_history_validation_cache_remain_accepted',
]))
PY
```

This is a proposed combined reproduction command. The actual completed invocations below remain separate, including their failures; no single all-green service-file invocation is claimed. The archived [executed wrapper](experiments/growth_focused_tests_executed.py) preserves its original scratch-path manifest lookup and exact SHA from the logs. Use the portable inline command above rather than assuming that historical local path exists.

## Executed checks

| Check | Actual result | Scope and evidence |
| --- | --- | --- |
| Final production corpus/resolver/endpoint/generic-history package selection | **53 passed, 1 deselected**, 61.87 s pytest / 62.867 s wrapper | [Log](evidence/growth/tests/growth-package-qualified-tests.log), [XML](evidence/growth/tests/growth-package-qualified-tests.xml). Exact-address mutation, retired/replaced assertions, indexed SQL/VM/metadata bounds, endpoint and generic freshness coverage. |
| Terminal service file, last complete invocation | **4 passed, 1 failed**, 99.79 s pytest | [Log](evidence/growth/tests/growth-service-complete-tests.log). Direct endpoint/freshness checks and actual terminal fanout passed. The remaining test incorrectly expected the original actor to become non-pending after transaction failure. |
| Corrected same-original corruption/interruption/retry case | **1 passed**, 32.69 s pytest / 33.866 s wrapper | [Log](evidence/growth/tests/growth-receiving-final-tests.log), [XML](evidence/growth/tests/growth-receiving-final-tests.xml). Same actor/preimage across failures; disposable attempts received; complete raw retry and final original receiving. |
| Independent authority review | No blocker within the stated terminal-only boundary | [Review](AUTHORITY-REVIEW.md), [hash/log checks](evidence/authority-review-checks.json). **58 distinct focused cases passed across the logs**, not a rewritten all-green prior run. |
| Existing source/job/worker/CAS, certificate, Native-reader custody and pipeline receiving cases at base | **7 passed**, 72.61 s | Exact command in [authority-checks.json](evidence/authority-checks.json); [pytest log](evidence/authority-tests.log). |
| Unsafe cached-preparation counterexample at base | Expected differential in all **8 arms**, 22.832 s including setup | Four distinct faults reject normally; cached-positive bypass permits next-unit progress with the same original owner. No terminal-acceptance claim. [Raw result](evidence/prepared-cache-evidence.json). |
| Actual terminal multidimensional matrix | **11 baseline + 11 predecessor-proposal cases completed** | Exact contested common/root inputs; all Native advance counts unchanged; original readers/storage received. [Comparison](evidence/growth/matrix-comparison.json). |
| Final-source distinct-prefix mechanism | Both finite cases completed | Public snapshot resolution with explicitly admitted local source; remaining 5,380 versus 28,492 shared bytes; [result](evidence/growth/distinct-prefixes/result.json). Not a terminal or publication result. |
| Catalog residual | Both finite cases completed, 48.359/49.624 s including setup/counters | Actual index owner with synthetic maintained catalog header; collection deliberately unpublished. [Checks](evidence/catalog-residual-checks.json), [raw cases](evidence/catalog-residual.json). |
| Corrected full-path observations | **Baseline F1/F2 and final candidate F1/F2 passed** | TestClient, SQLite, encrypted in-memory store, KDF1; complete catalog/output verification and original receiving. [Comparison](evidence/full-path/received/comparison.json), [scope](FULL-PATH.md). |
| Four changed production files: strict mypy | **Passed**, 22.011 s | [Command and before/after hashes](evidence/mypy.json). |
| New-module ownership and shared-package direction | **2 passed**, 3.36 s pytest | [Command and before/after hashes](evidence/ownership.json), [log](evidence/ownership.log). |
| All eight changed files: locked Ruff and formatting | **Passed**, 8 files already formatted | [Exact commands/results](evidence/final-ruff.json). |
| Patch reproduction | **Matched exact applied tree** | Fresh base index, `git apply --cached --check`, apply and tree comparison; [identity](evidence/source-identity.json). |

The exact full-path parent commands, working directory and archived executing observer hashes are recorded in [commands.json](evidence/full-path/commands.json). Those commands launch F1 then F2 and stop on failure; the initial failed attempt therefore contains only F1.

The larger-than-cache case was deselected from the final 53-case package invocation because it had already passed in the earlier pre-guard package run. That earlier source window is retained; it is not promoted to a final-source result. No full matrix or successful expensive case was repeated merely to improve timing or erase a provenance defect.

Final terminal fanout uses a **9,461-byte** common journal: one and four roots both return **18,922 bytes in two reads**. Every documentary point records three catalog statements and two corpus metadata queries. This exact final-source witness is distinct from the predecessor matrix's 9,471-byte fixture.

## Failed attempts and observer limitations remain evidence

| Attempt | Retained outcome and correction |
| --- | --- |
| First candidate matrix observer initialization | Growth declaration composition saw already-monkeypatched metadata functions; import failed before a case result. Owner registration was moved before instrumentation. [Failure log](evidence/growth/candidate/instrumentation-import-failure.log). |
| Initial package invocation | 49 cases passed but a `record_property`/xunit2 warning failed the growth test under warning-as-error. Subsequent focused invocations use legacy XML. |
| Next package growth invocation | 17 passed, 1 failed because the owned numeric policy identity was not bound. The later wrapper calls existing `bind_numeric_environment`; no new limits were invented. |
| Initial service authority expectation | The test incorrectly required rejection of an otherwise valid opaque job revision selected before admission. It now distinguishes current admission from a revision change during lookup, which must reject. |
| Two service setup attempts | Fixture artifact identity and the final staging cursor turn were incorrectly assumed. They failed before the intended terminal assertions; the maintained identity and finite staging protocol were used. |
| Service interruption expectation | The test incorrectly treated transaction-body failure as permission to drop the pending original actor. It was corrected to preserve the same original/preimage through failure and retry. The failed invocation remains failed. |
| First catalog observer | Real index work completed, but the probe watched the wrong currentness seam and failed its assertion. Corrected cases observe `_SealedSource.verify_current`. No unsaved first-attempt byte counts are reconstructed. [Failure log](evidence/catalog-probe-first-attempt-failure.log). |
| First full-path baseline F1 | Full output verification passed, but one completed physical slot remained after close. **Failed/incomplete receiving**; no F2 followed that attempt. The corrected boundary uses the existing receiving helper, with actual original completion observed in candidate F2. [Raw failed result](evidence/full-path/baseline-f1.json). |
| Corrected baseline F2 observer hash | Executed archived v1, while a later on-disk hash during imports saw an observer edit. Product/fixture hashes were stable. The erratum is preserved; candidate observers were frozen and hashed before/after. |

All eight focused test invocation logs/XML are retained in [the test evidence directory](evidence/growth/tests/). Their result codes are not replaced by the eventual union of passing cases. The [initial exploratory base case](evidence/growth/exploratory/evidence.json) is retained separately from the matched matrix. Raw record paths identify the execution workspace; repository-relative links provide the packaged copies. Runtime databases, private fixture configuration, Native snapshots and failed-workspace contents are intentionally not part of the published reference.

For optional finite replay, [replay_terminal_matrix.py](experiments/replay_terminal_matrix.py) conditionally registers the new owner and asserts that core/history imports belong to the selected checkout. This prepared helper did not generate the recorded observations. From the intended base or applied checkout, use `--output <new-directory> --reuse-inputs <reference>/.reference/evidence/growth/inputs --cases base roots4`; it reuses the contested bytes exactly. The exact executed baseline and candidate runners remain separately archived. Reconstructing the intermediate proposal requires replacing only the final `history.py` with the documented predecessor, and retains the source-manifest limitation above.

## Qualification not performed

There is no current admitted complete-operation production budget/profile verdict, new normal-scrypt18 PostgreSQL/filesystem latency comparison, complete required CI/merge-checkout qualification, installed offline-recovery run, broad optional-mode matrix, large trial, or F4 run. The reference introduces no format/KDF change and uses unchanged normal-security measurements only as external context. Distinct prefixes, catalog shared bytes, recursive import/page costs and seal/finalizer grant contracts remain unresolved. Required production acceptance is **unqualified**, not passed or a fabricated budget miss.

Proffer validates the handoff record rather than the truth or integration authority of these claims. Publication/tree verification is recorded in the owning issue after publication, outside the reference commit, as the contract requires.
