# Validation, failed observations and limits

## Source identities

The actual-owner matrices, complete-publication pair and final 22-case authority qualification ran against frozen local commit `1c88ccf894c2effab77debf2bbaf87fc54d2f8c5`, tree `86a32bc0a501ceeda9f35ecd85dfcabe84433a6b`, parent requested base `6ad23dfc45831d6d4a412a46faa5c786f6d86e92`. Their receipts contain source, observer and input identities before/after and original receiving. These are the observations supporting the quantitative claims.

The final proposed patch reconstructs local commit `bbd17e58fce3cb981b881054aea6f6044d9d1c56`, tree `b7b8d0e82c4e5acafa34cdaa2237b84163f77ede`, from the same requested base. It differs from the frozen observed tree in exactly one file: `tests/fixtures/state/v1_0001/riverhog.postgresql.sql`. Twenty-five lines regain the trailing spaces emitted by the existing migration authority. Removing line-end whitespace makes the two files identical; every production Python, migration, test Python and observer byte is unchanged. The original exact-fixture failure and corrected three-case pass are retained. Full publication was not repeated to measure this non-executing fixture correction. Do not relabel the original runs as executions of the final tree.

`SOURCES.json` carries both source manifests. `catalog-facts-fixture-correction.json` and `catalog-final-patch-verification.json` in the evidence archive prove the one-file scope and exact patch reconstruction. A fresh temporary Git index applied the final full-index patch to the requested base and produced exactly `b7b8d0e8…`. The observed patch and its earlier reconstruction receipt are also retained. Migration-owned SQL intentionally contains trailing spaces; these are required by the exact conformance test rather than an unnoticed formatting change.

## Environment

Repository-pinned CPython **3.12.3**, uv **0.11.24**, frozen complete workspace/dev dependencies and lock SHA256 `16b64145aa11bfbd6d2076a7a5adc783ed7d2e000237f9c31e9977ef48815f24`. Source roots and compiled retained-resource identity are recorded by the owner observers. Source-owned qualification numeric settings are explicit in the qualification and probe launch receipts.

`mise` was unavailable. The exact lint components ran with the pinned environment; the literal `make lint` wrapper did not run. Full publication used diagnostic **KDF1** (`n=2,r=8,p=1`), SQLite, in-process TestClient HTTP and an encrypted in-memory store. Finite deadlines were not expanded. Timings below are incidental validation diagnostics, not production budget or normal-security latency measurements.

## Completed checks

| Check | Result | Scope and record |
| --- | --- | --- |
| Final source-authority/provider/package/custody cases | **22 passed, 195.13 s** | Frozen observed tree; `catalog-authority-final-qualification.{json,xml,log}` and `catalog_authority_qualification.py`. |
| Shared-import catalog owner matrix | **4 baseline + 4 candidate cases passed** | Members, import fanout and text width; exact all-nine-table oracle and original receiving; `research-catalog/`. |
| Additional actual catalog owner matrix | **3 baseline + 3 candidate cases passed** | Current source entries, distinct selected prefixes and recursive ancestry; exact public output/currentness/receiving; `research-catalog-extended/`. |
| Actual relevance catalog owner matrix | **6 baseline + 6 candidate cases passed** | State chains, unrelated rows, zero added causal steps, shared attachments and wide hints; exact scopes and all-nine-table output; `research-relevance/paired-final-evidence.json`. |
| Complete destination publication | **Baseline01, baseline02 and candidate01 completed** | Final comparison is baseline02 versus candidate01; baseline02 adds missing Native counters. Real encrypted destination publication, post-scratch archive reader, original receiving and child exit; `research-publication/full-path/`. |
| Default generic relevance/hint replay | **Passed** | Same-source scope equality, hint-read separation and original summary/closure receiving; `research-relevance/generic-hint-replay.json`. |
| Generic historical external-State case | **1 passed** | Post-freeze retained generic path; record in relevance final evidence. |
| Ruff check / format check | **Passed / 2,111 files already formatted** | Final Python source, before SQL fixture-only correction; `catalog-facts-ruff-final.log`, `catalog-facts-format-final.log`. |
| Strict repository mypy | **Passed, exit 0** | `.venv/bin/python scripts/run_mypy.py`; final log empty on success. |
| REUSE license lint | **Passed; 2,436/2,436 files compliant** | Product candidate before fixture-only whitespace correction; `catalog-facts-license-final.log`. |
| Broader focused policy/correctness batch | **179 passed, 4 failed, 1,554.66 s** | Original result preserved; failures classified below. This batch is not reported as a clean aggregate pass. |
| Three affected FTP tests, baseline ambient proxy | **3 failed, 71 deselected** | Independently reproduces unchanged environment failure; exact baseline module origins/hashes recorded. |
| Same three FTP tests, candidate without proxy variables in that subprocess | **3 passed, 71 deselected** | No dependency, production, test or persistent environment change. |
| Final exact SQL fixture and adjacent migration-authority checks | **3 passed, 1.91 s** | Corrected fixture bytes match final tree; production/migration bytes unchanged. |
| Proffer contract unit suite | **3 passed** | Pinned Proffer `2ce5e15c3191fcdc2be70213c0170f57c852a883`; handoff/publication records separately validated. |

The nine-file broader command was:

```sh
.venv/bin/python -m pytest -q   tests/unit/test_workspace_boundaries.py   tests/unit/test_public_interface_parity.py   tests/unit/test_contract_freeze.py   tests/unit/test_catalog_db.py   tests/unit/test_state_v1_fixtures.py   tests/unit/test_canonical_discovery_index.py   tests/unit/test_member_history_discovery.py   tests/unit/test_canonical_selected_prefix.py   tests/unit/test_provenance_binding.py   --junitxml=../catalog-facts-policy-correctness.xml
```

It was launched from the working candidate before the local freeze commit was recorded; it did not have the independent pre/post source receipt of the final authority/probe runs. Its result is diagnostic corroboration, with this provenance limitation retained.

### Four broader failures and their resolution

Three failures were the FTP-client variants of transport configuration, explicit remote-cleartext opt-in and scoped opt-in. The unchanged FTP constructor builds `httpx.Client` with ambient proxy handling. This workspace supplies a SOCKS proxy while the frozen dependencies lack `socksio`, so construction raises before the test's assertions. All three fail on exact requested-base imports with matching FTP/HTTP contracts/HTTPX/test hashes, then pass on the frozen candidate with proxy variables removed only from that diagnostic subprocess. `catalog-facts-policy-ftp-diagnostic.json` names the logs, source hashes and `ftp-transport-policy-check.py`. No repository policy, security check or dependency was weakened.

The fourth failure was `test_riverhog_postgresql_fixture_is_the_exact_current_migration_authority`. Earlier whitespace cleanup had stripped 25 line endings from the generated SQL fixture while migration-owned `POSTGRESQL_DDL` retained them. The final fixture restores the exact authority byte sequence. The corrected exact-fixture test, Stove0 exact-fixture test and migration-owned-DDL dependency check all pass. This is a real candidate fixture defect, preserved and fixed; it is not grouped with the environmental failures.

## Authority and adverse paths actually exercised

The 22-case receipt covers changed full source/job/contract, wide integer controls beyond JSON's exact numeric domain, warm-query mutation detected by a final fence, current-source rejection without losing committed support, retry on the same original actor, rollback versus committed lost acknowledgement, duplicate advancement returning the prior operation, cache eviction and a later member transaction without reopening the shared source, original Native/closure/lease receiving, historical selected-prefix cycle obligations and incomplete snapshot headers. The default mutable-provider branch retains fresh reads. The full publication receiving helper is explicitly a no-op because the original slots/workers were already received; it is not credited with repairing cleanup.

## Preserved development and failed observations

- The first full-path input setup hid the unchanged compiled `retained_resource._native` dependency by overriding every package source path. Setup failed before publication. The failed observer/log are retained; the corrected setup excludes only that compiled dependency.
- Extended input preparation first used a nonexistent `MemberHistoryDocument.from_mapping`. The saved failed observer and log remain; the corrected preparation uses the real Native/archive parsing APIs. Neither final catalog arm needed a rerun.
- Two relevance-oracle development runs omitted necessary SQLAlchemy flushes before snapshot/completion operations. They are observer setup failures, not failed product results. Their logs and synthetic sources remain. Intermediate scripts overwritten during development are not falsely reconstructed as exact failed revisions.
- A generic-hint comparison initially confused tuples with JSON lists; its failure and corrected exact-scope comparison remain.
- An unnecessary duplicate of the fourth initial baseline relevance case was run after its still-running predecessor was misread across conversation compaction. Both observations and sources remain; the duplicate is excluded from the final paired result.
- Initial growth invocations without source-owned numeric configuration, early Ruff/type findings, the first provider identity integer bug and the old bare-sealed synthetic catalog fixture are retained as development history. Final explicit-environment and real-owner checks supersede those observations, without erasing them.

`research-relevance/SUPPLEMENTAL_ARTIFACTS.md` specifies which failed logs and intermediate sources exist. Evidence curation excludes test service configuration, credentials and runtime custody databases; every included file has its exact size/hash in `evidence-manifest.json`.

## Unqualified work

No full unit suite, installed distribution/recovery command, live PostgreSQL qualification, container build, Linux qualification suite, candidate merge checkout or required production Actions acceptance is claimed. This is a reference-only commit with the product proposal inside a patch; a green reference artifact does not qualify integration.

No normal-security latency campaign, three-observation approved production budget, large ancestry/dependency-density trial, page-capacity-boundary trial or general arbitrary-DAG growth proof was run. The finite old/new work counters and exact correctness comparison do not close #1007. Cold-prefix replay, repeated history/set/cycle work and documentary incidence remain explicit in `GROWTH.md`. These are the blockers to resuming the next latency work.
