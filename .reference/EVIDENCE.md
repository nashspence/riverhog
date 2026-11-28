# Evidence and feasibility conclusion

## Answer to the research question

**The coherent research publisher and independent reader work, but these results do not establish a complete intended core that meets the starting target.** On verified local ext4, **11 of 18 publication observations** and **12 of 18 independent-reader observations** missed the speculative fresh-operation target. Every F16 publication missed: its maximum was **5.441 s**, against **3.932 s**. All selected payload and history bytes were recovered exactly, but correctness does not erase these misses or the demonstrated nonlinear journal-validation path. Collection-metadata, actual producer and application-authorization boundaries also remain incomplete.

Persistent-storage measured source: **`6a5441a67d197511c33a6f84507033cd6b3fe86f`**, tree `4f69eeba3a5f5062d73e79d5675f772a9e9abda9`, based on Riverhog **`60612eded1e0e4e5188c28a84697435eb969fad0`**. Only the experiment's filesystem/boundary metadata changed from the correctness/growth source `84bdcf9affa00a0c611fe2bd9c8f187aae886413`; publisher, reader, validators and frozen inputs are identical. Product paths are unchanged. [Raw ext4 observations](evidence/local-results.json), [derived summary](evidence/summary.json), [frozen exact inputs](fixtures/) and [growth counterexample](evidence/growth/evidence.json) are included. Final publication adds evidence/docs without changing measured Python files.

## Storage correction, retained explicitly

The initial series used Python's default `/tmp`, which is **tmpfs** on this host. A draft characterized storage from the repository's ext4 mount without checking the actual temporary operation directory. That was incorrect. Before publication, the actual path was checked and the complete small series was rerun with `TMPDIR=/workspace/scratch/f496214196e9/ext4-runspace`; the harness now records `df -T` for its actual temporary directory. Both the archive/output workspace and disposable semantic indexes were on ext4 in the corrected run.

The [initial tmpfs raw results](evidence/tmpfs-results.json) and [initial derived summary](evidence/tmpfs-summary.json) are retained unchanged; [the correction record](evidence/storage-correction.json) binds both raw files by SHA-256 and records the filesystem audit. Initial tmpfs timings are **not persistent-storage evidence**. Their more favorable timing cannot support a disk-performance conclusion. These sequential campaigns do not isolate a causal filesystem penalty because host scheduling, load and cache conditions were uncontrolled.

## Real-security, persistent-storage observations

Three serial observations per fixture; seconds, with **no warmup observation discarded**. Each publisher and reader is a fresh process, including startup, complete owned-resource receiving and process exit. Every command uses the existing age implementation at default scrypt log-N 18, one random operation passphrase delivered through a pipe, local ext4 synchronization and exact input selection. The publisher's working source copy and upload staging were absent before its reader started. The frozen master remains research evidence and is used by the parent output oracle after reader exit.

Timed readers received the archive/key **plus optional selected ciphertext and artifact-set digests** from publication. A separate fresh-process regression proves archive+key-only recovery, with publisher/server/client imports forbidden. Do not describe the timed argv as receipt-free.

| Fixture | N | V / E | P / M bytes | Fresh target | Publication max | Reader max | Command-sum max | Publication misses |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| f1 | 1 | 35 / 103 | 65,536 / 36,680 | 3.065750 | 4.663272 | 4.512467 | 9.175740 | 3/3 |
| f2 | 2 | 50 / 150 | 131,072 / 50,844 | 3.123470 | 4.285632 | 4.500156 | 8.785788 | 2/3 |
| f4 | 4 | 80 / 244 | 262,144 / 79,172 | 3.238910 | 3.823242 | 4.167853 | 7.991095 | 2/3 |
| f16 | 16 | 260 / 808 | 1,048,576 / 249,141 | 3.931552 | 5.440690 | 4.772474 | 9.907904 | 3/3 |
| byte4m | 1 | 35 / 103 | 4,194,304 / 36,696 | 3.144500 | 3.478335 | 3.501879 | 6.980215 | 1/3 |
| plain-f1 | 1 | 15 / 46 | 65,536 / 14,481 | 3.057626 | 2.780512 | 3.024703 | 5.805215 | 0/3 |

All 18 publication/recovery pairs were correct: 36 original child processes were received with exit 0, all selected output sizes/hashes matched an independent hashlib oracle, no extra output files appeared, and every owned observation workspace was removed. There were no timeouts. All 18 paired command sums exceed one fresh-operation target. These observations are not a comparison against the historical 70/99-second production path, whose source, boundary and conditions differ.

The target applies the linked formula to the **fixed research input definition**, with C=1 and K=1 for each fresh command. The fixture specification retains its C=0 warm template; the driver explicitly selects C=1. No warm-request measurement is claimed. Shared logical records count once and distinct required relationships separately. M is the fixed original canonical corpus/binding/collection byte encoding. Container headers, candidate indexes, ciphertext overhead, duplicate reads and repeated KDF calls do not enlarge these inputs. These transparent research definitions are not independently adopted canonical workload/limit bindings.

F16 uses the requested 16 × 65,536-byte geometry, with 19 actual canonical journals, shared late history and a complete-retained-history predecessor import. It is not claimed to be the identical approved canonical production fixture. The predecessor's retained supplemental journal is preserved. The later unselected tail lies outside the explicitly selected original prefix, with that selection recorded in every setup account.

### All raw elapsed observations

| Fixture / repeat | Publication | Independent reader | Command sum | Publication target miss |
| --- | ---: | ---: | ---: | --- |
| f1 / 1 | 4.663272 | 4.512467 | 9.175740 | yes |
| f1 / 2 | 3.967468 | 2.809888 | 6.777356 | yes |
| f1 / 3 | 3.208158 | 4.227885 | 7.436043 | yes |
| f2 / 1 | 4.285632 | 4.500156 | 8.785788 | yes |
| f2 / 2 | 3.220149 | 3.748594 | 6.968743 | yes |
| f2 / 3 | 3.106005 | 3.669758 | 6.775762 | no |
| f4 / 1 | 3.393608 | 3.274564 | 6.668171 | yes |
| f4 / 2 | 3.823242 | 4.167853 | 7.991095 | yes |
| f4 / 3 | 3.205315 | 3.349954 | 6.555268 | no |
| f16 / 1 | 4.333090 | 4.694297 | 9.027387 | yes |
| f16 / 2 | 4.504615 | 4.772474 | 9.277089 | yes |
| f16 / 3 | 5.440690 | 4.467214 | 9.907904 | yes |
| byte4m / 1 | 3.122146 | 3.144365 | 6.266511 | no |
| byte4m / 2 | 2.583821 | 2.902456 | 5.486276 | no |
| byte4m / 3 | 3.478335 | 3.501879 | 6.980215 | yes |
| plain-f1 / 1 | 2.576711 | 2.552094 | 5.128805 | no |
| plain-f1 / 2 | 2.551481 | 2.607832 | 5.159313 | no |
| plain-f1 / 3 | 2.780512 | 3.024703 | 5.805215 | no |

The command sum adds the two **complete command durations from the same observation**, not separate maxima. It excludes fixture copying, between-command source-copy removal, the parent's output oracle and harness cleanup. Raw records contain removal/oracle status and cleanup elapsed time; they do **not** individually time copying, source removal or the parent oracle. The raw boundary phrase “reported separately” refers to those outcomes/declared exclusions, not elapsed measurements of every excluded activity. No full harness end-to-end elapsed claim is made.

Publication and independent verification are separately useful operation boundaries. Whether the formula budgets them separately or together needs explicit review. This handoff supplies both and their sum, does not charge the same root twice by redefining K, and does not fit new coefficients to these observations.

## Fixed cost, marginal work and attribution

The formula assigns a 3-second fixed fresh-command allowance at K=1. At F16 its file term adds 0.800 s, provenance term 0.1068 s and byte term about 0.02475 s. The measured 5.441 s publication maximum therefore misses despite one KDF and a small byte volume. This is a diagnostic failure to establish the target, not a demonstrated lower bound or evidence that archival intent must weaken.

| F16 publication phase | Observed interval, seconds |
| --- | ---: |
| `input_index_seconds` | 0.011855–0.020877 |
| `semantic_validation_seconds` | 1.770957–1.971588 |
| `key_setup_seconds` | 1.027652–1.550789 |
| `stream_hash_encrypt_write_seconds` | 0.016511–0.019021 |
| `input_index_receiving_seconds` | 0.000245–0.000372 |
| `durable_publication_seconds` | 0.003464–0.003882 |
| Remaining process startup/import/control/output/exit/scheduling interval | 1.436344–1.867344 |

The measured function has a small additional call/control residual beyond its named child phases. The parent-minus-function interval includes startup, imports, control/output/exit and scheduling; it is not proven to be all import time. Key setup and semantic validation dominate measured function time. Stream processing and local publication synchronization were smaller in this sample. These are observations, not empirical floors or portable throughput claims.

F1/F2/F4/F16 also vary history with member count; three uncontrolled observations per case do not isolate a 50 ms/member slope. The 4 MiB case changes payload bytes at the same N/V/E, and plain-F1 versus rich-F1 changes provenance shape. Neither contrast establishes a portable coefficient. The separate long-history witness demonstrates a structural growth failure without extrapolating wall time.

For F16, the writer opened logical object streams **640 times / 2,250,040 returned bytes**: 1,297,717 selected logical bytes plus 952,323 validation reread bytes. The reader consumed 1,334,766 ciphertext bytes and made **533 validation object opens / 952,323 returned bytes**. These are application file-open/read counts, **not physical/block I/O**; they exclude inventory reads, SQLite scratch traffic and runtime imports. There is no physical-I/O or total-filesystem-traffic claim.

`process_cpu_seconds` is the inner operation's CPU delta. User/system CPU fields are cumulative child-process CPU sampled after that operation, before terminal JSON printing/exit. In F16, inner CPU was 2.340–3.133 s publication and 2.494–2.665 s reader; the cumulative sample was 3.675–4.899 s and 3.791–3.931 s respectively. Parent wall time includes the child, so adding them would double count. Peak process RSS across the ext4 series was **326,596 KiB (318.94 MiB)**. This is not an arbitrary-input memory bound.

The host exposed nine CPUs/affinity slots. There is one synchronous application worker; no application overlap, worker queues or measured parallel speedup. Filesystem cache was uncontrolled. No competing fixture/test/benchmark arms ran during these observations; dedicated-host isolation and scheduler-noise control were not established. Four-vCPU Actions admission and memory/CPU profile qualification were not performed.

A real primitive spy in a KDF1 correctness test observed one writer derivation and one cache-cleared same-process reader derivation. Production-security timing readers were fresh processes; runtime cardinality is honestly labeled source-derived. Fail-if-called witnesses establish optional-producer absence on exercised paths. Built-in research counters/phase clocks are observer work included in elapsed time, with no observer-subtracted throughput claim.

## General growth: demonstrated failure to establish conformance

| Final assertions | Scattered original frames: effective-row visits | Batched frame: visits |
| ---: | ---: | ---: |
| 1 | 1 | 1 |
| 2 | 3 | 2 |
| 4 | 10 | 4 |
| 8 | 36 | 8 |
| 16 | 136 | 16 |

Exact final materializations and every original source prefix matched the current validator in every case. The direct reducer rechecks the effective graph after each original frame: for one added assertion per frame this witness gives F(F+1)/2 work. Thus **the candidate fails the intended general linear journal-growth goal**. A successful diagnostic harness means the counterexample was reproduced; it does not mean a growth gate passed. Existing history cannot be silently repacked to erase the defect.

The shared/imported-history owner also retains repeated authenticated prefix reads and recursive reachability checks per import. No complete bound for arbitrary import graphs, independently varied structural-page counts or large metadata is established. [DESIGN.md](DESIGN.md) states these work/dependencies and the proposed incremental-validation review direction.

## Actual correctness evidence

- [32 archive/stream tests at the original core commit](evidence/core-tests.log) passed in 3.471 s. The [same 32 tests rerun on ext4 at the measured source](evidence/ext4-core-tests.log) passed in 8.763 s (10.453 s including the complete test child). They cover exact recovery, authenticated malformed streams, source mutation, missing selected history/proof, no overwrite, all-off producer absence, real KDF-call observation and uncertain resource receiving.
- [54 existing current-source journal/corpus tests](evidence/semantic-tests.log) passed in 3.68 s, with expectations unchanged and substitution scoped to the test process. Four real F1 journal materializations and all prefixes match current semantics. Seven continuation constructors were forbidden during actual full fixture validation.
- [Frozen-input reconstruction](evidence/frozen-input-verification.json) reproduced every original inventory/object hash while regenerating deterministic payload bytes. Provenance bytes remain frozen exactly.
- Five exact-input [growth witnesses](evidence/growth/evidence.json) completed with every child received. These are journal diagnostics, not complete-operation timings.
- Locked Ruff lint and formatting checks passed at the ext4 measured source. Final publication does not change any measured Python file.

## Failed attempts and unqualified work

[Development logs](evidence/development-attempts/) retain two fixture-construction errors (script import path and incorrect proof-format spelling), a test-helper age-magic length mistake and two demonstrated Dataset resource-receiving defects. All were corrected before core commit 84bdcf9a. Development-log paths are normalized to `<workspace>`; those attempts are not qualifying timings or failures of final code. Initial environment setup failed because the selected clang was absent; `CC=gcc CXX=g++ uv sync --frozen --group dev` then completed without changing product source or the lockfile. Initial style errors were repaired before final lint.

Adversarial review also fixed collection-first inventory admission, uncertain CLI publication outcomes, strict terminal counts and archive+key-only independent recovery; final regressions pass. These repairs preserve source/custody/validation checks. The tmpfs characterization error and complete ext4 rerun are separately retained above.

No new production entry-path baseline campaign, canonical Actions run, current shared profile/limit approval, full product CI, stock-age executable interoperability, remote-provider durability, power-loss, all-platform, optional-ON or 1,000+ qualification was performed. Proposed format/security integration and collection-metadata gaps remain explicit in [DESIGN.md](DESIGN.md).

The evidence supports a focused whole-core design review and rejects acceptance of this candidate unchanged. It does not establish that the starting target is impossible, justify weaker intent, authorize integration or clear #1006.
