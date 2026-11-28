# Verification and exact-source receiving

Audited product source: `60612eded1e0e4e5188c28a84697435eb969fad0`. Original correctness/growth candidate: `84bdcf9affa00a0c611fe2bd9c8f187aae886413`, tree `980cd9dc3409fe88d81dc9c8881cdd98bdb8c2da`. Ext4 measurement/repeated boundary-test source: `6a5441a67d197511c33a6f84507033cd6b3fe86f`, tree `4f69eeba3a5f5062d73e79d5675f772a9e9abda9`. Only experiment filesystem/boundary metadata changed between them. Final publication adds documentation/evidence only. Compare every measured Python-file hash in [the ext4 raw result](evidence/local-results.json); all product paths remain at the audited source.

## Reproduce the focused checkpoint

These commands run from the repository root. Use an empty task-specific scratch directory on the intended filesystem and verify its type before drawing storage conclusions. The commands below place it under the repository; that is ext4 on the measured host, but is not a portable assumption. The fixture-restoration helper creates its destination and verifies every selected byte/hash; it does not regenerate canonical provenance UUIDs/timestamps.

```bash
CC=gcc CXX=g++ uv sync --frozen --group dev
research_work=$(mktemp -d -p "$PWD" .minimal-core-research.XXXXXX)
mkdir "$research_work/tmp"
df -T "$research_work/tmp"
export TMPDIR="$research_work/tmp"

.venv/bin/python .reference/minimal_core/frozen_inputs.py restore \
  .reference/fixtures/f1 "$research_work/f1"

MINIMAL_CORE_FIXTURE="$research_work/f1" \
PYTHONPATH=.reference/minimal_core \
  .venv/bin/python -m unittest discover \
  -s .reference/minimal_core -p 'test_*.py' -v

PYTHONPATH=.reference .venv/bin/python -m minimal_core.check_validation \
  --fixture "$research_work/f1"

PYTHONPATH=.reference .venv/bin/python -m minimal_core.growth_probe \
  --output "$research_work/growth" --reuse-inputs .reference/evidence/growth

.venv/bin/ruff check .reference/minimal_core
.venv/bin/ruff format --check .reference/minimal_core
```

Actual results were **32 tests passed in 3.471 s** at the original core source, **the same 32 passed in 8.763 s on ext4** at the measured source (10.453 s including the full child process), **54 existing tests passed in 3.68 s**, four exact actual-F1 journal/prefix matches, and five completed growth witnesses. These are test timings, not product performance. Crypto/failure tests explicitly select KDF1. The 18 separate complete-operation observations use real default KDF18. The original correctness/semantic/growth diagnostics used default temporary storage; their storage scope must not be confused with the later ext4 run.

The growth witness is intentionally a negative qualification finding: its harness succeeds by reproducing the direct reducer's nonlinear repeated work. It must not be reported as a passing general growth gate.

## Reproduce small real-security observations

Restore all six exact fixtures, then run the serial driver using the same verified persistent `TMPDIR` set above. Both operation workspaces and disposable SQLite indexes follow it. The initial default-`/tmp` tmpfs series is retained separately; see [the correction](EVIDENCE.md#storage-correction-retained-explicitly). There is no warmup discard, extrapolation or 1,000+ arm.

```bash
for fixture in f1 f2 f4 f16 byte4m plain-f1; do
  .venv/bin/python .reference/minimal_core/frozen_inputs.py restore \
    ".reference/fixtures/$fixture" "$research_work/inputs/$fixture"
done

.venv/bin/python .reference/minimal_core/experiments.py \
  "$research_work/inputs" "$research_work/results.json" --repeats 3
```

The ext4 command completed with exit 0 and exact recovery in all 18 observations; **11 publication and 12 reader observations still missed the speculative target**. Each operation has a 45-second child limit. The driver waits for the actual process; a timeout kills and receives that child and records failure. Successful runs remove the publisher's working source copy before starting the independent reader, check every selected output through an independent SHA-256 oracle after reader exit, and receive workspace cleanup. A child-reported uncertain publication retains its workspace for inspection. The diagnostic harness is not a crash-recovery implementation or authority for deleting a real operator's publications.

The driver records complete-process wall time, function phases/CPU, cumulative child user/system CPU sampled before exit, RSS, application object-read counts, source-derived primitive counts, input identities, code hashes and input-construction evidence. Read counters exclude inventory reads, SQLite traffic, runtime imports and physical block/cache behavior. The master fixture remains research input/oracle; the reader does not receive its path. Timed readers receive the publisher's optional ciphertext and artifact-set digests. Command sums exclude source copying, between-command removal, parent oracle and harness cleanup; only cleanup has its own elapsed measurement.

For a direct manual invocation, pass the secret through the inherited stdin descriptor or `--secret-fd`; never put a real secret in argv. The publisher requires the explicitly selected inventory digest and a prepared operator-owned destination directory. The reader needs only the chosen archive and key. Supplying `--ciphertext-sha256` or `--artifact-set-sha256` additionally binds a known selection; neither is a server/catalog dependency. The CLI prints one terminal result, not optional progress/log output.

## Exact results exercised

| Area | Actual evidence |
| --- | --- |
| Complete semantic history | Current-source framing, predecessor, anchors, immutable identity/retractions, typed references, fork/foreign/cycle/documentary rules; 54 existing tests, unchanged expectations |
| Actual difficult fixture | Shared late journal, complete imported predecessor history, source binding proof, exact member delivery/fixity/context and binding tree; original/direct materializations and every prefix equal |
| Independent recovery | Fresh child with publisher/server/client imports forbidden; publisher source copy deleted; archive+key only; every original selected payload/provenance object recovered exactly |
| Cipher/container integrity | Wrong key, tamper, truncation, duplicate/forbidden names, authenticated missing/wrong terminal, trailing plaintext and payload fixity mismatch reject |
| Complete selected history | Missing required shared journal and imported source proof reject even with newly valid encryption and terminal |
| Original-source custody | Changed bytes after semantic validation or during streaming, and source symlinks, prevent publication |
| Durable/no-overwrite outcomes | Prior successful archives/output survive; post-link fsync or response-loss ambiguity preserves possible final publication and returns uncertainty |
| Receiving failures | Constructor failures receive opened resources; uncertain database close retains the original owner and workspace for explicit receiving retry |
| Disabled producers | Fail-if-called validation/continuation/session export/restore/logging/thread/process producers; zero calls on exercised direct all-off paths |
| Actual cryptographic work | A real hashlib.scrypt spy observes one writer derivation and one reader derivation; reader cache cleared only in the cheap correctness witness; measured readers are fresh processes |
| Input/provenance retention | Exact frozen metadata and deterministic payload recipes restore all selected lengths/digests; input setup failures and later source relationships retained |

## Deliberately unqualified

No normal production integration, complete repository CI/merge checkout, canonical all-off Actions measurement, shared runner/profile/budget approval, installed application authorization, native producer observation/authoring, stock-age executable interop, remote storage/power-loss, all-platform, optional-ON or large-collection qualification is supplied. The all-off controls reject TRUE rather than pretending optional layers are implemented.

A new representation and private semantic-adapter dependency require explicit review. The general-growth defect and collection-information extent/update gaps are unresolved. The immutable authority and key ownership of prior production publications are not changed by this reference.

The [Proffer record](proffer.json) records executed checks and these limitations. Validation and source identity do not grant acceptance or permission to integrate. The owning issue should record a finite disposition only when its authorized owner consumes the reference.
