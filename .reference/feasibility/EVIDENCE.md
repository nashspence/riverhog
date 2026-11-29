# Feasibility evidence and boundaries

This reference responds to [comment 7255623750](https://github.com/nashspence/riverhog/issues/991#issuecomment-7255623750). Start with [the decision](../HANDOFF.md). It retains the accepted Native/upload/catalog boundary and the prior source patch unchanged. It adds research and two bounded observations; it does not implement the proposed replacement algorithm.

## Exact source and provenance

Observed candidate `52d10ef9bc62f51500fdf4cf43a5828667e1e824`, tree `eeb62670c872d6a94762a1e4cbc5b220344d9a91`; all 2,587 tracked source identities remained unchanged. Reference parent `654ccdde392881261583ee6c8903231b4e2c4a97` carries the unchanged 36-file patch and its original manifest. The reference product tree itself remains the parent's tree outside `.reference`. Inspected main remains `3df618a29aa85fdee07a7825dca88e7ca126429e`. The distinction is intentional: these observations do not qualify current main.

CPython 3.12.3, SQLite 3.45.1 and the frozen repository dependency environment were used. [SOURCES.json](SOURCES.json) pins source, observers, Proffer and dependency lock. Primary papers and exact theorem locations are in [LITERATURE.md](LITERATURE.md) and [LITERATURE-SOURCES.json](LITERATURE-SOURCES.json).

## What ran

| Observation | Result and scope |
| --- | --- |
| Actual-origin attempt01 | Failed fixture setup after a real leaf publication: the maintained in-memory archive store reused its fixed prefix on middle's first payload. This happened before middle history imports. Original owners and child exit were received; the failure is retained. |
| Actual-origin attempt02 | Passed after selecting distinct existing fixture prefixes. Three archives / four own members finalized; real source proofs and both extents verified from fresh encrypted custody; four early receipts unchanged; original owners and child exit received. One 360-second observer envelope, at most 240 seconds per publication, unchanged test scrypt work factor 1. Observed 128.4 seconds is diagnostic. No third attempt. |
| Q attempt01 | Passed as a limited access-path/semantic discriminator: 37 actual Fact / 61 Key rows copied into scratch SQLite; twenty absent keys cost 5,308→254 VM steps and one present context key 314→29 under the same prospective query, with identical results. Two maintained Native sources/four prefixes checked effective local/external alias behavior and original documentary retention. This is not a product before/after run or PostgreSQL qualification. |

The reduction's general geometry is a source-derived argument, not extrapolation from the three-archive instance. The actual-origin run has no causal input-history output. The Q point controls inject an allowed-root Boolean to isolate the need for a membership gate; they do not execute the new root-set membership implementation. The portable full composite index is proposed; only the specialized literal-query partial-index access path was measured. Reports retain exact SQL, VM counts, logical field bytes and limitations.

## Inspect without extracting

[evidence.tar.xz](evidence.tar.xz) contains **82 files / 4,360,891 uncompressed bytes**, including each curator's manifest. Compressed size: **230,900 bytes**; SHA-256:

`fabcfbeca5397e3c516273d3b40fbeb09b74201bbec429a79e60c57886156989`

[evidence-manifest.json](evidence-manifest.json) lists every path, byte length and hash. The bundle includes original observers, input journals, source proofs/structures, row exports and process/source receipts. Runtime configuration, credentials, databases and transient workspaces are excluded. The parent archive's 945 files are not repeated; its original evidence and limitations remain pinned at `654ccdde392881261583ee6c8903231b4e2c4a97`.

Run with a checkout of the pinned Proffer commit `2ce5e15c3191fcdc2be70213c0170f57c852a883`:

```sh
python .reference/feasibility/verify_reference.py --proffer /path/to/proffer
```

The verifier stream-checks every new evidence member, checks report copies and immutable parent carriers, reconstructs the candidate with a private Git index, verifies all 36 candidate file hashes, and validates the handoff schema. It does not extract evidence, run product code or establish acceptance. [verification.json](verification.json) records this check.

## Deliberate limits

The proposed visited-traversal/incidence-first implementation and its new sparse/shared/dense/zero controls are not executed product changes. The universal input-plus-public-output gate remains unresolved; the declared private-work allowance is a maintainer decision, not permission inferred from research. Existing Q remains an avoidable failure; existing U is unproved. Full CI, tested-merge/current-main qualification, live PostgreSQL, installed independent recovery, normal-KDF production budgets, large-count campaigns and latency/grant work remain held. Earlier 70/43/12 test results and publication results are retained parent evidence, not rerun or requalified here.
