# Compact batch discovery reference

This is a non-authoritative research handoff for [Riverhog #991, comment 7258948101](https://github.com/nashspence/riverhog/issues/991#issuecomment-7258948101), based on qualified main `3df618a29aa85fdee07a7825dca88e7ca126429e`. All additions are under `.reference/`; product sources are unchanged. The earlier nonlinear allowance is withdrawn and is not requested here.

Start with [the coordinated decision](compact-batch/DECISION.md), then inspect the compact compiler and its finite evidence. The recommendation is to continue a semantics-preserving compact catalog within existing owners, while explicitly resolving proof/transfer reuse, the later-generation early-custody commitment, and the unsuccessful real-publication gate. This reference is not an integrated product patch or acceptance claim.

The source-fact compiler seals before any expanded oracle cells exist. Its ordinary one/two-group comparisons and independent single-scope queries preserve the maintained policy on the supplied finite banks. The real generic processing experiment obtained six early custody receipts and a sealed completion, but timed out before destination publication. It did not establish fresh archive-only verification or complete original receiving. Do not use its staged bank as published archive authority.

| Artifact | Purpose |
| --- | --- |
| [DECISION.md](compact-batch/DECISION.md) | Integrated recommendation, measured boundaries, source dimensions and next integration decisions |
| [CATALOG.md](compact-batch/CATALOG.md) | Factors, all four scopes, query algorithms, complete generation identity and currentness |
| [LIFECYCLE.md](compact-batch/LIFECYCLE.md) | Authenticated source owners, proofs, transfer, custody, archive rebuild and semantic alternatives |
| [PUBLICATION.md](compact-batch/PUBLICATION.md) | Real processing attempt, failures, original receipts, exact timeout and cleanup limits |
| [CONTROLS.md](compact-batch/CONTROLS.md) | Five existing owner controls, including the preserved initial setup failure and single-case retry |
| [REVIEW.md](compact-batch/REVIEW.md) | Independent frozen-source review and remaining limits |
| [RESEARCH.md](compact-batch/RESEARCH.md) | Primary factorisation research and the precise limits of its application |
| [compact_reference.py](compact-batch/compact_reference.py) | Reviewable finite research compiler; maintained validators are reused, not replaced |
| [evidence-manifest.json](compact-batch/evidence-manifest.json) | Byte lengths and SHA-256 of every retained evidence file |
| [evidence.tar.xz](compact-batch/evidence.tar.xz) | Frozen observers, generic inputs, exact source banks, logs, counters, failures and original process receipts |
| [verify.py](compact-batch/verify.py) | Offline inventory verification, source-boundary check and pinned Proffer validation |

Run `python .reference/compact-batch/verify.py --proffer /path/to/proffer` from this checkout. It does not rerun publication, claim performance qualification or modify product state. Proffer must be at `2ce5e15c3191fcdc2be70213c0170f57c852a883` with its declared validator dependency installed. The handoff record is [proffer.json](proffer.json); the publication record belongs in the issue comment.

The earlier [owner-boundary reference](https://github.com/nashspence/riverhog/commit/654ccdde392881261583ee6c8903231b4e2c4a97) and [algorithm audit](https://github.com/nashspence/riverhog/commit/f931cd348ba2a445f8defcaf2c99a4e1fb48eae3) remain background. Their implementation and withdrawn allowance are not inherited into this tree.
