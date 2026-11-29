# Custody and compact query decision reference

This is a focused Proffer response to [integration comment 7261530756](https://github.com/nashspence/riverhog/issues/991#issuecomment-7261530756). Start with [the coordinated decision](custody-query/DECISION.md), then inspect the custody contract, query contract, and preserved publication failure linked there.

All additions are under `.reference/`, on unchanged Riverhog `3df618a29aa85fdee07a7825dca88e7ca126429e`. This reference proposes protected decisions and records finite observations. It is not a product patch, integration acceptance, a format approval, or a complete-operation qualification.

The earlier accepted compact evidence remains available at [reference 53187cec](https://github.com/nashspence/riverhog/tree/53187cec7f09516263a0ceb22043c51c39bce245/.reference). The new reference preserves that result and its failures; it does not repeat the old expanded-cell comparison as new execution evidence.

Run the offline integrity check with the pinned Proffer checkout:

```bash
python .reference/custody-query/verify.py --proffer /path/to/proffer-at-2ce5e15c3191fcdc2be70213c0170f57c852a883
```

This reads the evidence archive without extracting it, checks every retained file, checks every original product file and exposed research source, and validates `.reference/proffer.json`. It does not rerun an experiment or establish the truth of an experiment's claims. Exact commands, frozen observers, unsuccessful attempts, and original child receipts are retained inside the evidence archive.

The evidence archive uses these prefixes for the original research directories:

| Archive prefix | Original research directory | Contents |
| --- | --- | --- |
| `custody/` | `research-custody-commitment/` | Typed banks, frozen receipt/witness programs, complete and failed comparisons, exact proposed wire contract |
| `query/` | `research-query-plan/` | Frozen compact query programs, currentness/continuation controls, complete artifact/support observations, token-hash curation records |
| `publication/` | `research-publication-close/` | Frozen prelaunch plan and sole corrected real run, failure receipts and qualified read-only postmortem |
| `review/` | Supplemental source review | Independent custody/query code findings |
| `context/` | `research-next/` and coordinated decision | Controlling comment, unchanged source inventory, environment and primary research |

The exposed Python files are byte-identical review copies. Their complete frozen sibling modules and original commands live in the archive. Do not infer a runnable installed product from one exposed file.
