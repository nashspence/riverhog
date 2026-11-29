# Evidence inventory and reproduction

Start with [HANDOFF.md](HANDOFF.md), [OWNER-CONTRACT.md](OWNER-CONTRACT.md), [WORK-DECISION.md](WORK-DECISION.md) and [VALIDATION.md](VALIDATION.md). The reports give the verdict before the raw evidence.

`evidence-manifest.json` lists every archived file's relative path, byte length and SHA-256, plus the compressed archive's identity. `evidence.tar.xz` preserves those paths under the original research directories. The reports' bare filenames refer to the corresponding directory below; they are not additional files next to this document.

| Archive directory | Contents |
| --- | --- |
| `research-coordinated-history/` | Shared Native graph/set work, exact journals/structures, frozen 70-case receipt, observer/source inventories and development outcomes |
| `research-coordinated-authority/` | Native source/currentness analysis, exact n=2/n=4 Q banks and receipts, actual causal application control and its independent baseline evidence |
| `research-coordinated-catalog/` | Eight cold catalog controls, fixed shared input variants, frozen observers, private destination journal inputs, exact nine-table exports and baseline receipts, development smoke |
| `research-coordinated-publication/` | Final twelve owner guards, complete F2 publication/verification/receiving, recovered plaintext oracle bank, exact public rows, and relevant development attempts |
| `research-coordinated-checks/` | Root frozen-source focused tests and repository-wide lint/type/license checks |

Curated manifests also identify any included fixed input bank or observer originally stored outside these directories. Paths in historical launch/receipt files preserve their original execution locations; this is provenance, not a promise that the absolute paths exist on another machine. Reproduction should bind the recorded repository/input/output arguments to local copies while keeping the named commits, source bytes and observer bytes exact.

Runtime configuration, credentials, custody stores, transient execution workspaces, SQLite database backups and bytecode are excluded. Exact public row exports, original journal/structure bytes, final bindings, hashes and process receipts are retained. The original observer programs can regenerate disposable fixture/catalog state. This archive is evidence for review, not a portable virtual-machine image.

## Reconstruct the proposed source

Use a private checkout or Git index rooted at `6ad23dfc45831d6d4a412a46faa5c786f6d86e92`, apply `proposed/coordinated-native-history.patch`, and compare its tree with `eeb62670c872d6a94762a1e4cbc5b220344d9a91`. Check all 36 file hashes against `SOURCES.json`. The local observed commit is `52d10ef9bc62f51500fdf4cf43a5828667e1e824`; the patch tree is the portable source identity even if that local commit object is not fetched from GitHub.

The published reference itself contains the requested base product tree plus `.reference/` only. It must not be mistaken for an already-applied or qualified product change.

## Independent baseline

The application observers run the original baseline in a separate process because this candidate changes Native packages. The child checks all 129 pinned baseline dependencies and seven frozen policy modules; it does not weaken those checks to accept candidate imports. Only `build_id` is excluded from public-row equality. All other identities, original assertion bytes, effective flags, projection values and membership scopes remain exact within each run.

The fixed shared banks are bit-identical across the matching parameter controls. Destination UUIDs/timestamps are freshly generated per application run. Whole cross-run input/ciphertext identity is not claimed; exact equality is a within-run comparison against the same bank.

## Previous verified reference

This handoff supersedes reference `7248a86f97429c45d2870ea5eaecbcd57dda7fa1` as the current response. Its useful patch portions and frozen imported bank were reused. Its 397-file archive remains an immutable companion at that commit, SHA-256 `8ba6507f99b2bbeb7160c517e8ab7f1d1fa620a6773fcd7f8483b04b3012d64b`. Those earlier checks retain their original source identities; they do not qualify this candidate. The new archive records the new frozen observations rather than duplicating the entire earlier archive.
