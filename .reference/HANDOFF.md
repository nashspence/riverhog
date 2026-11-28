# Minimal archive core — non-authoritative external reference

Owning issue: [Riverhog #991](https://github.com/nashspence/riverhog/issues/991). Request: [minimal-core research entrypoint](https://github.com/nashspence/riverhog/issues/991#issuecomment-7239944680). Governance: [#1006 decision](https://github.com/nashspence/riverhog/issues/1006#issuecomment-7239378185), [#903 reference convention](https://github.com/nashspence/riverhog/issues/903).

**Finding:** the real encrypted direct-core publisher and independent reader recover the tested archives correctly, but **11 of 18 publication observations on ext4 miss the speculative target**. This reference does **not** establish the complete intended core or performance convergence. It exposes a demonstrated nonlinear journal-validation path and remaining collection-metadata, producer and application-authorization boundaries. Do not integrate it unchanged.

## First focused step

Run the frozen-F1 verification in [VALIDATION.md](VALIDATION.md), then assess the [ext4 results and 136-versus-16 growth counterexample](EVIDENCE.md) against [the complete operation and proposed integration boundary](DESIGN.md). Decide the whole-core representation/validation design using this evidence; an isolated optimization acceptance or larger-size campaign would not resolve these gaps.

The executable code is [minimal_core/](minimal_core/); [VALIDATION.md](VALIDATION.md) contains one reproducible verification path. Exact frozen synthetic histories and payload recipes are in [fixtures/](fixtures/). [proffer.json](proffer.json) follows [nashspence/proffer](https://github.com/nashspence/proffer/tree/2ce5e15c3191fcdc2be70213c0170f57c852a883).

## Source and provenance

- Audited base: `refs/heads/main` at **60612eded1e0e4e5188c28a84697435eb969fad0**; rechecked public main after experiments and it still matched.
- Original correctness/growth source: **84bdcf9affa00a0c611fe2bd9c8f187aae886413**, tree `980cd9dc3409fe88d81dc9c8881cdd98bdb8c2da`.
- Ext4 measurement and repeated boundary-test source: **6a5441a67d197511c33a6f84507033cd6b3fe86f**, tree `4f69eeba3a5f5062d73e79d5675f772a9e9abda9`. Only experiment filesystem/boundary metadata changed; core code and frozen inputs did not.
- Source relationship: all product paths match the audited base. Executable research, tests, fixtures, evidence and this entrypoint are under `.reference/`. Final publication adds evidence/docs without changing measured Python files or frozen inputs.
- Producer: OpenAI ChatGPT, **GPT-6 Astra Pro**. Parallel source, crypto/storage and handoff review assisted this research; no unexposed backend configuration is asserted.
- Requester: maintainer `nashspence`, asking for a response to the linked integration-agent assignment. Requester and producer are distinct.
- Publisher: OpenAI ChatGPT acting through the maintainer-authorized GitHub connection.
- New coherent research packet; no prior minimal-core handoff is superseded. Older narrow references remain historical inputs.
- The exact published SHA recorded in the owning issue is the durable handoff identity; `reference/external/991-minimal-archive-core` is navigation. No native Development linkage or closing PR is requested.

## Actual evidence and limits

**32 archive/stream tests + 54 current-source journal/corpus tests passed.** The same 32 archive/stream tests also passed with all temporary work on ext4. Four actual final-F1 journals and every prefix matched current validation. Fail-if-called witnesses exercised absence of continuation, telemetry and worker producers. An independent subprocess recovered exact archive contents after its publisher source copy was deleted, with writer/server/client imports forbidden and no receipt required.

**18 serial ext4 observations / 36 received fresh processes** used real age scrypt18 and synchronized local storage. Every output matched every selected original object and every workspace cleanup completed. For 16 × 65,536-byte members with shared and complete imported history, publication maximum was **5.441 s**, reader maximum **4.772 s**, and maximum paired command sum **9.908 s**, against the speculative fresh-operation target of **3.932 s**. All three F16 publications missed. There were 11 publication misses and 12 reader misses overall.

The initial series used default `/tmp` on tmpfs; it is retained separately and cannot support disk-performance claims. [EVIDENCE.md](EVIDENCE.md) explains the correction, full command boundaries and exclusions. Timed readers used optional ciphertext/artifact-set digests; archive+key-only recovery is a separately tested capability. The command sum excludes harness work between/after those commands.

**Growth is not conforming:** 1/2/4/8/16 scattered assertion frames require 1/3/10/36/136 effective-row visits, versus 1/2/4/8/16 in batched frames with the same final assertion sets. Recorded history cannot be silently rewritten to use the cheap shape.

This is local direct-core feasibility on a host exposing nine CPUs, with uncontrolled filesystem cache, prepared canonical source history, an authorized local caller and a proposed archive format. No canonical Actions/profile/budget pass, full product CI, native-source producer qualification, live application authorization, arbitrary metadata extent, optional ON mode, remote-provider durability or all-platform qualification is claimed.

Creating, validating or publishing this reference confers no acceptance, security/contract approval, release authority or integration permission. The owning issue and normal integration rail govern any adoption.
