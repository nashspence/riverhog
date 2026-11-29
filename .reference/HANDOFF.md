# Algorithm-feasibility decision for history closure and relevance

Response to [integration comment 7255623750](https://github.com/nashspence/riverhog/issues/991#issuecomment-7255623750). The accepted Native/upload/catalog owner boundary is retained. Product source remains unchanged at candidate `52d10ef9bc62f51500fdf4cf43a5828667e1e824`, tree `eeb62670c872d6a94762a1e4cbc5b220344d9a91`; qualified main remains `3df618a29aa85fdee07a7825dca88e7ca126429e`.

**Recommendation: review an explicit history-selection/attribution cost declaration before implementation.** Use shared admission and direct graph/root-set records, a visited traversal for demanded selections, and incidence-first relevance as the simpler baseline. Preserve all accepted inputs and output semantics. The requested universal input-plus-distinct-public-output bound is not supported by the suitable algorithms reviewed here; accepting a private traversal/join term requires the maintainer's explicit decision. This does not approve the current trie cost or the avoidable Q cross-product.

## 1. The reduction survives, for a precisely identified accepted operation

Let `a=nnz(A)`, `b=nnz(B)` and `c=nnz(AB)`. Publish n one-member leaf origins and n one-member middle origins, each with its own ordinary, constant-size primary journal. Middle j adds **documentary structural imports** for B[j,k]. One final archive contains n members; final history i imports middle j for A[i,j]. Transfer each used middle bank once into that shared final upload and reuse its exact immutable import record.

Final member i selects exactly `{F_i} ∪ {P_j:A[i,j]=1} ∪ {J_k:(AB)[i,k]=1}`. Source proofs include actual root commitments and a binding, not expanded transitive history arrays. One-member origins have zero Merkle siblings. Across originating and final archives, physical source/structure construction is `O(n+a+b)` records and required public memberships are `O(n+a+b+c)`. Decimal/reference widths, object framing, proof construction/validation, cryptography, database seeks and actual reads remain charged. Dense square input and distinct output can therefore be quadratic in the record model. Byte encodings retain their logarithmic factors; this is not an unconditional quadratic bit-complexity lower bound.

This construction uses an existing generic path: final history imports are added after original own-primary custody, with no processing completion requirement. Native still checks each exact source primary State, descriptor, root/import set, proof, extent and full current corpus. Binding the final descriptor preserves the original primary and leaves the accepted early receipt unchanged. It does not assert causal use where none exists.

Four superficially similar operations have different geometry:

- The **causal processing writer** records each imported State in middle canonical journals. Final recorded-history output can already contain `J=Σ A[i,j]·deg_B(j)` assertions.
- Calling the current full-history **transfer helper once per A-edge** can transfer/traverse J structural occurrences. Unique stored bytes do not erase those actual calls.
- **Early processing input custody** includes its selected structural/journal receipts; that cost must be charged when that authority is present.
- Separate final archives, or requested complete structural exports for every final member, can require J-sized structural copies/transfers in the record model, with actual byte widths charged. They are additional output obligations.

Those cases cannot support the same small-input/small-output argument. The [source audit](feasibility/REDUCTION-AUDIT.md) gives the complete construction, source/proof costs, empty-row handling and exact owner/function citations.

### Actual-origin discriminator

A small accepted instance now uses **real published origins**, replacing the earlier synthetic-origin assumption: leaf1 → middle1 → final2. All three archives finalized, their encrypted custody was read freshly after source/upload scratch removal, and both extents were checked. The final middle bank was staged once and reused by both final descriptors. All four early receipts remained unchanged; all original primary owners and execution receipts received.

| Quantity | Leaf | Middle | Final |
| --- | ---: | ---: | ---: |
| Payload members | 1 | 1 | 2 |
| Physical journals | 1 | 2 | 4 |
| Selected journals per member, either extent | 1 | 2 | 3, 3 |
| Recorded-history memberships | 14 | 28 | 84 |
| Total memberships | 24 | 38 | 104 |
| Input-history memberships | 0 | 0 | 0 |

Both actual source proofs were 2,397 bytes with zero siblings. This is an acceptance/custody discriminator, not an asymptotic matrix experiment or a causal-publication claim. [Actual-origin result](feasibility/ACTUAL-ORIGIN-RESULT.md) preserves the successful attempt and the first attempt's test-store prefix collision. Only that fixture prefix was corrected; the 240-second publication and 360-second observation limits stayed fixed.

## 2. A defensible simpler algorithm and composed account

Keep the already accepted owner split. Replace eager transitive union machinery in the comparison algorithm with:

1. **Shared Native admission:** exact complete source/prefix facts, original retired documentary incidence, accepted direct descriptor/import/root-set records and source proofs. Perform the required shared cycle analysis over the actual graph, preserving structural-import rejection and permitted documentary-cycle semantics; do not materialize all reachability pairs.
2. **Demanded selection:** an iterative visited traversal of exact `(history, extent)` and dependency nodes. It emits distinct snapshots and checked selection-to-direct-set links. Each reached edge is visited once in that traversal; different demanded selections can repeat edges. The old merged-target-to-public-State injection does not apply to these unmerged private links.
3. **Required catalog coverage first:** prepare the member's selected snapshots and original recorded-history output before an inverse lookup may certify absence. Empty snapshots and current source admissions also need coverage. Reuse already completed exact-prefix facts.
4. **Factored relevance:** retain group→endpoint and group→direct-root-set relations separately. Apply the causal/own-selection condition before endpoint expansion. Seek distinct effective incidence keys before joining endpoints to sets. Zero-hit keys cause no joined set expansion or membership work.
5. **Candidate-only membership:** qualify local aliases at the candidate prefix's exact effective point, then expand only matching groups and intersect their applicable direct sets with Native's sets containing that exact snapshot. Stop at the first exact witness; deduplicate public assertion/scope output. Native keeps its connection and membership authority private.

For an admitted graph with V vertices and E edges, define:

| Term | Charged work |
| --- | --- |
| R | `Σ_d (V_d+E_d)` reached work for distinct demanded selections; at most `|D|(V+E)` for plain visited traversal |
| F, A | Factored group/endpoint and group/set records, and distinct exact alias operands |
| C | Actual incidence candidates, including out-of-selection, duplicate and wrong-local-point candidates |
| H | Group/set expansion triggered by nonempty, qualified incidences; not formed for zero-hit keys |
| K | Accepted and rejected direct-set intersection probes; under the specified smaller-degree plan, at most `Σ_candidate min(deg_applicable_sets, deg_sets_containing_snapshot)` after H is charged |
| S | Coverage, exact source/job/build checks and required before/after fences, including negative results |
| L | Required public output rows; private links, witnesses and closure pairs are excluded |

The additional logical history/query work is `O(V+E+R+F+A+C+H+K+S+L)`. This is a primitive/record account. Its byte account separately includes actual source/proof bytes, fields read/hashed/decoded, index keys and serialized output; B-tree/index construction, comparisons and I/O are not unit-cost by assertion. Overlapping observer layers are not summed.

| Case | Behavior of the proposed baseline |
| --- | --- |
| Sparse | Each demand visits its reached subgraph; bounded reached degrees reduce R. Candidate work follows actual indexed incidences. |
| Shared | Admission is shared, but distinct selections can revisit shared edges. Identical-context reuse is permitted only with its retained storage and authority checks charged. |
| Dense | The three-layer family can give `R=Θ(n³)` with quadratic input/distinct output in records. This is the baseline's explicit weakness; specialized projected-join algorithms can improve finite relational cases. |
| Zero incidence | Required coverage, selection, factored links, alias seeks and public history remain; `C=H=K=0` for completely absent keys. No endpoint×set expansion is justified by a negative result. |

The **complete operation** also retains the existing payload transfer, authentication/KDF/encryption, Native entry/global validation, custody, durable acknowledgement and original receiving costs. No claim that these pre-existing algorithms are linear follows from this history ledger. Charge actual originating-proof scans, repeated structural transfers and each cold/retried attempt at their owning boundary. A received committed acknowledgement does not authorize re-executing committed work. The complete bound is the sum of those owned costs and this explicit history/query term for each actual attempt.

Storage consists of shared direct graph/source/fact/index data, one member's visited/frontier and factored links, and the existing deduplicated output. The current hit alias may also retain its deduplicated applicable-set working relation; charge those private records and bytes, and release them when that alias completes. Pages stay bounded. Caching every selection would add `Σ_d |V_d|` private records and their bytes; the baseline does not require that cache. All callbacks, Sessions and borrowed handles remain scoped to current source authority; failed original close blocks reuse.

### Why choose this comparison before more tries?

The visited algorithm has a transparent R bound and small active state, but may repeat shared edges. Identical complete requests may share a result with its storage charged. Persistent tries can help some overlaps, but their U, retained versions and key-bit work remain implementation costs. Full reachability or dense bitsets can accelerate later membership while requiring much larger private storage. Projected-join algorithms offer other tradeoffs once their explicit input relations exist; recursive closure cannot be supplied to them for free.

None of R, H, K, U or the full witness relation is proved unavoidable. Reading admitted inputs, required semantic/proof acceptance and writing required output are obligations; repeated empty root probes are an avoidable representation choice. The [primary-research note](feasibility/LITERATURE.md) compares these choices and states theorem/model boundaries. Relevant primary sources include [Deep–Hu–Koutris, LMCS 2025](https://arxiv.org/html/2101.03712v6), [Abboud et al., SODA 2024](https://arxiv.org/abs/2309.06317), and [Bagan–Durand–Grandjean](https://webusers.imj-prg.fr/~arnaud.durand/papers/BDGlongversion.pdf). Their conditional boundaries are not impossibility theorems for Riverhog.

## 3. Concrete Q plan, discriminating checks, and requested decision

Add a selector/target-first access path to the **existing** catalog Key relation. A portable full composite index is the safe initial choice; a smaller extension-only partial index requires a literal selector predicate and verified plans on both database engines. Preserve complete coverage, exact prefix/effectiveness, external references and the same-journal/exact-point local alias guard. Expose source-owned direct membership through a bounded current-context port, without attaching databases or exposing Native's connection. [Q plan](feasibility/Q-FEASIBILITY.md)

A limited observation copied the retained actual causal catalog's 37 Fact/61 Key rows and compared the same prospective inverse query before/after a target-first partial index. Twenty zero-result keys cost **5,308 → 254 SQLite VM steps**, with identical zero rows. A present context key cost **314 → 29**, with identical three rows. These are access-path counts, not product speedups. Separate maintained Native point controls checked four exact prefixes, local point replacement, external references, retracted effective keys and original receiving.

The implementation gates should discriminate sparse and dense true incidences; shared/overlapping sets; present keys outside the member; many distinct singleton sets with **zero** extensions; local/external aliases and wrong points; corrected/earlier prefixes; noncausal selections; incomplete coverage and currentness/close failures. In particular, the singleton/zero case must have zero hit-triggered set expansion as well as zero root enumeration. Merely moving the negative cross-product up to endpoint×set links fails that gate. Proposed controls are not claimed as new product passes.

**Narrow owner-bound decision requested, not yet approved:** retain the linear ordinary transfer/traversal declarations and every existing input/custody/history semantic. Permit an explicitly declared demanded-reachability and projected-attribution term with R/F/A/C/H/K/S and actual bytes measured separately from L, initially using the simpler algorithm above as the comparison. Require elimination of the zero-incidence Q product. Do not accept the existing trie's conservative bound automatically. If universal input-plus-public-output remains mandatory for arbitrary histories, keep the blocker open for a stronger suitable algorithm or an explicitly reviewed structural/intent restriction; this research supplies neither permission nor a theorem resolving that demand.

No new product patch, database, driver, framework, archive format, KDF or work limit is introduced. Qualified main remains delivered; broad qualification, large-count campaigns and latency/grant work remain held. [Evidence and source identities](feasibility/EVIDENCE.md) record the two small observations and their limits. This decision reference supersedes the prior algorithm/work discussion while retaining its accepted owner boundary and unchanged proposed source as a pinned companion.
