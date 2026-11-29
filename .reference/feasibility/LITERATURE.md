# Algorithm feasibility for Riverhog history selection

Research date: 2026-11-29. Decision input for [integration comment 7255623750](https://github.com/nashspence/riverhog/issues/991#issuecomment-7255623750). No product edits or experiments were performed for this note.

## Recommended decision

Use the existing completed-source owner as the boundary for a simpler comparison: shared graph admission and cycle analysis, demand-driven traversal with a visited set for each distinct selection, and incidence-first relevance queries. Keep ordinary source transfers linear in their actual bytes. State the additional traversal and candidate-selection costs explicitly; do not describe them as public output.

This is a proposed algorithm and accounting basis, **not approval of an owner-bound exception**. If the repository requires a universal input-plus-public-output bound for these operations too, the next step is a valid specialization or a stronger algorithm, not another large patch that merely renames private work. The available results establish neither unconditional impossibility nor acceptance of the current persistent-trie union cost.

## What the primary results actually say

The following summaries concern explicit finite relations or graphs. Their input sizes do not include a free, already-expanded Riverhog reachability relation. A theorem about unit-size tuples also does not account for arbitrary JSON, proof, or payload field lengths.

### P1. Projected query enumeration: Deep–Hu–Koutris, LMCS 2025

[Official paper](https://lmcs.episciences.org/16502/pdf), [arXiv 2101.03712v6](https://arxiv.org/abs/2101.03712), DOI [10.46298/lmcs-21(3:27)2025](https://doi.org/10.46298/lmcs-21(3:27)2025).

Section 2 uses fixed-query data complexity, unit-cost RAM and amortized constant-time hashing. Outputs are distinct; delay includes the first output and termination. Let \(N=|D|\), \(J\) be unprojected join witnesses, and \(Z\) be distinct projected answers.

**Theorem 4.1, pp. 27:9–27:10:** for fixed \(k\)-star projection,

\[
T_p=S_p=O(N),\qquad
\delta=O\!\left(N^{k/(k-1)}/J^{1/(k-1)}\right),\qquad
S_e=O(N).
\]

For two-hop projection, delay is \(O(N^2/J)\). Linear-size joins can instead be materialized during linear preprocessing; an empty join requires no division by zero. Total enumeration follows as \(O(T_p+(Z+1)\delta)\), not automatically \(O(N+Z)\).

**Theorem 6.1, p. 27:24:** fixed length-\(k\) endpoint projection allows \(T_p=S_p=O(N^{2-\epsilon/(k-1)})\), delay \(O(N^\epsilon)\), and additional space \(S_e=O(N)\), for \(0\le\epsilon<1\). Fixed path length is not unbounded recursive history.

### P2. Fully sparse Boolean multiplication: Abboud–Bringmann–Fischer–Künnemann, SODA 2024

[Published DOI](https://doi.org/10.1137/1.9781611977912.167), [primary full manuscript](https://publikationen.bibliothek.kit.edu/1000170471/152808984), [arXiv 2309.06317](https://arxiv.org/abs/2309.06317). Page numbers below are the manuscript's printed pages.

Inputs are lists of nonzero matrix entries. Set \(m=m_{in}+m_{out}\), where output means distinct nonzero product entries.

**Theorem 1.1, p. 4:** deterministic Boolean multiplication takes

\[
O\!\left(m^{1+\mu/(1+\mu)+\epsilon}\right),\quad \epsilon>0,
\qquad \omega(\mu,1,1)=1+2\mu.
\]

The paper reports an \(O(m^{1.3459})\) instantiation. This is a published 2024 bound, not a current-best claim. Theorem 1.6, p. 6, refines the bound by separate input/output sparsity. These are total-time results, not stated linear-space or bounded-delay guarantees; the word-RAM model is specified on p. 13.

**Theorem 1.11, p. 11:** full directed transitive closure has the analogous exponent, but its \(m\) counts **all transitive-closure edges**. Those pairs can greatly exceed Riverhog's public memberships. Theorem 1.3 relates improvements to an all-edge-triangle problem; it is not an unconditional lower bound.

### P3. Witness multiplication is avoidable: Amossen–Pagh, ICDT 2009

[Official proceedings paper](https://www.openproceedings.org/2009/conf/icdt/AmossenP09.pdf).

For \(\pi_{a,c}(R(a,b)\Join S(b,c))\), \(N=|R|+|S|\) and \(Z\) counts distinct answers. **Lemma 3.1, p. 123**, identifies this operation with Boolean multiplication. **Theorem 2.1, p. 123**, bounds the maximal unprojected \(k\)-star join by \(\Theta(NZ^{1-1/k})\); for two relations this is \(\Theta(N\sqrt Z)\).

Algorithm 1, p. 124, combines degree-based light-case enumeration with heavy-case matrix multiplication instead of materializing every witness. It supplies an algorithmic alternative to join-then-deduplicate. This is total computation, not an enumeration-delay theorem. Its separate I/O analysis has explicit block and memory parameters; a RAM bound alone is not a SQLite I/O bound.

### P4. A conditional boundary: Bagan–Durand–Grandjean, CSL 2007

[Author's full version](https://webusers.imj-prg.fr/~arnaud.durand/papers/BDGlongversion.pdf), [published DOI](https://doi.org/10.1007/978-3-540-74915-8_18).

**Theorem 27, §6.3, PDF p. 32:** for simple acyclic conjunctive queries, free-connex queries admit linear preprocessing and constant delay, hence input-plus-result total time. Otherwise there is an exact reduction from two-path projection, and these bounds are excluded **under the hypothesis that two \(n\times n\) Boolean matrices cannot be multiplied in \(O(n^2)\) time**. “Simple” means each relation symbol occurs at most once (Definition 20).

This is conditional and query-specific. Applying it to an archive format requires a cost-preserving accepted-instance reduction. In particular, a byte-linear algorithm on an encoding with \(\Theta(n^2\log n)\) bytes would not by itself contradict the stated exact-quadratic hypothesis.

### P5. Preprocessing/delay tradeoffs: Kara–Nikolic–Olteanu–Zhang, LMCS 2023

[Official paper](https://lmcs.episciences.org/11711/pdf), [DOI](https://doi.org/10.46298/lmcs-19(3:11)2023).

**Theorem 2.1, p. 11:3:** for a fixed hierarchical query of static width \(w\), database size \(N\), and \(\epsilon\in[0,1]\), preprocessing takes \(O(N^{1+(w-1)\epsilon})\), followed by delay \(O(N^{1-\epsilon})\). The two-path query has \(w=2\). The construction uses degree thresholds and intermediate views.

This provides a concrete alternative tradeoff, not linear preprocessing together with arbitrarily small delay. The theorem statement does not separately grant linear space. The paper's dynamic update bounds and conditional online matrix-vector results concern a different task; they do not establish a static Riverhog lower bound.

### P6. The simpler graph primitive: Tarjan, SIAM J. Computing 1972

[Primary publisher source](https://epubs.siam.org/doi/abs/10.1137/0201010), pp. 146–160.

The abstract states \(O(V+E)\) time and space for strongly connected components. This supports one shared cycle-analysis pass. It does not make many distinct reachability searches jointly linear.

## Riverhog parameters and the simpler alternative

The following is our accounting proposal, not a result attributed to the papers. It must be checked against accepted archive/proof geometry and the selected owner contract.

| Parameter | Meaning and charge |
|---|---|
| \(B_0\) | Distinct physical source, structure and proof bytes admitted in one exact-source epoch; count source preparation and final independent checks at their actual boundaries. |
| \(V,E\) | Distinct admitted graph vertices and edges/incidences with policy and exact prefix identities. An expanded closure is not a primitive edge set. |
| \(\mathcal R\) | Distinct demanded selection contexts, including root, extent, policy and source identity. Identical requests may share a result only while every authority fence remains valid. |
| \(V_r,E_r\) | Vertices and edges actually reached for selection \(r\). Let \(W=\sum_{r\in\mathcal R}(|V_r|+|E_r|)\). |
| \(C\) | Incidence candidates, alias resolutions, effective-prefix checks, rejected membership/intersection probes and duplicate projections. Count unsuccessful work. |
| \(L,B_{out}\) | Required public rows and their actual serialized bytes. Private root maps, join witnesses and reachability pairs are excluded. |
| \(B_{visit}\) | Actual metadata bytes read, compared or decoded by selections, including repeated reads of wide fields. |

### Execution plan

Within the existing owner and its exact epoch, admit each source/proof and narrow adjacency record once where the format permits; preserve original documentary incidence and selected-prefix semantics. Run the required cycle policy over the admitted graph. For each distinct demanded context, perform DFS/BFS with a local visited set, recording only the selected nodes needed by that context. Reuse identical contexts; do not persist every intermediate reachability set by default.

For relevance, first locate actual eligible extension incidence and then test the applicable direct-root/selection membership. Deduplicate candidates and emitted public rows. A complete incidence-coverage proof must precede a negative answer: an index over only the snapshots visited so far is insufficient. Key aliases, original-versus-effective semantics, and exact prefix checks remain part of the query. A sorted or indexed incidence join can reject disjoint key domains without a State-by-root product of empty probes.

After admission, logical graph/query work is bounded by

\[
O(V+E+W+C+L),\qquad W\le |\mathcal R|(V+E).
\]

The complete implementation ledger additionally contains actual admission/proof work, \(B_0+B_{visit}+B_{out}\), index construction and storage costs. B-tree lookups, ordering, external storage and variable-size key comparisons must use their actual costs; a unit-cost RAM theorem does not remove them. If proof construction or validation repeats ancestors, that repetition is a separate charged term until the accepted-source audit establishes its bound. Retries and cold reconstruction contribute another execution epoch; unsuccessful attempts are not free amortization credit.

Shared adjacency needs \(O(V+E)\) records plus their bytes. One active traversal needs \(O(V)\) marks/frontier. Candidate buffers and output deduplication add their explicitly retained state. Caching every reached set instead adds

\[
H=\sum_{r\in\mathcal R}|V_r|
\]

private pairs and their bytes. \(H\) is not \(L\).

### Comparison with persistent tries and materialized closure

| Choice | Benefit | Cost still requiring justification |
|---|---|---|
| Shared adjacency plus per-context visited set | Straightforward correctness and a direct \(W\) bound; releases temporary marks between selections. | Repeated reached edges across different roots remain private work even when public output is small. |
| Memoized immutable trie unions | May reuse equal subtrees and overlapping results. | Uncached union pairs \(U\), created nodes, retained versions, point lookups, traversed key bits and actual bytes; no demonstrated universal bound by \(B_0+L\). |
| Materialize all reachability pairs | Fast later membership queries after construction. | Construction work and \(H\) storage, possibly much larger than demanded public output. |
| Degree-based projected join or sparse Boolean algorithm | Avoids full witness enumeration for an explicit two-hop relation. | Building its actual inputs, preprocessing, workspace, deduplication and any recursive closure needed before it applies. |

A trie can outperform repeated DFS on some shared histories. That observation does not remove \(U\), just as a poor DFS example does not prove tries unavoidable. Compare both against the same accepted sources, complete output and byte ledger before choosing more persistent machinery.

## What a reduction must demonstrate

For explicit two-hop relations, let \(J=\sum_y\deg_R(y)\deg_S(y)\). A direct witness join with hashed projection costs \(O(N+J)\). Two complete \(n\times n\) layers have \(N=2n^2\), \(J=n^3\), and \(Z=n^2\). This is a relational example, **not an accepted Riverhog archive construction**. When one side has maximum relevant degree \(d\), direct enumeration instead has \(J\le dN\); with disjoint middle keys, an indexed/partitioned join has no witnesses.

A Riverhog reduction must identify the actual published members, origin proofs, required source/root preimages, recursive imports, prefix obligations and final public rows. Charge construction, staging, validation, independent reads and original receiving. If proofs already repeat \(J\) witnesses, or mandatory public memberships include an expanded relation, the reduction has changed its input/output accounting. Conversely, a private \(\operatorname{Reach}\) or State-by-root relation cannot be supplied for free. The proposed tiny published-origin chain can establish representability and lifecycle behavior; it cannot establish an asymptotic dense reduction by itself.

Unbounded recursive history is semantically larger than a fixed two-hop projection. Replacing it by full transitive closure changes both the work and the output being materialized. No cited theorem licenses calling that private closure the user's required output.

## Small discriminating controls after the decision

Keep source identities, policy, public rows, field bytes and receipts separately observable. Compare: (1) empty versus nonempty incidence with the same roots, including aliases and an ineffective/retired-prefix control; (2) distinct roots sharing a nested subgraph, recording \(W,H,U,C,L\) separately; (3) sparse versus dense two-hop accepted geometry after the proof audit; and (4) wide non-output fields at fixed topology and public output. These are proposed controls, not additional experiments reported here.

The maintainer decision is whether the explicit private traversal/candidate bound is acceptable under the existing owner, or whether a universal input-plus-public-output bound must be established before implementation. Avoidable negative probes remain a separate fix under either decision. No new database, driver, framework, format, KDF or limit is proposed.
