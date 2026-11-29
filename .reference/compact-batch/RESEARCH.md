# Research used for the compact batch decision

Primary source: Dan Olteanu and Jakub Závodný, *Factorised Representations of Query Results: Size Bounds and Readability*, ICDT 2012, [official proceedings PDF](https://openproceedings.org/2012/conf/icdt/OlteanuZ12.pdf).

Sections 2–3 define an equivalent relation as unions/products of singleton values under a unit-cost RAM model. A compact representation can preserve a relation without constructing its flat product. Proposition 2 concerns enumeration from the representation; the discussion immediately following it distinguishes distinct products from duplicate-bearing representations and leaves prescribed output order outside its result. The paper studies fixed conjunctive-query shapes and derives representation-size/readability bounds. It does not establish an algorithm for Riverhog's recursive history, exact scopes, complete-generation acceptance, ordered pagination, or custody commitments.

## Application to the observed pattern

The useful idea here is specific: a batch's common completion selection can be referenced by every member, while its source facts and direct dependencies are stored once. Original assertion/prefix support remains exact. A member's own primary is another direct selector, not a reason to copy the common factor. Query membership is the logical union of those selections; a shared documentary selector does not become a causal edge. Overlap must deduplicate the exact member/prefix/assertion/scope result, rather than silently collapse journal prefixes or discard original assertions.

This is our design inference from the maintained source and the integration assessment, not a theorem supplied by the paper. The reference must separately establish that construction and sealing do not enumerate the product; that queries preserve all four scopes and exact support; that the new generation identity commits to the complete factors; and that archive-only rebuild uses the same compiler. Ordered search, permissions, negative coverage and receiving remain product obligations.

The previous [projected-enumeration audit](https://github.com/nashspence/riverhog/blob/f931cd348ba2a445f8defcaf2c99a4e1fb48eae3/.reference/feasibility/LITERATURE.md) remains background for arbitrary projected joins. Its conditional observations do not authorize a nonlinear production allowance. Neither that audit nor factorisation removes repeated full-history exports or the current flat early-custody receipt transcript.
