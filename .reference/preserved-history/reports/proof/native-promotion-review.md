# Independent review: repeated promotion in the retained Native graph owner

## Conclusion and exact scope

The revised family is sound for the actual `OnlineDag` implementation at commit
`27f097d63efadd84125e2dd55c9271778561f214`, tree
`103827ec295f1edbb3bae8287890e4f60141e62a`. With
`m = 2k² + 6k − 1` distinct accepted edges, the final `k` insertions alone cause
`k³` visits to previously retained main-path adjacency rows. This is an
`Ω(m^(3/2))` family for this implementation's logical adjacency work. It refutes a
strictly linear total-work claim for this algorithm on unrestricted accepted
insertion streams. It is not a lower bound for all exact algorithms, nor proof
that preserved history semantics intrinsically require superlinear work.

The parameterized family receipt is a component observation of the maintained
Native owner on in-memory SQLite. A separate actual Core/Native replay now
confirms the `k=2` case through public semantic assertions and two completed
service prefixes, including the certified-to-deferred transition. That receipt
strengthens the preserved-history relevance of the component proof; it is not
an executed Core scaling campaign. Neither observation exercises archive
publication, correction, restart, or the publication wall-clock gate.

## Source and original receipts

Paths below are relative to `/workspace/scratch/c629a31b842a` unless stated
otherwise. Source line numbers refer to the frozen commit above.

- `riverhog/packages/riverhog-provenance/src/riverhog_provenance/_online_dag.py`
  has SHA-256
  `7ed2b0e6b742cdd3945d4ee344b188df2f48c168ffe1691f72dae2b35eac0787`.
- `evidence/semantics/replay_native_promotion_family.py` has SHA-256
  `db893970fc019832190613feb0abf8dd35136122eb47816344c6a3b4a0b37558`.
  The revised receipt contains its frozen copy. Every edge goes through
  `OnlineDag.start`, `advance`, and accepted `result`; the observer does not
  install graph rows or levels.
- `evidence/semantics/native-promotion-command-03/result.json` records original
  process exit `0`, receipt received, no timeout, passed, source unchanged, and
  diagnostic outer elapsed time `3.4385787789997266` seconds.
- `evidence/semantics/native-promotion-family-03/results.json` records the same
  clean commit/tree and equal owner hashes before and after. Each case also
  checks the final edge set with an independent static Kahn traversal.

| k | Row budget | Unique edges | Unique vertices | Old main-path visits on cross insertions | All accepted / static DAG |
|---:|---:|---:|---:|---:|---|
| 2 | 64 | 19 | 19 | 8 | yes / yes |
| 3 | 64 | 35 | 34 | 27 | yes / yes |
| 4 | 64 | 55 | 53 | 64 | yes / yes |
| 6 | 64 | 107 | 103 | 216 | yes / yes |
| 3 | 1 | 35 | 34 | 27 | yes / yes |

The earlier `native-promotion-command/result.json` and
`native-promotion-family/results.json` record a different, simpler family at
commit `e4eb0cb92b138daaa8dd47837e8ff52e9f6df6e6`. That original also exited `0`
and measured `8, 27, 64, 216` old visits, but had `12, 23, 37, 74` edges because
it did not precreate anchors using outgoing leaves. Those earlier edge counts
must not be attributed to the revised script. The revised construction ensures
that both endpoints already belong to the graph for every later anchor join.

## Construction

Fix an integer `k ≥ 1`. Let `N = k²` and `L = k(k+5)/2`. Allocate disjoint
vertices:

- main path `u₀, …, u_N`;
- anchors `a₁, …, a_L`;
- leaves `z₁, …, z_L`.

The observer uses three consecutive, disjoint UUID integer ranges and checks the
resulting vertex count. Insert the following edges, in this order:

1. Main path edges in reverse arrival order:
   `u_(N−1) → u_N`, …, `u₀ → u₁`.
2. All disjoint anchor edges `a_j → z_j`.
3. Anchor path edges in forward arrival order:
   `a₁ → a₂`, …, `a_(L−1) → a_L`.
4. For `i = 1, …, k`, insert `a_(S_i) → u₀`, where
   `S_i = i(i+5)/2`.

There are `N + L + (L−1) + k = 2k² + 6k − 1` unique edges and
`N+1+2L = 2k² + 5k + 1` vertices. A static topological order puts the anchors in
path order first, the main vertices in path order next, and the leaves last.
Thus every intermediate prefix is also a DAG. This order is a proof of
acyclicity, not an ordering supplied to the algorithm.

## Why the implementation performs these visits

The critical source is `_online_dag.py:732–887`:

- New endpoint levels start at one; the backward-search fuel equals the source
  level (`732–747`).
- Backward search reads the horizontal incoming-edge table. At an available
  predecessor row with zero remaining fuel, it raises the target level to the
  source level plus one (`758–787`). The zero-fuel test precedes consuming that
  extra row. If the backward frontier instead exhausts, equal endpoint levels
  need no promotion; unequal levels raise the target only to the source level
  (`748–757`).
- A promotion clears obsolete incoming metadata, queues the promoted vertex,
  and scans its outgoing edges. Each outgoing row increments
  `plan.adjacency_visits`; lower-level successors are promoted in turn
  (`804–876`).
- The new edge is inserted only after repair; equal-level endpoints add a
  horizontal incoming edge (`877–887`).

### 1. The old main path remains at level one

In reverse arrival order, each source of a new main edge has no incoming edge.
Its level and the target level are both one. Backward search therefore exhausts
with no promotion. Inductively, the completed main path has `N+1` level-one
vertices. The disjoint anchor-to-leaf edges have the same property.

### 2. Forward anchor arrival creates predictable level blocks

Partition the anchors into consecutive blocks `B_i` of size `i+2`, ending at
index `S_i`. All vertices in `B_i` finish at level `i`.

For `B₁`, the first three anchors remain at level one. More generally, assume
the current source is the `t`-th anchor in a level-`i` block. Its horizontal
predecessor chain has `t−1` edges. The target anchor has not yet acquired its
path edge and has only its disjoint outgoing leaf.

If `t−1 ≤ i`, the backward search exhausts within its fuel, so the next anchor
stays at, or is raised to, level `i`. At the final source of the block,
`t=i+2`, the chain has `i+1` edges. The first `i` visits exhaust the fuel, and
the next available predecessor causes promotion to level `i+1`. This starts the
next block. Promoting the target also promotes its leaf, but no edge from a
leaf leads back to an anchor. Earlier anchor levels therefore remain unchanged.

Consequently the selected anchor `a_(S_i)` has level `i` and a horizontal
predecessor chain of length `i+1`. Precreating all anchors does not change this
argument: their extra edges point outward to disjoint leaves, while backward
search follows incoming edges.

### 3. Each cross insertion traverses the entire old main path

Before the `i`-th cross insertion, every main vertex has level `i`: initially
this is true for `i=1`; afterward it follows by induction. The selected anchor
still has level `i` and `i+1` horizontal predecessors. Previous cross edges are
outgoing from other anchors and do not change this incoming chain.

The backward search consumes its `i` units of fuel and observes one more
predecessor. It therefore promotes `u₀` to level `i+1`. Each old main successor
is lower than that level, so forward repair promotes all `N+1` main vertices
and visits each of their `N` retained path edges exactly once. No main vertex
has an outgoing edge to an anchor or leaf; the cross edges point into the main
root. Backward-seen anchors and forward-reached main vertices are disjoint, so
the cycle checks do not reject these insertions.

The `after` key in the implementation resumes after each consumed successor;
pagination changes the number of units, not this count. The executed budget-one
control confirms the same `27` main visits for `k=3`.

Thus the cross insertions alone cost `kN = k³` old adjacency visits. Since
`m = 2k² + 6k −1 ≤ 8k²` for `k ≥ 1`, this is at least `(m/8)^(3/2)`.
The positive costs of initialization, anchor construction, cleanup, metadata,
transactions, and indexed lookup only add to that lower bound.

## Relationship to preserved semantic history and Core

Unqualified derivation assertions permit this finite DAG shape. They check the
two State references and the graph edge, then complete when no activity is
attached (`_semantic_program.py:586–595`). There is no condition requiring a
new derivation to point to a freshly introduced State. The public `assertion`
constructor accepts caller-supplied canonical assertion and object identities
(`common.py:45–65`), and changed assertions are consumed in canonical assertion
ID order (`_changed_assertions.py:142–183`). These facts allow deterministic
arrival of the required joins within a suffix without inventing a different
semantic contract.

However, the optional Core certificate path changes the private initial state.
Its first online fallback seeds retained certified direct arcs at level one,
once for an unused run (`_semantic_edge.py:608–639,737–778`). Therefore a
Core embedding must select deferral *before* the anchor path is built online;
placing all anchor joins in an earlier certified prefix would erase the
required level history when seeding.

A concrete bounded embedding for `k=2` uses two real accepted source prefixes:

1. The initial prefix contains the four main path edges, seven disjoint
   anchor-to-leaf edges, and two unrelated pairs `p→q`, `r→s`. All 23 graph
   vertices preexist. Choose deterministic IDs with `p<q<r<s`, so Core's initial
   finite order ranks `p` before `r`.
2. The second prefix first asserts `r→p`, then the six anchor path joins, then
   the two cross edges. The bridge is acyclic but reverses two old Core ranks,
   selecting accurate `deferred` proof availability. It does not touch the main
   or anchor components. Native seeds the 13 initial direct arcs once at level
   one, then evaluates all nine suffix edges online in assertion-ID order.

### Actual `k=2` Core/Native receipt

`replay_native_promotion_core.py` executed that construction using public
`create_journal`, `append_assertions`, and `validate_journal`, followed by the
existing `_case` service fixture. It observes original owner calls; it does not
install graph rows, replace results, weaken checks, or alter work budgets. The
same script is retained as `native-promotion-core/frozen-observer.py`, SHA-256
`f9cd16d7266923ee50c8cc4eb22bd6be058649657e447e9e4ac8122166a40d9f`.

`native-promotion-core-command/result.json` records original exit `0`, no
timeout, receipt received, and unchanged clean commit/tree after 48.370 seconds
of diagnostic outer elapsed time. The detailed `native-promotion-core/results.json`
records 93 unchanged owner/helper hashes and 41.807 seconds inside the script.
The exact source bytes, IDs, assertions, and expected edge order are retained
beside it. Measured results are:

| Property | Initial prefix | Extended prefix |
|---|---:|---:|
| Service state | sealed | sealed |
| Core rank disposition | acyclic | deferred |
| Finite proof returns | 13 | 0 |
| Unavailable proof returns | 0 | 9 |
| Core rank work items | 59 | 0 |
| Old rank writes in the suffix | — | 0 |
| Certified arcs seeded into Native | 0 | 13 |
| Native online starts / accepted completions | 0 / 0 | 9 / 9 |

The observer verifies that all 23 seeded graph vertices have level one before
the first online edge, that the nine online starts exactly follow the intended
assertion order in one retained run, and that all old Core rank rows remain
identical. The two cross insertions each visit four retained main arcs and leave
the five main vertices at levels two and three, respectively. Total online
adjacency work is 20, of which eight visits are the repeated old main-path work
under study. All 22 unique graph edges pass independent static acyclicity and
Native semantic validation.

The measured service work reads zero Native old-prefix source octets on the
extension. Both observed construction originals are received; storage resource
counts and checked-out catalog connections return to zero. Public authoring and
its own validation occur before the measurement wrappers are installed, so this
old-prefix byte statement is specifically about service continuation, not about
the separate construction of the test input.

## Limits of the conclusion

This is a lower bound for the maintained level/fuel algorithm with this retained
state. A different exact incremental cycle detector may use another state or
repair strategy. No argument here rules out strictly linear total work for all
implementations of the full preserved semantics. The bounded-unit declaration
itself expressly does not certify a whole-stream amortized bound
(`_online_dag.py:198–208`).

The algebra describes a parameterized family within the representable identity,
checkpoint, and storage domains. UUIDs are finite; in the direct observer the
largest vertex integer is `2k²+5k+1`, which must fit the existing UUID domain.
The `Ω` statement uses the customary variable-size algorithm model; it does not
claim infinitely many representable UUID graphs or suspend any scalar/entry
admission limit. A byte-cost model must separately charge serialized identities,
counter widths, assertion envelopes, and transaction metadata.

All graph edges in both observations are accepted, in one retained graph run per
case, without correction or restart. Correction can replace the effective graph/run and incurs its own
projection and rebuilding costs; this family does not analyze those costs.
Durable reopen/resume retains the algorithm's state only under its existing
exact-source and workspace ownership conditions. Neither crash recovery nor
repeated rejected insertions was exercised here. The measurements are logical
adjacency visits, not a service wall-clock lower bound or an archive qualification
result.
