# Completed Native facts under the original upload owner

This development note describes the coordinated upload integration. Final run
identities and evidence are recorded separately; a passing development test does
not qualify a later source tree.

## Ownership and authority

`UploadPrimaryFactsOwner` retains its existing `_PrimaryIndex`, which already owns
the two registered `corpus.sqlite3` and `checks.sqlite3` constructions beneath one
leased `PrimaryFactsWorkspace`. Its exact Native corpus now remains alive through
terminal closure, catalog indexing and the final catalog transaction. Native's
shared history and shared ordering children use that original corpus connection.
They do not introduce another database, driver, executor or durable checkpoint.

`completed_view(session, upload, catalog=..., prepare=..., revalidate=...)` exposes
an `UploadCompletedHistory` only within the caller's transaction. The application
retains Native storage and detached source identities across turns; the view's
Session and upload references are explicitly cleared on exit. Native
`current_sources(...)` also clears every supplied structure/journal/source/current
callback on exit, including failures. A retained Native closure consequently
cannot retain the caller's Session.

Each turn checks the original registered job, construction, epoch, namespace,
open-write authority, finalizing/sealed upload phase and catalog interpretation
pin. The immutable shared-history source identity binds the construction scope,
the exact final member-binding digest and the exact complete source-admission
digest. Initial preparation hashes these complete sets once. Member queries do
not rehash every other member or source.

Every selected source has an exact current admission check against the original
memo row, including its validation job and complete endpoint. Each source memo
identity is pinned before the independent Native source atoms can commit.
`verify_all_sources()` runs once in the final publication transaction: it checks
every current source, source count, original memo identity and every final history
binding digest. This final guard includes earlier sources not queried by the last
member. Staged source/history mutation APIs require the open upload phase, so the
sealed phase is an explicit application immutability boundary.

## Terminal policy

The terminal operation still reads and validates every complete staged raw
journal on each terminal attempt. It calls `corpus.add(full_summary)` for each
full tail, then resolves every final retained member history, rejects unrelated
staged journals, runs the full Native corpus validation and checks execution
completion. A previous upload success flag does not replace this raw barrier.

Native completed-source and historical-prefix views do not select semantic
roots. A documentary historical prefix therefore cannot silently join the
terminal selected-corpus semantic union. The existing full-tail `add` calls remain
the sole terminal selection policy. Generic direct terminal validation remains
available with its fresh disposable corpus; the production caller explicitly
supplies the retained completed owner.

Both terminal closure and catalog selection use the same
`_completed_staged_history_closure(...)` helper. It supplies current structure
reads, exact Native selected-delivery support, exact documentary reference
resolution and original documentary incidence. The generic mutable
`_staged_history_closure` remains separate and freshly reads its providers.

## Final receiving and rollback

The final catalog transaction verifies every source, exits the last borrowed
Native view, and retires the original primary owner before deleting the upload
or publishing the collection. Original corpus, memo and namespace receiving are
all required. Physical namespace byte reclamation follows the existing bounded
retirement jobs.

A lost commit reply after a committed publication is received by the same
`ArchiveCatalogFinalizer` using its captured exact publication tuple. It performs
no new Native query, preparation or publication work.

A rolled-back final publication restores catalog metadata, but cannot restore a
closed Native connection. The same catalog actor can finish the original
unchanged-cursor receiving turn by retiring the restored pinned job. It does not
reopen that original. A later maintained scheduler turn can create a fresh
registered owner after bounded namespace retirement, rebuild the current raw
barrier, verify every source again, receive the replacement originals and publish.
Those extra turns are part of the operation, not teardown.

The existing `retire()` protocol can return an incomplete receiving yield when a
Native close acknowledgement is uncertain. The catalog actor's `progressed=True`
then describes only its received unchanged-cursor scheduling turn; it is not
collection publication. The primary owner retains the exact original connection.
A later actor retries that actual close, and publication remains absent until all
required receipts and the final transaction succeed.

Native also exposes `requires_receiving`, a read-only predicate over its original
source cursor, shared-history and ordering children. The application marks the
same `_PrimaryIndex` as closing only when this predicate is true. It performs no
rollback/query against that unavailable Native connection. The next turn receives
the original and retires its registration before yielding without an index cursor
advance. Ordinary authority or semantic rejection does not set this flag and
continues to support an exact source retry.

## Focused development evidence

All attempted observations are retained. `owner-initial-01` failed before owner
execution because metadata and the concurrently edited DDL were temporarily out
of sync. `owner-02` has source identities before and after; it passed five cases
and failed seven at the newly reached global Native ordering factory seam.
The main-only corpus factory could not create `_CorpusOrder`'s separate temporary
database. The coordinated fix explicitly opts into Native's namespaced order
tables and original cursor receiving on the same corpus connection.

`owner-03` passed seven cases: both terminal commit-reply outcomes, final
source-job and final history-binding mutation rejection, both first catalog-member
commit-reply outcomes and the real allocation/pin/lifecycle boundary. Its source
hashes changed during development and are reported as such. `owner-04` passed
three warm catalog authority guards and committed final-publication
acknowledgement loss. Its other three cases received the original connections,
then exceeded the unchanged 30-second reconstruction deadline after a normal
SQLite write-contention deferral in bounded namespace retirement.

The one-case `owner-05` and instrumented `owner-06` preserve that development
failure. `retirement-failure-01.jsonl` records the exact exception:
`sqlite3.OperationalError: database is locked` at `BEGIN IMMEDIATE` in the existing
retirement transition using `sqlite_defer_if_busy=True`. The ordinary retirement
retry interval is 30 seconds. The fault guard was changed to drive the same
bounded retirement coordinator and original physical joins before requeueing a
fresh catalog writer. It did not change a timeout, work cap, driver or product
retry policy.

`owner-07` passed the actual Native cursor-close failure/receiving guard; its other
three cases stopped at pytest setup because `record_property` requires a
compatible JUnit family. The receipt runner now uses `junit_family=xunit1`, and
the previous runner is preserved as `owner_guard_run-v1.py`.

`owner-08` passed all four remaining guards in 84.83 seconds: original Native
cursor-close acknowledgement loss, rolled-back final publication and original
connection-close loss before/after actual driver close. Each later reconstruction
recorded three bounded retirement actors (corpus, memo and directory), all actually
joined/received, followed by three maintained reconstruction turns. Its whole
source tree changed during concurrent development; final pinned evidence remains
separate. The exact 12-case final command is in `FINAL-OWNER-COMMAND.txt`.

## Complete publication oracle boundary

The finite full-publication observer retains the maintained synthetic imported
source proof and real destination publication geometry. It preserves the prior
240-second publication and 360-second process limits, test scrypt work factor 1,
SQLite and in-process TestClient conditions. It records actual original primary
receipts before independent destination verification, and again at container
close. Producer source files and closed prepared-primary scratch are absent
before verification.

The maintained fresh destination reader verifies the committed root, all stored
ciphertext objects and parts, exact physical journals and both member-history
extents. A separate export from authenticated destination custody creates a
hashed plaintext journal/structure/final-binding bank. A baseline-only subprocess
interprets those exact recovered bytes and compares all nine public catalog
tables in a disposable catalog backup. Only `build_id` is normalized. All 129
baseline Native/contract dependency hashes and all seven frozen policy module
hashes remain enforced. The subprocess checks all selected repository import
origins, rolls back its diagnostic generation and returns its actual child-exit
receipt. The live candidate catalog is checked unchanged afterwards.

The baseline process does not reauthenticate ciphertext. Authentication belongs
to the separately recorded maintained destination-reader proof. This finite
observation does not claim installed independent recovery, global cache clearing,
normal-security latency, a memory ceiling or a general complete-path growth bound.

Native frame bytes, validation input, structure bytes, completed-view page rows
and admitted octets, shared-history primitive work, original fact preparation and
query metadata are reported separately. Nested layers overlap and must not be
added. Baseline oracle/export overhead has its own phase and is not credited as
publication work.
