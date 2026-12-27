# Durable operation state

`internal/state` defines portable submission and operation records.
`internal/state/sqlite` is the initial single-mode persistence adapter.
`chmura-server serve --state /absolute/path/state.db` opens it explicitly after
profile/TLS validation and before reporting a listening address, retaining the
handle until shutdown. Initialization failure prevents readiness; the handle is
also closed on later startup errors. Without the flag the server remains
discovery-only, with no database.

`Open` requires an explicit absolute disk path. It creates the database/schema,
but no directories, spaces, projects or other domain objects. Paths are encoded
as file URIs so literal `?`/`#` characters cannot select an in-memory database or
inject connection options. The caller owns file permissions and backup policy.
This is the control-plane database, never correctness state on a CLI machine.

The pure-Go `modernc.org/sqlite` driver preserves the CGO-free release model.
Version 1.59.0 supports the existing Go 1.25 floor; later minor versions require
Go 1.26. Connections use FULL synchronization, foreign keys and a five-second
busy timeout. Opening does not change the persistent journal mode; new databases
use SQLite's rollback journal. Setting WAL during concurrent first opens can
return SQLITE_BUSY even with a busy timeout, so any future journal-mode change
needs an explicitly coordinated migration. Schema initialization is transactional
with an immediate write lock and a version check; unsupported versions are
rejected. Schema version 2 upgrades version-1 acceptance records in the same
transaction, retaining identity, key bindings and intent and assigning initial
pending progress. Failure rolls back columns, receipts and schema version.
Version 3 adds [desired slot generation history](slot-generations.md), retaining
the existing operation records and receipts.
Version 4 adds [exact process bindings and first-readiness history](process-history.md)
without inferring runtime facts for existing generations.
Version 5 adds immutable terminal process history. Restart admission/currency
reuse these existing tables and operation progress; they add no migration.
Version 6 adds the explicit, initially empty [cluster registry](cluster-state.md).
Version 7 adds the [space registry](space-state.md), bound to existing clusters.
Version 8 adds the [project registry](project-state.md), with names and creation
keys scoped to an existing space.
Version 9 adds [immutable manifest snapshots](revision-state.md), scoped to an
existing project without selecting an active revision.
Version 10 adds [project revision admission](revision-admission.md), with
explicit base comparison and retained desired-selection receipts.
Version 11 adds the singleton [first-administrator record](../architecture.md#installation-bootstrap).
Opening a database creates an empty table. The local `init` command explicitly
binds the administrator, token digest and idempotency key hash.
One connection per handle bounds local contention; independent handles still
rely on database constraints, not a process mutex.
Under a write lock, the driver may spend the busy timeout before returning the
context cancellation cause; it does not promise immediate interruption of that
wait. Callers must bound shutdown/retry policy accordingly.

## Acceptance and replay

`Accept` takes an already authorized scope, an opaque idempotency key, an
operation kind and canonical intent bytes. The domain caller must validate the
request, check scope existence/access and encode it deterministically. The
payload may contain secret references, never secret values. Acceptance does not
create domain objects, authorize execution or choose a runtime generation.

A unique constraint on scope and the SHA-256 key hash binds the first acceptance
to one stable operation ID, kind and immutable intent. Matching retries return
that record even after reopening the database. Changed kind or intent returns
`state.ErrConflict`, preserving the first record. Another scope has an
independent key namespace. Raw keys are not stored. `Get` also requires the
authorized scope; missing or other-scope IDs return `state.ErrNotFound`.

Insertion and conflict detection use SQLite's atomic unique constraint. No
read-before-insert race or mutable receipt is involved. A canceled or lost
response may follow a committed insert; retry the same request to recover its
ID. Acceptance retries also return the latest progress and terminal result;
they never reset a completed operation. No acceptance records are deleted or
expired by this adapter.

## Progress and terminal results

New acceptances start `pending` at version 1 with no result. The owner's `Update`
request carries the authorized scope, operation ID, expected version, its own
opaque idempotency key, target status and canonical result. Update keys have a
namespace per operation, separate from the scope's acceptance keys.

Pending operations can become `running`, `failed` or `canceled`; running ones can
become `succeeded`, `failed` or `canceled`. Success requires prior running state.
A terminal result must be nonempty; running has no result. Terminal state/result
never changes or resumes. A `canceled` record acknowledges the owner's completed
cancellation decision; writing it does not stop a worker or runtime resource.

One immediate transaction compares the version, advances the state and stores
the update key/intent receipt. Concurrent different keys at the same version
cannot both advance. Rejected updates reserve no key. A missing/foreign-scope
operation returns `ErrNotFound`; stale versions, forbidden transitions and key
reuse for another version/status/result return `ErrConflict`.

Matching retries return the **current** snapshot and report no new change, even
after later transitions. Replaying an earlier start therefore acknowledges its
receipt without restoring running state. Reusing even a historical key with a
different intent conflicts. A new key cannot rewrite a terminal result. Receipts
are retained; no pruning/expiry policy is implemented.

Storage failure rolls back both progress and receipt. Cancellation on a failed
update retains the context cause, including a busy error from transaction start
after the timeout expires. A lost response can still follow a committed update;
retry the same request to recover its receipt. The returned change flag reports
a newly committed transition, not worker ownership or execution permission.

## HTTPS operation snapshot

With `serve --state`, `GET /v1/operations/{operation}` accepts the operation ID
returned by deploy or cluster apply submission over HTTPS. Send the bootstrap
administrator's Bearer token. The administrator has installation-wide access.

`200 OK` returns `operation-id`, `kind`, `status`, and `version`. The version
belongs to operation progress and increases on each recorded transition. The
response carries `Cache-Control: no-store`. The lookup reads current progress
of an atomically accepted deploy or cluster apply, including after a later
request advances the desired revision. A verified failed deploy includes `failure-cause`
when recorded by deploy preflight, startup completion or the readiness deadline.
Known causes are `image-digest-required`, `unsupported-plan`, `agent-node-required`,
`startup-timeout`, `runtime-exit`, `instance-lost`, and `readiness-timeout`. Deploy preflight can fail a
pending operation, or a running one that has no admitted generation yet. Accepting a newer deploy of the project cancels the ones that
are still open in the same transaction, with the cause `superseded`. Intent, raw terminal results, and internal operations remain
private.

`start-problem` tells [what keeps the process from
starting](../cli.md#why-an-application-does-not-start). While the deploy runs, it is what
the node reported last. It is not part of the recorded progress, so it changes without a
new `version`. After the cause `readiness-timeout` it is the recorded last one, if no
process had started. After `runtime-exit` it is `container-not-started` if the start
command never ran. It explains a failure but is no `failure-cause`.

Missing or invalid credentials return `401` with a Bearer challenge. Unknown
IDs and internal operations return `404` after authentication.

The Go client's `Operation` method reads this snapshot. The CLI uses it for
[`chmura operation inspect`](../cli.md#inspect-a-deploy-operation).

## HTTPS operation events

`GET /v1/operations/{operation}/events` uses the same Bearer credential and
accepted operation IDs as the snapshot endpoint. A successful response is
`text/event-stream` with `Cache-Control: no-store`. Each `operation` event
contains the snapshot as JSON in its `data` field.

While the operation runs, that snapshot has no `start-problem`. A `start-problem` event
follows it, if the node reported one, as `{"start-problem":"image-not-found"}`. It holds
until the next such event or the last snapshot. An empty object means that the node no
longer reports a problem. The server looks every 500 ms, so it can skip a short change.
Clients must skip event types that they do not know.

The server sends the current snapshot when the stream opens, then reads durable
progress every 500 ms and sends a new snapshot when its version advances.
Intermediate versions can be skipped. Each new connection starts with the
current snapshot. A comment keeps an idle stream active every 15 seconds.

The stream closes after sending a `succeeded`, `failed`, or `canceled`
snapshot. Client disconnect and server shutdown also stop streaming. If a
connection ends before a terminal snapshot, the last event is the last observed
state. The client can reconnect for the current snapshot.

The Go client's `WatchOperation` checks the stream response and operation IDs,
and visits each received snapshot in version order. It uses the client's
ordinary connection deadline for response setup and a 45-second idle timeout
between complete SSE frames. The CLI uses it for
[`chmura operation watch`](../cli.md#watch-a-deploy-operation).

## Limits and next increments

Recorded progress/results alone carry no worker lease, revision admission or
execution permission. The [generation store](slot-generations.md) now serializes
desired slot admissions and retains their history. It does not fence runtime
workers; competing work still needs domain authorization before execution.
The runtime adapters must not be exposed as durable public operations yet.

The [restart admission/current-operation contract](slot-generations.md#automatic-restart-admission-and-currency)
now binds a closed predecessor to a running restart operation and its successor.
The owner must validate private intent and terminal evidence, serialize execution
and recheck currency before each step; recorded facts are not runtime permission.
Engine-intent encoding, reconciliation/finalization, PostgreSQL/HA, typed query
generation, identity bootstrap, agent channel and API/CLI operations follow
separately. The few SQL statements here are private to the SQLite adapter;
portable state records contain no SQLite or Kubernetes types.

Tests use real temporary disk databases, including reopen, independent handles,
concurrent acceptance/progress, historical update replay, immutable terminal
results, scoped reads, canceled locked writes, storage-failure rollback,
version-1 migration and migration rollback, literal paths and unsupported schema
versions. No live workload or production database is accessed.
