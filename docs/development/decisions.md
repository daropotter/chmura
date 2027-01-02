# Engineering decisions

Settled decisions about **how Chmura is built** — the stack, the workflow, the
toolchain. Each entry records the decision, the reasoning, and any consequences,
so the *why* survives.

This is distinct from [`docs/decisions.md`](../decisions.md), which records
**product and model** decisions for users. This log is for contributors.

---

## Base language: Go

Every artifact (`chmura`, `chmura-server`, `chmura-agent`, `chmura-dev`) is
written in Go.

**Why.** The architecture calls for self-contained static binaries — Go's native
territory. The execution engine is k3s, and the whole control ecosystem
(`client-go`, `controller-runtime`) is in Go; the agent is a reconciler, which is
literally the controller-runtime pattern. The agent dials out over a long-lived
mTLS connection — idiomatic Go with gRPC streaming. The CLI contract (layered
help, "did you mean", command groups, config precedence) maps onto cobra + viper.

**Consequences.** One language across all artifacts, with no CLI-vs-API split.
Rust was rejected (slower iteration, weaker k8s ecosystem); Python/PHP/C# for the
single-binary distribution and the reconciler.

## Monorepo

One repository, one `go.mod`, binaries as `cmd/<artifact>`.

**Why.** The four artifacts share types, contracts, and logic (the model, the
API, PKI). A monorepo gives them one versioning story, one pipeline, and no drift
between binaries. See the [repo layout](layout.md).

## `internal/` is layered by role, not split by plane

Packages under `internal/` follow the technical layer: contracts, client, CLI,
server, state, engine. User-plane resources (spaces, projects) and admin-plane
resources (clusters, node join tokens) sit side by side in each layer. There is
no `user` or `admin` package tree.

**Why.** The two planes are one CLI and one API, split only by permission. A
plane is therefore an attribute of a request, not a place in the code. Splitting
packages by plane would duplicate the model or force a third shared tree for
whatever both planes touch, and machinery such as operations and idempotency
already serves both.

**Consequences.** The permission check happens once, in `internal/server`, before
a handler reaches state; packages below it do not know about planes. A new
resource adds a file to each layer it needs instead of a new top-level package.
See the [repo layout](layout.md) for the current packages.

## Agent ↔ control-plane channel: gRPC (+ mTLS)

The internal agent-to-control-plane channel is gRPC (streaming) over mTLS. The
public API is unchanged: HTTPS + JSON + SSE.

**Why.** A strongly typed contract fits Go; streaming suits reconcile and events;
mTLS gives the agent its own identity. The interactive channel is a separate
decision, recorded below.

## Agent channel listener: its own port

`chmura-server serve` serves the agent gRPC channel on a separate listener,
set with `--agent-listen`. The public HTTPS API keeps its own address. The
agent listener is opt-in and starts only with a node CA.

**Why.** On its own port the channel can require a client certificate from
every connection, so a caller without an enrolled identity fails in the TLS
handshake. A shared port would make the certificate optional, because CLI
users have none, and move enforcement into the application. A separate port
also lets an operator terminate TLS in front of the public API while the agent
port passes through untouched; terminating TLS in front of a shared port would
drop the node's identity. The two audiences can be firewalled separately, and
the existing HTTPS server is unchanged.

**Consequences.** An installation exposes two addresses, and an agent needs
the agent address in addition to the join URL. `chmura-agent connect` takes it
explicitly as `--address`. Advertising it from the server is a later decision. Networks that
allow only outbound 443 need the agent port published on 443 under another
name or address. Selecting the policy by server name on one shared port was
considered and left out: it needs a second DNS name and still rules out TLS
termination in front of the API.

## Agent session: one stream, heartbeats in the protocol

The agent keeps one bidirectional `Session` stream to the control plane. Each
frame is a `oneof` message, and the first message kinds are a heartbeat from
the agent and its acknowledgment from the server. The agent declares the
connection lost after three intervals without an acknowledgment.

**Why.** Later work (assignments, outcomes, events) adds message kinds to the
same stream without a new RPC. A heartbeat in the protocol, answered by the
service, shows that the server process is handling this node. Transport
keepalives only show that the connection is open. Three intervals tolerate a
delayed acknowledgment without hiding a dead peer for long.

**Consequences.** `Handshake` stays a separate unary call that runs before the
session. `chmura status` shows when the server last heard from a node, from memory and
only for information. The server does not yet enforce a heartbeat deadline, because
that needs a decision about what "online" means.

## Agent reconnection: retry only after a first success

`chmura-agent connect` fails at once if its first connection attempt fails.
Once a session has been established, it retries a lost connection with a
doubling, jittered delay for as long as it runs. It stops only on an error
that a retry cannot fix, such as a rejected identity.

**Why.** A failed first attempt is most often a configuration mistake: a wrong
address, missing trust, or an identity that never joined. gRPC reports several
of these with the same status as an unreachable server, so retrying them would
hide the mistake behind an endless loop. After one success the configuration
is known to be good, and a loss is a fact about the network or the server.

**Consequences.** An agent that starts while the control plane is down exits,
and its service manager must restart it. This changes when the agent holds
assigned state that it has to keep reconciling without a connection. From
then on it must start without the server.

## Agent session ownership: the newest session wins

A node has at most one session. A new authenticated session replaces the
node's previous one, which ends with `Aborted`. A replaced agent exits with a
state conflict and does not reconnect.

**Why.** After a network failure the agent notices the loss and reconnects
while the server may still hold the dead session. Refusing the new session
would lock the node out until the server noticed. The replaced agent stops
because two running processes with one identity would otherwise replace each
other in a loop.

**Consequences.** Ownership lives in the memory of one server process, which
is enough for single mode. HA mode needs ownership that all servers share, and
it is decided with the HA adapter. A service manager that restarts the replaced
agent brings the loop back at its restart rate, so one identity directory
belongs to one agent service.

## Assignments: complete desired state, not commands

The server sends a node the complete list of its current assignments. It
repeats the list at the start of each session and after every change. Each
assignment binds one generation to one node and has a version that counts up
per node.

**Why.** The agent reconciles toward a state, so it needs the state rather
than a history of commands. One message covers new work, withdrawn work, and
recovery after a lost connection, and receiving it twice is harmless. The
generation already has a permanent identity and immutable intent, so it names
the work without a second command ID.

**Consequences.** The message grows with the number of slots on a node, which
is small compared with the gRPC message limit. An older
version leaves the list when a newer one is ready, or at once if it was never
ready itself. The server names the processes that must stop in the same message
(see [retirement](cluster-state.md#retirement-of-replaced-generations)).
The server polls its own state once per second per session. A notification can
replace polling without changing the contract.

## Execution: each node's agent runs its own work

The agent of each node runs the generations assigned to that node. It reaches
the k3s API with a kubeconfig that the operator passes explicitly. The control
plane keeps the durable record and decides when a deploy is complete, from
facts that the agent reports.

**Why.** Identity, session, and assignments already belong to a node, so a node
can be limited to its own work. One agent per cluster would need an election
and a takeover after a failure.

**Consequences.** Every node needs access to the k3s API. That access is as
wide as the kubeconfig allows, so operators should limit it to the namespaces
Chmura uses. An agent that prepares k3s itself, and gets access without a
file, is later work.

## gRPC contracts: buf with pinned generators, generated code committed

The agent contract lives in `api/proto/chmura/agent/v1`. `make proto` runs
`buf lint` and `buf generate`, and the generated Go is committed under
`internal/api/agentv1`. A CI job regenerates the code and fails when the result
differs from the commit.

**Why.** Committed code keeps `go build` and `go test` free of a generation
step and of a `protoc` installation. Every tool version is pinned in the
repository: `protoc-gen-go` and `protoc-gen-go-grpc` through `tool` directives
in `go.mod`, and buf through the version in the `Makefile`, which `go run`
verifies against the Go checksum database. buf stays out of `go.mod` because
its dependency graph is large and unrelated to the binaries.

**Consequences.** The pinned versions follow the Go floor. `grpc-go` v1.84 is
the last minor that declares Go 1.25, and buf v1.65 is the last release that
builds with Go 1.25.0 without a toolchain switch. Upgrade them together with
the floor. The first contract is one unary
`Handshake` call. The session stream arrives with the work that needs it.

## Interactive channel: WebSocket on the public leg

Interactive commands (`app exec`, `app shell`, `port-forward`) reach the control
plane over WebSocket, on the same HTTPS listener and with the same authentication
as the rest of the public API. The control plane relays them to the agent over the
existing gRPC stream; that leg does not change.

**Why.** Only the public leg was open; the agent leg is gRPC either way.

- A web UI is a planned client of the same control plane. A browser speaks
  WebSocket natively and cannot open a gRPC bidirectional stream, so a public gRPC
  channel would still need a WebSocket bridge the day the web UI gets a terminal.
- An HTTP/1.1 upgrade on port 443 passes the reverse proxies and inspecting
  middleboxes that homelab and corporate installations sit behind. A public gRPC
  channel would require HTTP/2 end to end.
- The public surface stays one thing: HTTPS with JSON, SSE and WebSocket. No
  protobuf contract is published to clients.

**Consequences.** The control plane translates between WebSocket frames and the
agent's gRPC messages; that translation is written and tested once. Public gRPC
was rejected: its advantage is a pure relay with one `.proto` contract across both
legs, which the browser case removes. The frame vocabulary (input, output, resize,
close, exit code, forwarded streams) and the library are settled with the first
interactive command, not here.

## Single-mode state: SQLite with a pure-Go driver

The initial durable operation-acceptance adapter uses `database/sql` and
`modernc.org/sqlite` v1.59.0. Portable records live outside the adapter.

**Why.** SQLite is the planned single-mode store. A pure-Go driver works with
the existing CGO-free release builds. This version supports Go 1.25; newer
minor versions require Go 1.26, so adoption does not raise the toolchain floor.
Database uniqueness provides acceptance idempotency across independent handles.

**Consequences.** The initial private SQL surface and transactional schema
bootstrap stay small. PostgreSQL/HA and typed query generation remain separate
work. Durable acceptance alone supplies no execution ownership, generation
history or completion receipt. See [operation state](operation-state.md).

## State queries: sqlc with one portable query set

`sqlc` generates the typed query layer for both state engines. Queries are written
once, in a subset both engines accept, and generated into one package per engine.
Schema and migrations are per engine. A query that cannot be made portable lives
in an engine-specific directory next to the shared set.

**Why.** A spike ran sqlc v1.31.1 over sixteen queries taken from the current
adapter and executed the same scenario against SQLite (`modernc.org/sqlite`
v1.59.0) and PostgreSQL 17 (`pgx` v5 through `database/sql`). sqlc parsed the
existing SQLite schema files unchanged. With the rules below the generated Go
differs between engines only in the placeholder syntax of the embedded SQL.

Rules for the portable subset:

- Named parameters (`@name`). `?` is accepted only by the SQLite engine and `$1`
  only by PostgreSQL.
- No `GLOB`. A prefix match is
  `substr(col, 1, length(CAST(@prefix AS TEXT))) = CAST(@prefix AS TEXT)`, which
  is case-sensitive on both engines and needs no wildcard escaping. `LIKE` is not
  a substitute: SQLite's is case-insensitive for ASCII.
- Qualify the columns of `INSERT … SELECT … RETURNING`; sqlc otherwise reports an
  ambiguous column on both engines.
- Every query is a static statement. Column lists composed from Go constants, as
  the hand-written adapter does today, are written out.
- The PostgreSQL schema uses `BIGINT` where SQLite has `INTEGER`, `BYTEA` for
  `BLOB`, and keeps 0/1 flags as integers, so both packages get the same Go types.

**Consequences.** The schema cannot be shared: `STRICT`, `PRAGMA user_version` and
`X''` literals are SQLite-only, so PostgreSQL gets its own migrations and its own
schema-version record. Each engine package is wrapped by an adapter that maps to
the portable `state` records, as the SQLite adapter does now. The existing
adapter keeps its private SQL until the PostgreSQL adapter lands; both move to
generated queries in that work, not before. The spike did not cover transaction
semantics: the SQLite adapter serializes writers with one connection and immediate
transactions, and the PostgreSQL isolation level and locking are decided with the
HA adapter.

## Working method: strict TDD, small steps

Outcome → failing tests → implementation until green → review on the PR → merge →
next small step.

**Why.** Controlled increments; every step is verifiable and reversible. The full
workflow is in the repository's `CONTRIBUTING.md`.

## Conventional Commits

All commit messages and PR titles follow Conventional Commits (`feat:`, `fix:`,
`docs:`, `refactor:`, `test:`, `build:`, `chore:` …).

**Why.** A consistent history, ready for automated changelogs and versioning.

## English for everything in the repo

Everything committed — code, comments, docs, config — is written in English. The
one exception is the project name, "Chmura".

**Why.** The repository is public; a single language lowers the barrier for
contributors.

## Work through pull requests, never directly on `main`

No commits straight to `main`. Every self-contained change goes through a branch
and a PR. Branch names are low-significance (`<type>/<slug>`); the weight is in
the **PR description** (goal, red-test evidence, implementation and difficulties).
The default branch is `main`. A PR merges (squash) after review and green CI.

**Why.** `main` stays green and reviewed; the history is legible through PRs; the
PR description becomes durable "why" documentation for each change.

## Test outcomes; don't fight the framework for cosmetics

Tests assert the intended **outcome** (e.g. "the user is shown they mistyped a
command or flag"), not the byte-exact format. We adapt to cobra/pflag defaults
rather than restyling their output; overrides are only for **semantic** reasons
(e.g. reserving `-v` for `--verbose`, not `--version`).

**Why.** Over-specified tests are brittle and lock in incidental format; fighting
the framework adds code with no user value. The goal is the user noticing the
error, not pixel-perfect output.

**Consequence.** cobra already suggests close commands natively, so a stage that
only reformatted that suggestion was cosmetic and was dropped. Flag suggestions
stay, because pflag offers none — that is real value, not restyling.

## Go floor: 1.23 → 1.25

`go.mod` declares `go 1.25` (development on 1.25.5).

**Why.** Greenfield with no users, so raising the floor costs ~nothing. CI reads
`go-version-file: go.mod`, so the floor *is* the CI version — at 1.23 CI quietly
tested on 1.23 while development was on 1.25.5; this aligns them (no `ci.yml`
change). It also unlocks `t.Chdir` (1.24) and `testing/synctest` (1.25); the
latter will matter for testing the concurrent agent, reconcile loops, and control
plane.

## `init` application detection: a directory walk, not a manifest guess

`chmura init` discovers applications by walking the tree (`--depth 0|1|all`) and
treating any directory that holds a `Dockerfile` as an application, named by the
kebab-cased basename of its directory; the project name is the kebab-cased
basename of the directory where `init` runs. Hidden directories and directories
that contain their own `chmura.yaml` are skipped and not descended into. Two
names that normalize to the same value are a precise error, never a silent rename.

**Why.** Deterministic, declarative-only inference that needs no wizard and
guesses nothing — consistent with "nothing is created silently". The `name` is
recoverable from the filesystem layout, so `init` output is reproducible.

**Consequences.** `docker-compose` remains a product-spec inference source but its
implementation (service-name extraction) is deferred until a YAML parser is
adopted; this PR only scans Dockerfiles.

## Secrets at rest: envelope encryption with a key file

The first secrets driver encrypts each secret value with its own random data key
and wraps that data key with an installation key. The installation key is read
from a private file on the control-plane host, named explicitly when the server
starts. The state database holds ciphertext, wrapped data keys and the identifier
of the installation key that wrapped them; it never holds the installation key.

**Why.** A single-mode installation must work with no external service, which
rules out a KMS as the first driver. Envelope encryption is the shape a KMS
driver has too, so adding one later replaces only wrap and unwrap. AES-256-GCM
from the standard library covers it, in line with the stdlib-first choice for
PKI. `age` was rejected: it targets files and recipients, and here it would add a
dependency without adding anything over a standard AEAD.

**Consequences.**

- A backup of the state database is not a secret leak; the key file is backed up
  separately. Losing the key file loses every secret.
- The server never generates the key file implicitly. A missing or unreadable
  file is a precise startup error, like any other missing thing.
- In HA mode every server reads the same key; distributing it is the operator's
  job until a KMS driver exists.
- Each ciphertext is bound to its secret's scope and name as associated data, so
  a row copied onto another secret fails to decrypt.
- Rotation rewraps data keys under a new installation key without re-encrypting
  values, which is why the key identifier is stored.

The driver boundary is wrap and unwrap of a data key. The flag name and the key
file format are settled with the implementation.

## Restarts are decided by the server, one transaction per failure

The agent reports a failure and the server orders the restart as a new
generation of the slot. The agent does not restart a process by itself.

**Why.** The state database stays the only source of desired state, and the
restart uses the assignment, retirement and report paths that updates already
use. The existing `RestartOwner` runs supervision and restart in one process
that also owns the database, which an agent does not. Its steps are separate
transactions, so an interrupted restart could stay open like the deploys that
used to hang.

**Consequences.**

- A failed application is not restarted while its agent cannot reach the
  server. It is restarted after the agent reconnects.
- The delays are fixed. They are not part of `chmura.yaml`.
- A version that worked before is restarted until it works again, also when a
  restart misses `startup-timeout`. An application whose dependency was down
  comes back without a deploy: its next restart begins at most 5 minutes after
  the last one failed.
- A deploy that never became ready is not retried. It has reported a failure, and
  a version that starts to serve after that would be a surprise.

## A version that missed its startup deadline is stopped in place

The process must stop, because its deploy or restart has failed. The agent does
that by setting the Pod's `activeDeadlineSeconds`, and deletes the Pod only when
the version is given up or restarted.

**Why.** The logs explain why the application did not start, and deleting the Pod
removes them. Copying them to the state database would store whatever secrets an
application writes, and would start a log store of our own. A failed version
already keeps its Pod when its process exits, so both failures now behave alike.

**Consequences.**

- The agent needs permission to patch Pods. Without it the agent deletes the Pod,
  as before.
- A stopped Pod reserves no CPU or memory, but its files stay on the node until
  the next deploy or restart.
- The logs live on the node. They are lost if the node or the Pod is removed.

## A process is checked before it is failed for its startup deadline

`startup-timeout` counts from the process start. When the monitor starts late, it
first gets the time that the required successful checks and one failed check may
take, at most one `startup-timeout`.

**Why.** The deadline used to be decided by the clock alone. An agent that was
restarted while an application started, and returned after the deadline, stopped a
process that worked. The same happened after a gap in access to the k3s API.

**Consequences.**

- A broken application whose deadline passed unwatched fails up to 14
  seconds after the agent returns with the default values, not at once.
- The agent remembers how much of this time a process already used, so a watch
  that keeps breaking does not extend it. Gaps of up to 2 seconds between two
  watches count as used, and of one up to 5 seconds a single second. After a
  longer gap the process keeps what was left, because nobody knows what it did.
  The memory does not survive the agent: every restart allows the time again, and
  an agent that is restarted more often than that does not decide.
- An agent that was itself paused across the deadline checks the process in the
  same way. It notices a pause of more than 2 seconds. At most one second of
  each pause counts as used, so an agent that is paused again and again still
  decides.

## A `healthy` check that a pause of the agent interrupted does not count

When the agent's process or machine is paused during a `healthy` check and the
check fails, the failure is ignored. The next check decides. A pause is noticed
when it is longer than 2 seconds, or than the check's timeout if that is shorter.

**Why.** The timeout of a check goes on during the pause, so the check failed even
if the application answered in time. One pause could restart a working application
with `unhealthy-failures: 1`, and repeated pauses with a higher number.

**Consequences.**

- A broken application is restarted one check later for each pause that hits a
  check.
- While every check is interrupted, the `healthy` rule does not restart anything.
  An exit of the process is still noticed.
- A shorter pause can still make a check fail that needs most of its timeout.

## A readiness check that a pause of the agent interrupted does not count

The rule above also applies to the readiness check: the failure is ignored, and
the application stays ready or not ready as it was until the next check decides.

**Why.** With `unready-failures: 1` one pause made a working application not ready.
With `successes` above 1 a pause during the start made it begin to count again.

**Consequences.**

- An application that broke is noticed one check later for each pause that hits a
  check. While every check is interrupted, its readiness does not change.
- The startup deadline still applies. After a pause of more than 2 seconds across
  it, the application is checked first, as before.
- When the agent loses the observation of the process, for example because the
  connection to the runtime breaks during the pause and cannot be restored at once,
  it starts to check the process anew. The application is then not ready until it
  has passed the checks again.

## The checks go on when the runtime ends a watch

The runtime ends every watch of a process after some time, by default 30 to 60
minutes. The agent then opens a new watch and looks at the process again, while its
checks go on. If that fails, or takes more than 5 seconds, the observation is lost as
before: the checks stop and start anew.

**Why.** Each end of a watch stopped the checks for about a second and reset their
counters. An application that hung at that moment was restarted later than
`unhealthy-failures` says, and a start with `successes` above 1 took longer. While
the server was away, the checks did not start again at all until it answered.

**Consequences.**

- For up to 5 seconds the checks run without knowing whether their process still
  runs. Its exit in that time is found by the new look at it.
- There is one attempt. When the runtime itself restarts, the checks start anew as
  before.
- A watch that lasted less than 5 seconds is not replaced, so a runtime that ends
  every watch at once is not asked without a pause.

## A watch starts from the current state

The agent watches a process from the current state of the runtime, and reads the
process once more after the watch opens. It does not ask for the changes since the
last one that it knows.

**Why.** The runtime remembers only the recent changes of all processes on the
cluster. For a process that did not change for long it refused the watch, and every
later attempt too. The checks then never started again, and an application that hung
was not restarted. This could follow every end of a watch and every restart of the
agent.

**Consequences.**

- The start of an observation costs one more read.
- The first states in a watch can be older than the one that the agent has read. It
  compares their versions and ignores the older ones.
- The agent needs no further permission. Listing the processes would also give a
  version to start from, but needs the permission to list them.

## A deploy that does not become ready in time fails

The server fails a deploy with the cause `readiness-timeout` when it is not ready
within `readiness-timeout`. The default is 5 minutes, or `startup-timeout` plus 3
minutes if that is longer.

**Why.** Such a deploy used to stay `running` without end while its node's agent was
away, and also with a connected agent when the image could not be pulled.
`startup-timeout` counts from the process start, so it covers neither. A rule about
lost nodes would not cover the second case, and it needs a definition of "online".

**Consequences.**

- A large image on a slow link needs a longer `readiness-timeout`. A node that is
  away for longer costs another deploy.
- A version that became ready while its node was out of contact is stopped if its
  deploy has failed by then. A failed deploy that starts to serve later would be a
  surprise.
- The time is measured in memory. A restart of the server allows it again, and a
  server that restarts more often than that does not decide.
- Deploys that the server runs itself are not covered. The server cannot stop their
  version, and a later deploy would need an agent. A declared `readiness-timeout`
  is refused there, because ignoring it would be silent.

## A start problem explains a deploy but does not end it

The agent reports what keeps an instance from starting, for example a missing image. The
deploy still waits for its `readiness-timeout`.

**Why.** Most of these problems can go away: a registry comes back, an image is pushed
late, another application leaves room. A user who sees the reason can deploy again at
once, which replaces the unfinished deploy.

**Consequences.**

- The value names only what the node proved. Registries answer the same for a private
  and for a missing repository, so `image-access-denied` covers both.
- The cause of a failed pull is known only from the runtime's text. An unknown text
  gives `image-pull-failed`. A new k3s release can change the texts, so check them
  with the k3s acceptance.
- The server keeps the current problems in memory, as it does the last contact. Only a
  failed deploy records its problem.
- `container-not-started` is the exception. The container already has an exit record, so
  the deploy has failed and waiting would not help. The cause stays `runtime-exit`,
  because a new cause would need a change of the state schema and of the protocol.
