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
mTLS gives the agent its own identity. WebSocket remains open only for the future
interactive channel (`app exec`, `port-forward`) — a separate decision.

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
