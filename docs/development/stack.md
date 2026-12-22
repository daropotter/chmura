# Technical stack

The guiding principle is **don't reinvent the wheel**: Chmura is a thin,
opinionated layer over k3s, assembled from proven libraries. The library choices
below are candidates to confirm in code as each subsystem lands. The rationale
for the settled choices is in the [engineering decisions](decisions.md).

## Language and runtime

- **Go** — module floor `go 1.25` (development on 1.25.5). CI reads
  `go-version-file: go.mod`, so the floor is also the CI version.

## Artifacts (separate binaries)

- `chmura` — the CLI (the primary interface).
- `chmura-server` — control plane, API, and state database. Stateless (all state
  in the DB).
- `chmura-agent` — the cluster agent; dials out, mTLS, a reconciler.
- `chmura-dev` — the local development profile (a separate tool; ordinary
  `chmura` commands work against `local:dev` unchanged).

## Libraries (candidates — to confirm in code)

| Area | Candidate | Note |
|---|---|---|
| CLI + layered help | `spf13/cobra` | command groups, "did you mean", exit codes |
| Config + precedence | `spf13/viper` | defaults → `chmura.yaml` → `chmura.local.yaml` → flags |
| HTTP/JSON/SSE API | `go-chi/chi` + stdlib `net/http` | SSE is trivial |
| State DB (single mode) | SQLite (embedded) | "single mode" |
| State DB (HA mode) | PostgreSQL (external, replicated) | "HA mode", any load balancer |
| DB layer | `sqlc` | one portable query set, a generated package per engine; schema per engine |
| Agent ↔ control plane | gRPC (bidi stream) + mTLS | outbound; the agent has its own identity |
| k3s engine | `k8s.io/client-go` | Instance target resolution in `internal/engine/k3s`; k8s objects remain private. `controller-runtime` remains a candidate for reconciliation. |
| YAML manifests | `goccy/go-yaml` | Safe string encoding in `init`; shared parsing and validation in `internal/manifest` |
| Image references | `distribution/reference` | Syntax validation in the portable instance planner; registry resolution follows later |
| Credential store | `zalando/go-keyring` | token in the OS store, only a reference in config |
| Secrets at rest | stdlib AES-256-GCM, envelope | installation key in a file outside the state DB; a KMS driver later |
| PKI / mTLS | stdlib `crypto/x509`, `crypto/tls` | reach for step-ca/cfssl only if hand-rolling gets heavy |
| Interactivity (optional) | `charmbracelet/gum` (subprocess) | never business logic |
| Interactive channel | WebSocket (public leg) | `app exec`, `app shell`, `port-forward`; relayed to the agent over gRPC |

Single-mode operation acceptance now uses SQLite through the pure-Go
`modernc.org/sqlite` driver, without changing the Go floor or CGO-free releases.
The [initial state adapter](operation-state.md) owns its small private SQL
surface. The server can explicitly open it with `serve --state`; operation
endpoints, PostgreSQL/HA and typed query generation remain later increments.

See [Manifest validation](manifest-validation.md) for the currently implemented
schema subset and parser guarantees.

## Public contracts (from the docs — do not break)

- Public API: **HTTPS + JSON + REST-like + SSE**; `202 Accepted` + an operation
  id for long operations.
- Agent channel: **mTLS**, a separate identity, outbound, reconciling even when
  the connection is lost.
- **`chmura.yaml` never contains an escape hatch to the engine.** Engine
  differences surface only as capabilities and degradation.
- Chmura keys and enum values are **kebab-case**; `UPPER_SNAKE_CASE` only for
  environment variables.
- Every state-changing request carries an idempotency key; a deploy carries the
  base revision it expected.
