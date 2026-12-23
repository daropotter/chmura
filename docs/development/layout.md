# Repository layout

A monorepo: one module, one `go.mod`, the binaries as `cmd/<artifact>`. The
inside of `internal/` is layered by role and fills in as the code lands; we don't
decompose ahead of the architecture.

```text
chmura/
├── cmd/                      # thin binary entrypoints (main.go + flags)
│   ├── chmura/               # the CLI (primary interface)
│   ├── chmura-server/        # control plane + API + state DB (stateless)
│   ├── chmura-agent/         # cluster agent (dials out, mTLS, reconcile)
│   └── chmura-dev/           # local development profile
│
├── internal/                 # all private logic (Go's import boundary)
│   ├── api/                  # JSON contracts shared by clients and the server
│   │   └── agentv1/          # generated Go for the agent gRPC contract
│   ├── apiclient/            # HTTPS client of an installation
│   ├── cli/                  # the chmura commands
│   ├── server/, servercmd/   # the control-plane API and its command line
│   ├── state/                # portable records; state/sqlite is the adapter
│   ├── engine/k3s/           # the k3s engine adapter
│   └── …                     # manifest, deployment, probe, supervision, identity
│
├── api/                      # contract sources
│   └── proto/                # gRPC agent ↔ server (mTLS)
│
├── docs/                     # the public specification and these dev guides
│
├── go.mod / go.sum
├── Makefile                  # build/test/vet for all artifacts
└── .gitignore
```

## Layout rules

- `cmd/<artifact>/main.go` is **thin** — it parses flags and calls into
  `internal/`.
- All logic lives under `internal/` (the private import boundary). Reach for
  `pkg/` only when something is meant to be imported by external projects — not
  yet.
- Whatever is shared between binaries (the model, contracts, version, PKI) also
  lives under `internal/`.
- Packages are layers, not planes. User-plane and admin-plane resources share
  each layer; the plane is a permission checked in `internal/server`. See the
  [engineering decisions](decisions.md).
- `api/proto/` holds the gRPC contract sources, one versioned package per
  directory (`chmura/agent/v1`). `make proto` lints them and regenerates the
  committed Go code under `internal/api/`. See the
  [engineering decisions](decisions.md).

## Why a monorepo

The four artifacts share types, contracts, and logic (the model, the API, PKI). A
monorepo gives them one versioning story for those contracts, one pipeline, and no
drift between binaries. See the [engineering decisions](decisions.md).
