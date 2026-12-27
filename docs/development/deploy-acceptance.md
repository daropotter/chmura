# Atomic deploy acceptance

`Store.AcceptDeploy` takes an authorized space/project, the expected base
version and revision ID, canonical manifest bytes and an idempotency key. The
caller validates the manifest and project identity before submitting it. The
manifest carries secret references. For a project's first deploy the base is
version zero with an empty revision ID. Later deploys use the pair returned by
`CurrentRevision`.

One SQLite transaction checks project membership and the base pair, creates a
`pending` deploy operation and an immutable snapshot, then records the desired
revision selection at the next version. The operation's private intent names
the created revision. A conflicting base or failed write leaves the previous
selection intact and creates no operation or snapshot. Each fresh accepted
deploy creates a distinct revision, including when manifest bytes are identical.

The project-scoped operation key identifies the original acceptance. A retry
with the same base and bytes returns that operation's current progress and its
original selection, even after the project advances or the database reopens.
Changing the base or bytes under an accepted key returns `ErrConflict`, as does
reusing the key of a standalone operation. Linked snapshot and selection
receipts derive from the operation ID and use a separate prefix. This lets
deploy acceptance share the existing tables with standalone snapshot creation
and revision admission. The client key is stored only as a hash.

Missing or foreign projects return `ErrNotFound`. A lost or canceled reply can
follow commit, so clients retry the exact request. Starting the operation and
tracking rollout progress belong to the execution workflow.

## Server submission

`server.SubmitDeploy` receives manifest YAML and an already authorized target.
It parses the manifest with the shared validator, loads the project by space
and project ID, and checks that the declared name matches the registered name.
A name mismatch is a project identity conflict. The current milestone supports
one application from a prebuilt image. The shared instance planner validates
the image reference and resolves effective health settings before acceptance.

The revision stores the normalized declaration using deterministic JSON-style
YAML. This preserves quoted strings, YAML field names, and duration types.
Changes that normalize to the same declaration, such as reordered mapping keys
or equivalent durations, replay under the same key. The operation can read the
saved revision to build its execution plan. The submission path performs
portable planning. Image resolution, placement and engine capabilities are
checked when preparing execution.

### HTTPS submission

Before a new submission, send
`GET /v1/spaces/{space}/projects/{project}/deploy-base` with the bootstrap
administrator's Bearer token and the same stable IDs used for the submission.
The server returns `200 OK` with `base-version` and `base-revision-id` from
the latest desired selection. An existing project with no selection returns
version `0` and an empty revision ID. An unknown project or a project in a
different space returns `404`. The response carries `Cache-Control: no-store`.

`chmura-server serve --state` registers
`POST /v1/spaces/{space}/projects/{project}/deployments`. Use the stable IDs of
an existing space and project in the path. The bootstrap administrator has
access to all projects in the installation. The request requires these headers.

- `Authorization: Bearer <administrator-token>`
- `Idempotency-Key: <client-generated-key>`
- `Content-Type: application/json`

Send one JSON object of up to 1 MiB containing the integer `base-version`,
the `base-revision-id` string and the manifest YAML as the `manifest` string.
Copy the base pair from the lookup into the submission. A client may omit
`base-revision-id` when the version is `0`. If another deploy advances the
desired selection between lookup and acceptance, the server returns `409`.

The server returns `202 Accepted` and a JSON object with `operation-id` and
`status`. Retry with the same target, key, base and manifest to retrieve the
same operation. Acceptance records desired state. Execution and rollout are
separate steps.

The server returns `401` with a Bearer challenge if the administrator
credential is missing or invalid, `400` for invalid input, `404` for an unknown
target, and `409` for a stale base or a project or idempotency conflict.
It returns `413` for a body over the size limit, `415` for an unsupported content
type, and `500` for an unexpected backend error.

The Go client exposes `DeployBase` and `SubmitDeploy`. Pass the same stable
target and Bearer credential to both calls. For a new deploy, copy the base
returned by `DeployBase` into the submission. If a submission loses its reply,
reuse the exact submission and idempotency key. Unexpected HTTP responses
return `*apiclient.HTTPStatusError` with the status code, such as `409` for a
conflict. The client uses its existing HTTPS trust, timeout and redirect policy
for both requests and bounds their JSON responses to 1 MiB.

## Prepare a pending deploy for execution

`server.PrepareDeploy` reads an accepted operation by ID and rebuilds the
portable instance plan from its immutable revision using the submission
validator. One SQLite read ties together the operation, both acceptance
receipts, the registered project and its cluster. It also checks the operation
is pending and the selection is the latest for the project.

An unknown or standalone operation returns `ErrNotFound`. A superseded or
non-pending operation returns `ErrConflict`. The returned plan carries its
operation version and revision selection. Preparation is read-only.

## Start a prepared deploy

`server.StartPreparedDeploy` passes the prepared versions and an explicit
idempotency key to `Store.StartDeploy`. One immediate SQLite transaction
checks the operation's project and space, acceptance receipts, revision ID and
selection version. A fresh start also requires the latest desired selection
and the expected pending operation version. It records `running` and the
start receipt in the same commit. Use this entry point for the transition into
`running` on atomically accepted deploys.

Matching retries return the operation's current progress with `started=false`,
including after a newer deploy or a terminal transition. A changed revision
or version conflicts. An independent contender cannot start the same operation
again. Start keys are hashed in a separate namespace from progress updates.
After a lost response, repeat the same start request and key.

The recorded start is a progress transition. Worker ownership, runtime
fencing, placement and image resolution are separate contracts.

## Record the slot generation

`Store.AdmitDeployGeneration` records the execution input supplied by the
owner as immutable generation intent. Its transaction verifies the accepted
deploy revision ID and version, the guarded start receipt, and the current
running operation version. A fresh admission also requires the latest project
selection and the slot version that the deploy expects to replace, which is
zero for an empty slot. The operation can admit one slot generation. Standalone operations and restarts keep their admission paths.

An exact retry reads the current slot head with `created=false`, including
after the operation finishes or a newer deploy advances the selection. The
stored receipt binds the request's generation and canonical intent. The
runtime owner must check currency and ownership before acting on the record.

## Create an instance from the admitted generation

The k3s adapter's `EncodeDeployGenerationIntent` validates the portable plan,
resolved image, namespace, node and resource allocation supplied by the owner.
It freezes those inputs in private versioned data for generation admission and
derives the instance creation key from the deploy operation ID.

`Creator.EnsureAdmittedDeploy` reads the guarded generation and its running
operation in one SQLite snapshot. The lookup also checks the project's latest
revision and the slot's latest generation. The adapter verifies the canonical
intent before creating or reusing the matching runtime instance. Retrying after
a lost reply uses the same generation and creation key.

The owner authorizes the target and serializes conflicting work for the duration
of creation. The returned identity acknowledges creation. Process binding,
readiness and recording the rollout outcome are separate steps.

## Bind the observed process

`Resolver.BindDeployProcess` takes the acknowledged instance and matches it to
the admitted runtime intent. Once k3s reports a container ID and start time,
the adapter records both under the admitted slot generation. SQLite checks the
running operation and current revision and generation in the write transaction.

A retry can recover the same binding from SQLite after a worker restart. The
returned process reference and admitted plan supply the inputs for readiness
supervision.

## Retain first readiness

`Supervisor.AwaitDeployReadiness` observes the exact bound process with the
admitted readiness check. The full Chmura success threshold must be met. After
the monitor stops, SQLite records first readiness under the same current
revision, generation and running operation guards as process binding.

A retry can recover a committed first readiness from SQLite without opening
another runtime watch. The returned history proves the generation reached
readiness during observation. Live traffic readiness requires an independent
publication.

## Complete the single-slot deploy

`Store.CompleteDeploy` records `succeeded` for the expected running operation
version. The same SQLite transaction checks the authorized space, current
revision and slot generation, and the bound process's retained first readiness.
A process with recorded terminal evidence blocks a fresh success.

The result names the completed slot and generation. An exact retry returns the
committed result after reopen or supersession. Changes to the expected version,
slot or generation under the same key conflict. This is the guarded entry point
for fresh success on accepted deploys. Generic progress still records failure
and cancellation and replays previously committed receipts.

The deploy owner also uses `Store.CompleteDeploy` for a verified startup
timeout or a reported exit before first readiness. The transaction verifies
the current revision, generation and exact bound process, then records the
terminal proof and `failed` operation together. An exact retry checks both
receipts. Pending startup, observation loss and caller cancellation remain
inputs to retry and reconciliation.

## Run the prepared deploy

`k3s.DeployOwner.Run` takes the prepared start, chosen slot and generation, and
the instance plan with explicit image digest, namespace, node and allocation.
It validates the instance intent before starting the operation. A shared
process-local slot runner serializes start, admission, creation, first
readiness and completion with other owner actions for that slot.

If the process has yet to start or a step returns an ambiguous error, the caller
can retry the same request. The persisted start and admission receipts and
creation key recover the same generation and instance. After a successful
completion, a retry recovers the acknowledged operation without runtime I/O,
including after a newer revision is accepted.

The caller supplies authorization, placement and the retry or failure policy.
Cross-worker ownership and live traffic readiness publication are separate
from this entry point.

## Dispatch current deployments

`server.DeployWorker` runs periodic passes over accepted deployments selected
by SQLite. Each pass considers current pending work and current running work
with this worker's start receipt. It skips terminal operations, standalone
operations and superseded selections.

Before admission, the worker plans the immutable manifest and obtains placement
and a resolved image from its configured provider. It selects the supervisor
for the registered cluster and invokes the deploy owner. After admission, each
pass reconstructs the owner request from the persisted generation intent so a
server restart or a changed placement response cannot alter that rollout.

### Serve a configured single project

Pass `--deploy-config deploy.json` alongside `--state` to have
`chmura-server serve` start the worker for an existing project. Its installation
configuration supplies the project's k3s access and fixed placement.

```json
{
  "space-id": "sp_example",
  "project-id": "prj_example",
  "kubeconfig": "k3s.yaml",
  "namespace": "shop-runtime",
  "node": "node-a",
  "cpu-milli": 100,
  "memory-bytes": 67108864
}
```

Relative kubeconfig paths resolve from the configuration file's directory. The
kubeconfig uses its current context and must allow creating, reading,
watching and deleting Pods in the existing namespace. Without permission to delete them,
an instance that the node rejected, for example because it is full, stays and the
deployment cannot continue. The server must be able to reach the
Pod address for the manifest's HTTP or TCP readiness check. Use a prebuilt
image declared by digest in `chmura.yaml`.

Add `"agent-node-id": "<node-id>"`, the ID that `chmura-agent join` printed, to
have that node's agent run the project's deployments. The server then only
starts each deployment, records its generation, and
[assigns it to the node](cluster-state.md#assigned-work). It does not run the
work itself, so a deployment waits until the agent is connected with
`--kubeconfig`, but no longer than its
[readiness deadline](cluster-state.md#readiness-deadline-of-a-deploy). The node must be enrolled in the project's cluster, and the
server needs `--agent-listen`. The agent's kubeconfig must allow creating, reading,
watching, patching and deleting Pods in the namespace. Without permission to patch
them everything works, except that a version that missed its `startup-timeout` or
readiness deadline is removed together with its logs.

A later deployment of the project updates the running application. The node
runs both versions until the new one is ready, and then
[stops the earlier one](cluster-state.md#retirement-of-replaced-generations). A
failed update leaves the earlier version running. This also works when the
server itself ran the earlier version, and when the new manifest gives the
application another name. Without `agent-node-id`, the worker runs only the
first deployment of a project. A later one, and one that declares a
`readiness-timeout`, fails with the cause `agent-node-required` before anything of it
runs, and a running version is not touched. That includes a deployment that an
interrupted server had started but not yet given to a node.

`node` stays the name of the Kubernetes node.
The server's own `kubeconfig` is then used only to read logs. Do not add or
remove the field while a deployment is running. If it is removed, an update that a
node already has, or a first deployment that declares a `readiness-timeout`, stays
with that node. Its agent finishes it as long as the server runs with
`--agent-listen`, up to the readiness deadline. Until then the server names the node
on standard error.

The worker records `failed` before anything of an accepted deployment runs if the
configured placement requires a digest that the declaration lacks or the
executor rejects its readiness plan. When writing this result, SQLite checks the
current desired revision and operation version, and that a started deployment has
no admitted generation.

The worker receives only operations for the configured space and project. The
server waits for worker shutdown before closing SQLite. An installation started
without `--deploy-config` provides the stateful acceptance and inspection API.

## Read project deployment status

`chmura status <space-id>/<project-id> --endpoint <https-url>` reads
`GET /v1/spaces/{space}/projects/{project}/status` with the bootstrap
administrator's credential from `CHMURA_TOKEN`. It uses the installation's
usual TLS options.

The response pairs the current accepted desired revision with its operation
progress and any retained process observations in one SQLite snapshot. An
existing project without a current accepted deploy returns an empty deployment.
A foreign or missing project returns `404`. The CLI reports a verified failure
cause when the deploy operation recorded one. First readiness and any terminal
cause describe recorded process history. Live traffic readiness has its own
publication contract.

After a restart the process facts describe the latest process, and `restarts`
counts the restarts since the deploy. Logs are read from the latest process as
well.

`node` is the node that the deploy is assigned to. It is absent before a node is
chosen and when the server runs the deploy itself. Its `last-contact-seconds` is the
time since the server last
[heard from the node's agent](cluster-state.md#agent-session), or `null` when it did
not since the server started. The CLI prints it as `last contact 12s ago`.

`start-problem` tells what the node last reported about a version, or its latest
restart, whose process does not start. The CLI prints it as `Start problem:` with a
short explanation. [Why an application does not
start](../cli.md#why-an-application-does-not-start) lists the values. The field is absent when a process is
recorded and when the node reported no problem. It can appear next to a `succeeded`
deployment. A later restart then cannot start, and the agent keeps trying without a
limit. While the agent is away the value is as old as the last contact.

After a deploy ran out of time, `operation` has the `start-problem` that the failure
recorded instead. The CLI prints it as `Last start problem:`, unless a late report named
a process. A deploy whose start command never ran keeps `container-not-started` next to
its process facts, and the CLI prints `Process start: failed`.

`earlier-versions` lists the versions of earlier deploys that are
[still in place](cluster-state.md#retirement-of-replaced-generations): during an
update, after a failed one, and when no node can
[stop the version](cluster-state.md#retirement-of-replaced-generations) that a
renamed application replaced. The slot of such a version differs from the
current one when the update renamed the application. Each entry has its `slot`,
revision, `node`, `restarts`, `start-problem` and process facts. The list is absent when there is none.
[Logs](#read-application-logs) belong to the current deploy unless a revision is
named.

## Read application logs

`chmura logs <space-id>/<project-id> --endpoint <https-url> --tail 100` reads
a finite log snapshot for the project configured by `--deploy-config`. It
uses the same credential and TLS options as `chmura status`. Standard output
contains the application log bytes, including their original whitespace.

The HTTPS route reads the bound process for the current deploy and slot
generation. The runtime verifies the exact process before and after the
read. The server confirms that the project still selects that process before
returning any bytes. This supports a running or exited process whose logs are
still available. After a `startup-timeout` the agent stops the process and
[keeps its logs](cluster-state.md#assigned-work) until the next deployment or
restart. The kubeconfig must allow reading Pods and their logs.

While an earlier version is still in place, `--revision <revision-id>` reads its
logs instead. The ID is the one that `chmura status` shows for it, and the current
deploy's own ID works as well. The CLI then reads
`GET /v1/spaces/{space}/projects/{project}/revisions/{revision}/logs`, which has
the same rules and limits. The logs come from the latest process of that version.
A revision that is no longer in place, or whose restart has no process yet,
returns `404`, and so does a server without this route. Both routes return `409`
if the process has stopped and its instance is gone, or if it changes during the
read.

The default tail is 100 lines and each response is bounded to 1 MiB. Request
fewer lines if a snapshot exceeds the limit.

## Run the k3s acceptance test

`TestDeployOnK3s` starts with a fresh state database, bootstraps the
administrator, and registers the cluster, space, and project through the CLI
over HTTPS. It restarts the server with the deployment worker configured for
that project. Against a disposable k3s cluster, it deploys a digest-pinned nginx
image, checks recorded HTTP readiness with `status`, and reads the successful
request with `logs`. The test requests deletion of its generated namespace on
completion.

`TestAgentDeployOnK3s` covers the same deployment through a node's agent. It
also applies the cluster declaration, issues a join token, enrolls a node with
`chmura-agent join`, and connects it with `--kubeconfig`. It checks that the
deployment was assigned to that node and that a restarted agent leaves the
running instance alone. It then updates the application twice. The first update
replaces the running version. The second never becomes ready, so it fails and
the earlier version keeps running.

`TestAgentRestartOnK3s` covers an application that fails after it was ready. It
ends the process once while the agent watches and once while the agent is away,
and then deploys a version whose `healthy` rule fails. It checks that each
failure is restarted in the same slot, that the second failure in a row waits,
and that a working version is left alone. Finally it deletes the instance
outside Chmura and expects a new one. It runs `kubectl exec` to end the
process, so `kubectl` must be installed and allowed to do that.

`TestAgentLastWorkingVersionOnK3s` covers the version that serves while a later
deploy does not become ready. It ends the serving process once during an update
that never becomes ready and once after that update has failed. It checks that
the failed update is stopped but keeps its logs until the next deploy, that the
version comes back each time without disturbing the update, that `status` shows
it as the earlier version still in place, that `logs --revision` reads its logs
for that long, and that a good update then replaces it. It uses `kubectl exec`
as well.

`TestAgentRenameOnK3s` covers a manifest that names the application differently.
The old name serves, and is restarted after a failure, while the new one does
not become ready and after that deploy has failed. A new name that becomes ready
replaces the old one, and so does going back to the old name. It uses
`kubectl exec` as well.

Run from an environment that can reach both the k3s API and Pod addresses.
The kubeconfig's current context needs permission to create and delete
namespaces, to create, read, watch, patch and delete Pods, to read their logs, and
to run `kubectl exec` in them. The node
must be able to pull the image from Docker Hub.

```bash
CHMURA_TEST_K3S_KUBECONFIG=/path/to/disposable-k3s.yaml \
CHMURA_TEST_K3S_NODE=node-a \
  go test ./internal/servercmd -run '^Test(Agent)?(Deploy|Restart|LastWorkingVersion|Rename)OnK3s$' -v -count=1 -timeout=8m
```

Where the host cannot reach Pod addresses, for example with Docker Desktop, run
the tests inside a disposable k3s container. Set `GOARCH` to the container's
architecture:

```bash
docker run -d --privileged --name chmura-k3s --tmpfs /run --tmpfs /var/run \
  rancher/k3s:v1.34.1-k3s1 server --node-name node-a
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go test -c -o /tmp/servercmd.test ./internal/servercmd
docker cp /tmp/servercmd.test chmura-k3s:/servercmd.test
docker exec -e CHMURA_TEST_K3S_NODE=node-a \
  -e CHMURA_TEST_K3S_KUBECONFIG=/etc/rancher/k3s/k3s.yaml chmura-k3s \
  sh -c 'mkdir -p /tmp && /servercmd.test -test.run "^Test(Agent)?(Deploy|Restart|LastWorkingVersion|Rename)OnK3s$" -test.v'
docker rm -f -v chmura-k3s
```

The standard test suite skips these tests when both variables are unset.
