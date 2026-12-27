# Durable cluster registry

`state.Cluster` records an explicit installation cluster's opaque, server-assigned
ID and name. A cluster starts empty, as specified in the
[domain model](../concepts/domain-model.md#cluster). Its registration does not
configure an engine, enroll nodes or allocate runtime resources.

`sqlite.Store.CreateCluster` takes a name and an opaque idempotency key. The
caller authorizes installation administration and validates the domain name;
the adapter rejects empty/blank fields and stores the exact supplied name. It
does not infer, trim or normalize names. Each database belongs to one installation.

Names are unique across that installation. The key namespace is cluster creation
within the installation, shared by all callers. One atomic insert binds the
hashed key, name and generated ID. The raw key is never stored. Retrying the same
request returns the original cluster and `created=false`, including after
reopening the database. Reusing the key for another name or requesting an
existing name with another key returns `state.ErrConflict` without a record.
Failed creation does not reserve an otherwise unused name or key. Independent
database handles rely on SQL uniqueness, not a process-local mutex.

`GetCluster` resolves a stable ID; `GetClusterByName` resolves an
installation-wide name. Missing records return `state.ErrNotFound` and create
nothing. Both reads require the caller to authorize installation inventory
access; this adapter provides no authentication or RBAC. A canceled or lost
write response can follow a commit, so recovery repeats the exact creation
request. Existing SQLite busy-timeout/cancellation limits still apply.

Schema version 6 adds the initially empty cluster registry in the same
transactional migration chain as operation/process history. It preserves older
records and rolls back the chain on failure. Opening the database never creates
a default cluster. The registry currently has no rename or delete method; those
future changes must preserve creation receipts and stable identity.

The [space registry](space-state.md) uses existing cluster IDs and prevents
orphan bindings. Tests use temporary databases, independent handles and frozen
migration fixtures, including terminal history preservation and migration-chain
rollback.

## HTTPS cluster registration

With `serve --state`, `POST /v1/clusters` accepts a JSON object with `name`.
Send the bootstrap administrator's Bearer token and one `Idempotency-Key`
header. The JSON body limit is 4 KiB. A successful registration or exact replay
returns `201 Created` with `cluster-id` and `name`. A name or key conflict
returns `409 Conflict`.

[`chmura cluster create`](../cli.md#register-an-empty-cluster) uses this route
and prints the returned cluster ID.

## Desired cluster declaration

`Store.WriteClusterDeclaration` keeps an immutable revision of the validated
[`cluster.yaml`](../reference/cluster.md) bytes for an existing cluster. The
caller authorizes the target and validates the declaration before writing.
Each accepted write records a new revision ID and advances the cluster's version
in one transaction. `Store.CurrentClusterDeclaration` reads the latest revision.
A cluster starts with no declaration.

The first write expects version zero and an empty revision ID. Later writes
must name the current version and revision ID. A stale base returns
`state.ErrConflict`. An exact retry returns the original revision, even after
another write advances the cluster. Request keys are scoped to one cluster and
stored as hashes. Reusing a key with a different base or manifest conflicts.
A missing cluster returns `state.ErrNotFound`.

Schema version 12 adds the initially empty declaration history. The stored
revision provides the declared locations for later enrollment checks. An
accepted revision records desired configuration, independent of any runtime
operation.

## HTTPS cluster apply

With `serve --state`, send the bootstrap administrator's Bearer token to
`GET /v1/clusters/{cluster}/apply-base`. Use the stable cluster ID in the path.
The response contains `base-version` and `base-revision-id`. An existing
cluster with an empty history returns version zero and an empty revision ID.

`POST /v1/clusters/{cluster}/declarations` takes those base fields and a
`manifest` string containing the cluster YAML. Send one `Idempotency-Key`
header. The JSON body limit is 1 MiB. The server validates the manifest before
writing. A missing cluster returns `404`, and stale bases or conflicting
idempotency keys return `409`.

An accepted request returns `202 Accepted` with `operation-id`, `status`,
`revision-id`, and `revision-version`. The `cluster-apply` operation is recorded
as `succeeded` with the selected revision in the same transaction. Success
records the desired declaration. Requests with the same base, manifest bytes,
and key recover both original IDs. Inspect or watch the recorded operation
through the [operation endpoints](operation-state.md#https-operation-snapshot).

## Node join token issuance records

`Store.IssueNodeJoinToken` records an expiring verifier for an authorized
cluster and location. The write transaction reads the current declaration and
requires the location to be present. The receipt contains an opaque ID, the
cluster, location, declaration revision ID, and expiry.

The caller supplies the token digest and a future expiry. Schema version 13
stores only the digest of the credential and hashes the per-cluster idempotency
key. Credential digests are unique within the installation. An exact retry
recovers the original receipt, including after the cluster declaration has
changed. A changed location, digest, or expiry under the same key returns a
conflict. The issuer retains the bearer token for delivery.

With `serve --state`, `POST /v1/clusters/{cluster}/node-join-tokens` accepts an
administrator Bearer token and one `Idempotency-Key` header. The JSON body
contains `location`, `token-digest` (a SHA-256 digest encoded as 64 hexadecimal
characters), and `expires-at` (an RFC 3339 timestamp). For a new issuance, the
expiry must be in the future. The request size limit is 4 KiB.

An accepted issuance or exact replay returns `201 Created` with `token-id`,
`cluster-id`, `location`, `declaration-id`, and `expires-at`. The response
carries `Cache-Control: no-store`. The issuer retains the bearer credential and
receives only the metadata receipt. An unknown cluster or location returns
`404`, an invalid request or expiry returns `400`, and a key or digest conflict
returns `409`.

## Node enrollment state

`Store.RedeemNodeJoinToken` takes the presented token digest, the digest of the
node's DER SubjectPublicKeyInfo, and an idempotency key. The caller must
verify possession of the node key. The token determines the cluster and
location. A fresh enrollment requires an unexpired token and a location still
present in the current cluster declaration.

Schema version 14 stores the node's opaque ID, initial cluster and location,
current declaration revision ID, and public key digest. The node row references
its join token uniquely, so recording the node also consumes that token in the
same transaction. A public key identifies one enrolled node within the
installation. A rejected write leaves the token available for a valid request.

An exact retry with the same token, key identity, and request key returns the
original node receipt. A different key identity or request key for a consumed
token returns `state.ErrConflict`. Enrollment receipts remain stable when later
declarations change. Future node removal must retain the enrollment binding
to preserve single-use semantics.

`Store.GetNode` reads an enrolled node by its stable ID and returns the
enrollment binding: the node ID, cluster, location, declaration revision, and
public key digest. An unknown ID returns `state.ErrNotFound`. The lookup
reports the original binding after later declarations change. An operation
that depends on the current declaration checks it separately.

### Initial client certificate state

Schema version 15 adds the initial client certificate DER to the enrollment
row. `Store.RedeemNodeJoinTokenWithCertificate` uses the caller's local signer
after it reserves the node identity. The node, token consumption, and
certificate commit together. A signing failure rolls back a fresh enrollment.
An exact retry returns the original certificate without calling the signer,
including after token expiry. A previously recorded enrollment without a
certificate can receive one with an exact retry while the token is valid and
its location is still declared. The original node assignment is preserved.

### Node assignments

Schema version 16 records which node must run a generation.
`Store.AssignGeneration` gives a project slot's current generation to one node
of the project's cluster. Assignment versions count up per node and never
repeat, so a receiver can order them and ignore old ones.

The generation identifies the request, so no separate idempotency key is
needed. Repeating it for the same node returns the original assignment, also
after the slot has moved on. A second node for the same generation, a stale
generation, and a node of another cluster return `state.ErrConflict`. An
unknown node or generation returns `state.ErrNotFound`. A rejected request
consumes no version.

`Store.ListNodeAssignments` returns the assignments a node must run, in version
order. An assignment leaves this list when it must stop, as described below, or
when it failed to start. The record is desired state only. Agent sessions deliver it, as
described under [Desired state delivery](#desired-state-delivery). The deploy worker creates
assignments when its configuration
[names an agent node](deploy-acceptance.md#serve-a-configured-single-project).
It assigns a deploy's generation in the transaction that admits it, so an
interrupted server leaves no version without its node.

### Retirement of replaced generations

A version is a deploy's generation together with all its restarts. Schema
version 20 records this as `origin_version`, the slot version of the deploy.

A project keeps two versions at most: the newest one and the newest one that was
ever ready. During an update both run, which is the `surge` replacement mode.
The node supervises both, and either is restarted when it fails. After a failed
update the earlier version keeps running, or its pending restart continues. It
is given up only when a newer version becomes ready.

A project has one application, and its slot is named after it. A deploy that
renames the application therefore continues in another slot, and the same rules
hold across both. Schema version 22 records `deploy_version`, the project's
revision version of the deploy, because slot versions count separately in each
slot.

An earlier release may have left an application running under its old name. After
the upgrade its node stops it, if the newer one was ever ready. If the server
itself had started it, no node has it yet. A server with `agent-node-id` then
assigns it to that node when it starts, together with the current application, so
that both are supervised. Without `agent-node-id` nothing can stop it, so
`chmura status` still lists it if it was ever ready.

A new version that missed its startup deadline must stop, and so must one whose
deploy missed its [readiness deadline](#readiness-deadline-of-a-deploy) or was
canceled before it was ready. The process of one that missed a
deadline is stopped first, and its Pod stays for its logs until the next
deployment. If an earlier run of the version was ready, it stays until the next
restart instead. One that exited has nothing to stop, so its Pod stays in the
same way. `chmura status` describes the newest deploy and lists an earlier version that is still in place.
`chmura logs` reads the newest deploy, or with `--revision` a version that the
status lists.

`Store.ListNodeRetirements` returns a node's other assignments, whose processes
must stop. Once a generation is on this list it never leaves it for another
reason than `Store.RecordNodeRetirement`, which records that the process is
gone (`stopped_at`, schema version 17). An assignment that may still run
returns `state.ErrConflict`. The exception is a version that missed a
deadline. It is listed with `KeepLogs` until the node reports that the process has
stopped and the instance stays (`logs_kept_at`, schema version 23), and a second
time, without `KeepLogs`, once the version is given up or restarted.

### HTTPS node join

With `serve --state`, `POST /v1/nodes/join` accepts a node join Bearer token
(`njt_` followed by 64 lowercase hexadecimal characters) and one
`Idempotency-Key` header. The JSON body contains `csr`, a base64-encoded DER
PKCS#10 certificate request signed by the node's private key. The request size
limit is 4 KiB.

The server verifies the signature before attempting redemption. It hashes the
canonical DER SubjectPublicKeyInfo of the verified key. The token determines
assignment. The CSR subject and extensions have no effect on enrollment.

A successful enrollment or exact replay returns `201 Created` with `node-id`,
`cluster-id`, `location`, and `declaration-id`. Responses carry
`Cache-Control: no-store`. An invalid request or signature returns `400`, an
invalid or unavailable token returns `401`, and an enrollment conflict returns
`409`.

To issue client certificates, pass `--node-ca-cert` and `--node-ca-key` to
`serve --state`. These files contain the installation's node CA certificate
and signing key. An enrollment on a server with a node CA also returns
`client-certificate`, the base64-encoded DER leaf. Its only extended key usage
is client authentication, and its URI subject alternative name is
`urn:chmura:node:<node-id>`. The certificate is valid for up to 30 days,
bounded by the CA expiry. An exact retry returns the saved leaf.
If the CA cannot issue a usable client certificate, the join fails with
`500` and the enrollment write is rolled back.

An agent that needs a client certificate can set `require-certificate` to
`true` in the join request. A server without a node CA returns `503` before
redeeming the token.

### Agent handshake identity

`server.NewAgentService` implements the `chmura.agent.v1` `Handshake` call. It
is served with `server.AgentTransportCredentials`, which requires TLS 1.3 and a
client certificate trusted by the node CA. The service reads the node ID from
the single node URI of the verified certificate, loads the enrollment with
`Store.GetNode`, and compares the certificate's public key digest with the
recorded one. A match returns the recorded node ID, cluster, and location. The
request carries no identity fields.

A trusted certificate for an unknown node, or with a key other than the
enrolled one, returns `Unauthenticated`. A connection without a certificate, or
with one from another authority, fails in the TLS handshake.

`serve --agent-listen <address>` starts this channel on its own listener,
separate from the HTTPS API. The flag has no default and requires the node CA
flags, so a server without a node CA has no agent listener. The channel
presents the certificate from `--tls-cert`. `serve` announces the bound address
after the HTTPS endpoint. Cancellation stops both listeners: in-flight agent
calls get five seconds to finish before their connections are closed. If either
listener stops on its own, the other stops too.

### Agent connection

`chmura-agent connect --address <host:port> --identity-dir <dir>` loads the key
and enrollment receipt that `join` saved, and needs no join token. It checks
that the saved certificate is current and matches the saved key, verifies the
server against system roots plus `--ca-cert`, and presents the certificate on
the agent channel. It then completes the handshake and compares the returned
node ID, cluster, and location with the receipt. A difference is an error.

The command creates nothing. An identity directory without an enrollment is a
configuration error (exit 2).

### Agent session

After the handshake, `connect` reports the assignment and opens the `Session`
stream. The server authenticates the stream the same way as the handshake.
The command runs until it is canceled (exit 130) or meets an error that
retrying cannot fix (exit 1).

The agent sends a heartbeat every `--heartbeat-interval` (15 seconds by
default) and the server acknowledges each one. The agent treats the connection
as lost when the stream ends or when no acknowledgment arrives for three
intervals. The second rule covers a peer that stays connected but silent.

The server remembers in memory when it last heard from each node: a handshake, the
start of a session, or any message in it. `chmura status` shows the time since then
for the node of each version. With the default interval, up to about 15 seconds is
normal for a connected agent. The time only informs. No decision depends on it, and it
starts empty with the server.

Each heartbeat lists every current [start problem](#start-problems) of the node, and
the agent sends one more at once when the list changes. The server replaces what it
knew about the node and keeps the last list while the agent is away. An agent that was
restarted names the versions that it has not looked at yet, and the server keeps what it
knew about those. It accepts only
versions that are assigned to the node, and ignores a cause that it does not know. An
agent of an earlier release lists nothing, and an earlier server ignores the list.

When the server shuts down it ends open sessions at once, so a connected agent
does not hold the server for its shutdown grace period.

A node has one session at a time. When a node opens a new session, the server
ends its previous one with `Aborted`. An agent that is replaced this way stops
with a state conflict (exit 3) and does not reconnect, because another process
is using its identity. The server tracks session ownership in memory. It does
not store or report which nodes are connected yet.

### Desired state delivery

The server sends a node its complete desired state when a session starts, also
when it is empty, and again after every change. The message lists the node's
current assignments in version order, each with its project, slot, generation,
operation, execution intent, and the process that the server already recorded
for it. It also lists the node's
[retirements](#retirement-of-replaced-generations), until the agent reports
that each process is gone. A new process record alone does not trigger a
message. Work that is missing from the message is no longer
assigned to the node. An open session checks for changes every second.

### Assigned work

With `connect --kubeconfig <file>`, the agent runs its assignments through the
k3s API. It uses the file's current context and ignores `KUBECONFIG` and other
default locations. An unusable file is a configuration error (exit 2). Without
the flag the agent stays connected, runs nothing, and says on standard error
that assignments are waiting.

For each assignment the agent creates the instance, or finds the one it
created before, waits for first readiness, and reports the result as described
below. Work that fails for another reason is retried every second.

Work does not depend on the connection. While the agent is disconnected it
keeps checking readiness, also when the server has not heard about the process
yet, because the startup deadline counts from the process start. It sends unanswered reports again in the next
session. After a restart it continues from the process that the server
recorded: it does not repeat a deploy that already became ready or failed. If the
startup deadline passed meanwhile, it
[checks the process first](probe-execution.md#readiness-monitoring). The
agent saves no work on disk, so after a restart it needs the server.

For each retirement the agent deletes the instance, with its graceful shutdown
period, and reports once it is gone. It deletes only an instance that matches
the admitted intent. This also covers an instance that the server never heard
about. The assignments of one slot run side by side.

A retirement with `keep-logs` asks the agent to stop only the process. The agent
sets the Pod's `activeDeadlineSeconds` to a time that has passed. The kubelet then
stops the container within its grace period and leaves the Pod with its logs. If
the k3s API refuses the change, for example because the kubeconfig may not patch
Pods, the agent says so on standard error and deletes the instance instead. An
agent of an earlier release deletes it as well, but it cannot delete an instance
that a newer agent has already stopped in this way. After going back to such an
agent, delete that Pod by hand.

After first readiness the agent supervises the process. It reports when the
process exits, with any exit code, when its `healthy` rule fails, and when its
instance is lost. A failure while the agent was away is found when it returns.
`chmura status` shows the cause.

An instance is lost (`instance-lost`) when the k3s API confirms that it no
longer exists, or that it stopped without a usable record of the exit. A node
drain, an eviction and a deletion outside Chmura end this way. An instance that
is still stopping is not lost yet. Losing contact with the k3s API is not proof
of a failure, so the agent only retries and says so on standard error. An
instance that is lost before its first readiness fails the deploy.

A node can reject an instance before its container starts, for example when it
has no room. The agent then deletes that instance and creates it again, at most
every 10 seconds, until the node accepts it, the deploy misses its readiness
deadline, or a newer deploy replaces it.

### Start problems

When an instance does not start its process, the agent reads from the Pod what holds
it. It says so on standard error once, with the runtime's own text, and again when
the problem or another error of the attempt changes. The deploy still waits, because a
registry can come back and an image can be pushed late.

[Why an application does not start](../cli.md#why-an-application-does-not-start) lists
the problems. They claim only what the node proved.

The container runtime gives the cause of a failed pull only as text. The agent
recognizes the texts of k3s v1.34 and v1.35. A text that it does not know is
`image-pull-failed`, never a guess. The text can use Kubernetes
terms and name registry addresses, so it stays in the agent's output. The agent
leaves out the parameters of an address, because they can hold a signature.

No problem means that the node reported none. The image may still be downloading. A
failure to prepare the network of the instance is only in the events of the Pod. An
image that was built only for another CPU counts as a process that exited
(`runtime-exit`), and its log usually says `exec format error`.

`container-not-started` is different, because nothing starts that container again. It has an
exit record with the reason `StartError`, so the deploy fails with `runtime-exit`. The
server reads the problem from that record and stores it with the failure. The agent never
sends it in a heartbeat, so it also appears with an older agent. The runtime's text is not
in the record. The agent prints it, or the server if it runs the deploy itself. An older
agent does not print it.

A problem stays known until the node accepts an instance or its process starts. The
short time between two attempts does not clear it. `chmura status` shows it for the
current version and for each earlier one, also when a restart cannot start.

A server that runs the deploy itself reads the same from the Pod and follows the same
rules. After a restart it learns the problem again with its next attempt. It prints the
runtime's text on standard error, once for each change, and also creates a rejected
instance again.

### Readiness deadline of a deploy

A deploy that a node's agent runs, or should run, must become ready within the
manifest's `deploy.strategy.readiness-timeout`. Without it, the deploy has 5 minutes,
or `startup-timeout` plus 3 minutes if that is longer. Unlike
`startup-timeout`, this includes the time before the process starts, so it also ends
a deploy whose image cannot be pulled or whose agent does not return.

The deploy worker measures the time in memory from the first pass in which it sees
the deploy running. When the server starts, or was paused for more than about 10
seconds, every open deploy gets its whole time again. Agents first have to
reconnect and deliver the reports that waited. For the same reason no deploy fails
in the first 2 minutes, however short its `readiness-timeout` is. An agent with a
longer `--reconnect-max-delay` than the default may need more.

One transaction then fails the operation with the cause `readiness-timeout`. It
conflicts if readiness was recorded or a newer deploy was accepted, so a report that
arrives just before wins and one just after is refused. If readiness was recorded
but the report was cut off before it completed the deploy, the deploy succeeds. The
earlier version stays assigned. The node stops the new one and keeps its logs, also
if it became ready while the node was out of contact. The process that a late report
names is still recorded, because the logs are found by it. If the agent was also
restarted meanwhile, no report names it, and `chmura logs` finds nothing.

If no process of the version was recorded, the result also keeps its last known [start
problem](#start-problems) as `start-problem`, because the agent forgets it with the
version.

The agent stops such a version through its Pod, and a Pod that is still pulling its image
is stopped only when the pull ends. With k3s v1.34.1 the container of an image that
arrived after the deadline still ran for about a second. Deleting the Pod instead did not
prevent that.

A deploy that the server runs itself has no such deadline yet, because the server
could not stop the version. If its manifest declares `readiness-timeout`, it fails
with the cause `agent-node-required` before anything of it runs. If its node was
removed from the configuration only later, it keeps its deadline. A `pending` deploy
has no deadline either.

### Restart of a failed application

The deploy worker restarts a failed process of the `agent-node-id` node in the
same slot. One transaction records a `restart` operation, a new generation with
the same image, placement and limits, and its assignment to the same node. The
operation is complete at once, because it only orders the restart. The process
of the new generation shows the outcome.

The slot is never shared. The failed generation becomes a retirement, and the
server sends the new assignment only after the agent reports that the failed
instance is gone. Its logs are removed with it.

The first failure restarts at once. Each further failure in a row waits longer:
10 seconds, then twice as long each time, up to 5 minutes. A process that ran
for at least 10 minutes ends the series. The delay is computed from recorded
failures, so it survives a server restart, and a new deploy does not wait for
it. A run that was never ready does not end the series, however long its
`startup-timeout` is. The delay counts from the moment the server recorded the
failure, so the clocks of
the node and the server may differ. A container that could not be started counts
as a run of no length.

A restarted process that fails before it is ready is restarted again. That
includes one that missed its `startup-timeout`: the version worked before, so
what it lacks may come back. Its process is stopped at once, and its logs stay
until the next restart. This goes on while a newer deploy starts and after that
deploy fails, until a newer version is ready.

A deploy that never became ready is not restarted. It has failed.

### Assignment reports

An agent reports the complete observed state of one assignment: the process
identity and start time, whether the process was ever ready, and a failure
before first readiness. The server looks the assignment up by the session's
node and the reported version, so a node can only report its own work.

The server binds the process to the generation. First readiness completes the
deploy, and a startup failure fails it, with the same durable records as a
deploy that the server runs itself. A failure after readiness closes the
process and does not change the finished deploy. The result tells whether the
server holds the reported facts. Repeating a report is safe, also after the
deploy is complete, so an agent repeats it when a connection was lost before
the result arrived. A different process, contradicting facts, and a superseded
deploy are not recorded. A malformed report ends the session with
`InvalidArgument`.

### Agent reconnection

The first connection must succeed. A wrong address, an untrusted server
certificate, or a missing identity ends `connect` at once with a precise error.

After a session has been established, a lost connection is retried. Each
attempt reloads the saved identity, dials again, and repeats the handshake. The
delay starts at `--reconnect-delay` (1 second), doubles after every failed
attempt up to `--reconnect-max-delay` (1 minute), and returns to the start
after a successful handshake. Each wait is a random duration between half the
delay and the full delay. The agent writes each loss and the next wait to
standard error, and reports each new connection on standard output.

The agent stops instead of retrying when the installation rejects the request:
an identity that is no longer enrolled, an assignment that differs from the
saved enrollment, or a saved certificate that has expired.
