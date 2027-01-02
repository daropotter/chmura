# Instance supervision

`internal/engine/k3s.Supervisor.Monitor` joins runtime observation and the
readiness/healthy monitors for one explicitly selected running container
generation. The owner supplies its portable plan and retained `EverReady` fact.
The resolver and network runner use explicit clients/options; no local
kubeconfig or implicit instance selection is involved.

Checks start only after the runtime snapshot is joined to a watch. Readiness
uses the actual process start time, the full consecutive thresholds and any
known prior first readiness. An independent healthy check starts after first
readiness, or immediately when that fact is already known for this generation.
Losing readiness does not pause or reset healthy monitoring. An omitted healthy
rule or process-only healthy rule schedules no extra probe. Readiness failures
alone do not stop a previously ready process.

The first terminal worker cause cancels the observation and both monitors. The
method waits for their cleanup, including active network dial callbacks, before
returning. Parent cancellation/deadline takes precedence on return. Causes retain
their meaning: `ErrStartupTimeout`, `ErrUnhealthy`, runtime unavailability or
replacement, and `ErrObservationLost` are distinct. In particular, losing a watch
is not evidence of an application crash or a failed health check. A watch that the
API server ends after its time limit is [replaced](probe-execution.md) without
stopping the checks.

A runtime-reported exit of the selected generation is further distinguished by
`ErrInstanceExited`/`InstanceExitError`, retaining identity, version and exit
facts while remaining an unavailable instance for existing callers. Incomplete
or unknown reports and explicit deletion stay distinct.

After canceling and joining all checks, the supervisor wraps a reported exit or
an independent healthy threshold failure in `RestartNeededError`. Its unwrap
chain preserves the original cause and exit facts. A reported exit, including
code zero, produces this stay-alive decision even before first readiness or
without an opt-in healthy rule. Healthy failure requires that rule's own check
and prior first readiness. Startup timeout remains a failure; observation loss,
replacement, deletion, generic unavailability and owner cancellation do not
become restart decisions. Parent stop during cleanup still takes precedence.

The decision retains the exact generation and an independent snapshot of the
effective portable plan. The owner can call `Request(previous, next)` with the
original creation request and an explicit successor key/allocation. This
performs no I/O and validates the observed plan and the restart executor's
existing constraints. Equivalent omitted defaults are accepted; changing both
requests to another matching plan is rejected. Constructing a request neither
authorizes a write nor acquires slot ownership. The owner must drain/stop the
reporter, authorize and serialize the operation, and persist it before execution.

Readiness callbacks run serially, publish the initial state and changes, and
must return promptly without outbound I/O. Any current readiness is revoked
locally when monitoring ends, while its `EverReady` fact is retained. This
invalidation is not an assertion that a probe failed: the caller must also
inspect the returned cause. No callbacks run after the method returns.

The initial loop supports explicit HTTP/TCP readiness and optional independent
HTTP/TCP or process-only healthy monitoring. Unsupported checks fail before
observation. It does not restart, resume a lost observation, adopt another
generation, discover a container ID, or publish status. The caller must retain
generation history and reconcile a gap explicitly; native Kubernetes readiness cannot supply that
history. A generation already declared failed must not be resumed.

For a current completed restart, `Resolver.BindRestartSuccessor` verifies and
acknowledges the successor's exact process binding, then returns a `ResumeRequest`
with the accepted plan. Existing live bindings recover without runtime discovery;
fresh bindings start with no retained Chmura first readiness. The owner can pass
that request to `ResumeDurable`, including when the process exited before initial
discovery. See [successor binding](instance-restart.md#binding-the-completed-successor)
for the acknowledgement and ownership boundaries.

The [readiness reporter](readiness-reporting.md) serializes publication through
the [readiness writer](probe-execution.md#readiness-publication), keeping API I/O
outside probe callbacks. The owner drains the final local state before stopping
the reporter. The [restart executor](instance-restart.md) can then reconcile an
explicitly authorized replacement. Durable history, distributed supervisor
ownership, restart scheduling/reconciliation, agent wiring and API/CLI deployment
remain separate increments. Tests join real
typed clients to local HTTP API/watch and application servers; a live k3s
deployment is not yet verified.
