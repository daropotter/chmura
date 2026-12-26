package servercmd

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/daropotter/chmura/internal/api/agentv1"
	"github.com/daropotter/chmura/internal/identity"
	"github.com/daropotter/chmura/internal/server"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

type agentStream = grpc.BidiStreamingClient[agentv1.SessionRequest, agentv1.SessionResponse]

// reportFixture serves the agent channel over mTLS for one enrolled node and
// holds a started deploy whose generation is assigned to that node.
type reportFixture struct {
	store      *sqlite.Store
	project    state.Project
	accepted   state.DeployAcceptance
	assignment state.NodeAssignment
	open       func(t *testing.T) agentStream
}

func newReportFixture(t *testing.T) reportFixture {
	t.Helper()
	ctx := context.Background()
	statePath, token, declaration := prepareNodeJoin(t)
	caCert, caKey, _ := writeNodeCAFixture(t)
	issuer, err := identity.LoadNodeCertificateIssuer(caCert, caKey)
	if err != nil {
		t.Fatal(err)
	}
	store, err := sqlite.Open(ctx, statePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	public, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	spki, err := x509.MarshalPKIXPublicKey(public)
	if err != nil {
		t.Fatal(err)
	}
	tokenDigest, _ := identity.NodeJoinTokenDigest(token)
	enrollment, _, err := store.RedeemNodeJoinTokenWithCertificate(ctx, state.RedeemNodeJoinTokenRequest{
		TokenDigest: tokenDigest, PublicKeyDigest: sha256.Sum256(spki), IdempotencyKey: "join",
	}, func(node state.Node) ([]byte, error) { return issuer.Issue(node.ID, public) })
	if err != nil {
		t.Fatal(err)
	}

	space, _, err := store.CreateSpace(ctx, state.CreateSpaceRequest{Name: "production", ClusterID: declaration.ClusterID, IdempotencyKey: "space"})
	if err != nil {
		t.Fatal(err)
	}
	project, _, err := store.CreateProject(ctx, state.CreateProjectRequest{Name: "shop", SpaceID: space.ID, IdempotencyKey: "project"})
	if err != nil {
		t.Fatal(err)
	}
	accepted, _, err := store.AcceptDeploy(ctx, state.DeployRequest{SpaceID: space.ID, ProjectID: project.ID, IdempotencyKey: "deploy", Manifest: []byte("{}")})
	if err != nil {
		t.Fatal(err)
	}
	running, _, err := store.StartDeploy(ctx, state.DeployStart{SpaceID: space.ID, ProjectID: project.ID, OperationID: accepted.Operation.ID,
		OperationVersion: accepted.Operation.Version, RevisionID: accepted.Selection.RevisionID, RevisionVersion: accepted.Selection.Version, IdempotencyKey: "start"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.AdmitDeployGeneration(ctx, state.DeployGenerationRequest{SpaceID: space.ID, RevisionID: accepted.Selection.RevisionID,
		RevisionVersion: accepted.Selection.Version, OperationVersion: running.Version, Generation: state.GenerationRequest{Scope: project.ID,
			SlotID: "web/0", ID: "first", OperationID: running.ID, IdempotencyKey: "admit", Intent: []byte("intent")}}); err != nil {
		t.Fatal(err)
	}
	assignment, _, err := store.AssignGeneration(ctx, state.AssignGenerationRequest{NodeID: enrollment.Node.ID, Scope: project.ID, SlotID: "web/0", GenerationID: "first"})
	if err != nil {
		t.Fatal(err)
	}

	fixture := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(fixture.Close)
	roots := x509.NewCertPool()
	roots.AddCert(fixture.Certificate())
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	agents := grpc.NewServer(grpc.Creds(server.AgentTransportCredentials(fixture.TLS.Certificates[0], issuer.ClientCAs())))
	agentv1.RegisterAgentServiceServer(agents, server.NewAgentService(store))
	go agents.Serve(listener)
	t.Cleanup(agents.Stop)
	return reportFixture{store: store, project: project, accepted: accepted, assignment: assignment, open: func(t *testing.T) agentStream {
		t.Helper()
		connection, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
			RootCAs: roots, MinVersion: tls.VersionTLS13,
			Certificates: []tls.Certificate{{Certificate: [][]byte{enrollment.CertificateDER}, PrivateKey: key}},
		})))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { connection.Close() })
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		t.Cleanup(cancel)
		stream, err := agentv1.NewAgentServiceClient(connection).Session(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return stream
	}}
}

// report sends one report and returns whether the server recorded it.
func report(t *testing.T, stream agentStream, value *agentv1.AssignmentReport) bool {
	t.Helper()
	if err := stream.Send(&agentv1.SessionRequest{Message: &agentv1.SessionRequest_AssignmentReport{AssignmentReport: value}}); err != nil {
		t.Fatal(err)
	}
	for {
		response, err := stream.Recv()
		if err != nil {
			t.Fatalf("report was not answered: %v", err)
		}
		if result := response.GetAssignmentReportResult(); result != nil {
			if result.GetVersion() != value.GetVersion() {
				t.Fatalf("result names version %d, want %d", result.GetVersion(), value.GetVersion())
			}
			return result.GetRecorded()
		}
	}
}

func (f reportFixture) operation(t *testing.T) state.Operation {
	t.Helper()
	operation, err := f.store.Get(context.Background(), f.project.ID, f.accepted.Operation.ID)
	if err != nil {
		t.Fatal(err)
	}
	return operation
}

func (f reportFixture) observed(ready bool) *agentv1.AssignmentReport {
	return &agentv1.AssignmentReport{Version: f.assignment.Version, ProcessIdentity: []byte("process-a"),
		StartedAt: timestamppb.New(time.Date(2026, 12, 23, 12, 0, 0, 5000, time.UTC)), EverReady: ready}
}

func TestAgentReportOfReadinessCompletesTheDeploy(t *testing.T) {
	fixture := newReportFixture(t)
	stream := fixture.open(t)
	if !report(t, stream, fixture.observed(false)) {
		t.Fatal("process binding was not recorded")
	}
	if operation := fixture.operation(t); operation.Status != state.OperationRunning {
		t.Fatalf("deploy finished before readiness: %s", operation.Status)
	}
	if !report(t, stream, fixture.observed(true)) {
		t.Fatal("first readiness was not recorded")
	}
	done := fixture.operation(t)
	process, err := fixture.store.GetProcess(context.Background(), fixture.project.ID, "web/0", "first")
	if err != nil || done.Status != state.OperationSucceeded || !process.EverReady || string(process.Identity) != "process-a" {
		t.Fatalf("readiness did not complete the deploy: %s, %+v, %v", done.Status, process, err)
	}
	// The result can be lost with the connection, so a new session repeats the report.
	stream = fixture.open(t)
	if !report(t, stream, fixture.observed(true)) {
		t.Fatal("repeated report was not acknowledged")
	}
	other := fixture.observed(true)
	other.ProcessIdentity = []byte("process-b")
	if report(t, stream, other) {
		t.Fatal("a different process was accepted for a completed deploy")
	}
	if again := fixture.operation(t); again.Version != done.Version {
		t.Fatalf("repeated reports changed the operation from version %d to %d", done.Version, again.Version)
	}
}

func TestAgentReportOfStartupFailureFailsTheDeploy(t *testing.T) {
	fixture := newReportFixture(t)
	failed := fixture.observed(false)
	failed.StartupFailure = &agentv1.StartupFailure{Cause: agentv1.StartupFailureCause_STARTUP_FAILURE_CAUSE_RUNTIME_EXIT,
		OccurredAt: timestamppb.New(failed.GetStartedAt().AsTime().Add(time.Second)), Evidence: []byte("{}")}
	// The first report of a process may already carry its failure.
	if !report(t, fixture.open(t), failed) {
		t.Fatal("startup failure was not recorded")
	}
	operation := fixture.operation(t)
	if operation.Status != state.OperationFailed || !strings.Contains(string(operation.Result), string(state.ProcessExited)) {
		t.Fatalf("startup failure did not fail the deploy: %s %s", operation.Status, operation.Result)
	}
	stream := fixture.open(t)
	if !report(t, stream, failed) {
		t.Fatal("repeated failure was not acknowledged")
	}
	if report(t, stream, fixture.observed(true)) {
		t.Fatal("readiness was accepted after a startup failure")
	}
}

func TestAgentReportCannotReachOtherOrObsoleteWork(t *testing.T) {
	fixture := newReportFixture(t)
	stream := fixture.open(t)
	foreign := fixture.observed(true)
	foreign.Version++
	if report(t, stream, foreign) {
		t.Fatal("report for work that is not assigned to the node was accepted")
	}
	if operation := fixture.operation(t); operation.Status != state.OperationRunning {
		t.Fatalf("a rejected report changed the deploy: %s", operation.Status)
	}
	if _, _, err := fixture.store.AcceptDeploy(context.Background(), state.DeployRequest{SpaceID: fixture.project.SpaceID, ProjectID: fixture.project.ID,
		IdempotencyKey: "next", ExpectedVersion: fixture.accepted.Selection.Version, ExpectedRevisionID: fixture.accepted.Selection.RevisionID, Manifest: []byte(`{"next":true}`)}); err != nil {
		t.Fatal(err)
	}
	superseded := fixture.operation(t)
	if report(t, stream, fixture.observed(true)) {
		t.Fatal("report for a superseded deploy was accepted")
	}
	if operation := fixture.operation(t); operation.Status != state.OperationCanceled || operation.Version != superseded.Version {
		t.Fatalf("a rejected report changed the superseded deploy: %s at version %d", operation.Status, operation.Version)
	}
}

func TestAgentRetiresAReplacedVersionOnce(t *testing.T) {
	ctx := context.Background()
	fixture := newReportFixture(t)
	stream := fixture.open(t)
	if !report(t, stream, fixture.observed(true)) {
		t.Fatal("first version was not recorded")
	}
	op, _, err := fixture.store.Accept(ctx, state.Submission{Scope: fixture.project.ID, IdempotencyKey: "next", Kind: "restart", Intent: []byte("{}")})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := fixture.store.Update(ctx, state.OperationUpdate{Scope: fixture.project.ID, OperationID: op.ID, IdempotencyKey: "start",
		ExpectedVersion: op.Version, Status: state.OperationRunning}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := fixture.store.AdmitGeneration(ctx, state.GenerationRequest{Scope: fixture.project.ID, SlotID: "web/0", ID: "second",
		OperationID: op.ID, IdempotencyKey: "second", ExpectedVersion: 1, Intent: []byte("intent")}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := fixture.store.RecordProcess(ctx, state.ProcessObservation{Scope: fixture.project.ID, SlotID: "web/0", GenerationID: "second",
		IdempotencyKey: "ready", Identity: []byte("process-b"), StartedAt: time.Now().UTC(), EverReady: true}); err != nil {
		t.Fatal(err)
	}
	next := func(done func(*agentv1.DesiredState) bool) *agentv1.DesiredState {
		t.Helper()
		for {
			response, err := stream.Recv()
			if err != nil {
				t.Fatalf("expected desired state was not delivered: %v", err)
			}
			if desired := response.GetDesiredState(); desired != nil && done(desired) {
				return desired
			}
		}
	}
	retired := next(func(desired *agentv1.DesiredState) bool { return len(desired.GetRetirements()) > 0 }).GetRetirements()
	if len(retired) != 1 || retired[0].GetVersion() != fixture.assignment.Version || string(retired[0].GetRecordedProcess().GetIdentity()) != "process-a" ||
		len(retired[0].GetIntent()) == 0 {
		t.Fatalf("retirement does not identify the replaced process: %+v", retired)
	}
	if err := stream.Send(&agentv1.SessionRequest{Message: &agentv1.SessionRequest_RetirementReport{
		RetirementReport: &agentv1.RetirementReport{Version: retired[0].GetVersion()}}}); err != nil {
		t.Fatal(err)
	}
	next(func(desired *agentv1.DesiredState) bool { return len(desired.GetRetirements()) == 0 })
	stream = fixture.open(t)
	if first := next(func(*agentv1.DesiredState) bool { return true }); len(first.GetRetirements()) != 0 {
		t.Fatalf("a stopped process is still being retired: %+v", first.GetRetirements())
	}
}

func TestServerGivesUpKeptLogsWithTheNextDeploy(t *testing.T) {
	ctx := context.Background()
	fixture := newReportFixture(t)
	failed := fixture.observed(false)
	failed.StartupFailure = &agentv1.StartupFailure{Cause: agentv1.StartupFailureCause_STARTUP_FAILURE_CAUSE_TIMEOUT,
		OccurredAt: timestamppb.New(failed.GetStartedAt().AsTime().Add(time.Second)), Evidence: []byte("{}")}
	stream := fixture.open(t)
	if !report(t, stream, failed) {
		t.Fatal("startup timeout was not recorded")
	}
	// await returns once the desired state holds exactly this retirement.
	await := func(moment string, stream agentStream, retiring, keepLogs bool) {
		t.Helper()
		for {
			response, err := stream.Recv()
			if err != nil {
				t.Fatalf("%s: %v", moment, err)
			}
			desired := response.GetDesiredState()
			if desired == nil || (len(desired.GetRetirements()) > 0) != retiring {
				continue
			}
			if !retiring || desired.GetRetirements()[0].GetKeepLogs() == keepLogs {
				return
			}
		}
	}
	send := func(stream agentStream, logsKept bool) {
		t.Helper()
		if err := stream.Send(&agentv1.SessionRequest{Message: &agentv1.SessionRequest_RetirementReport{
			RetirementReport: &agentv1.RetirementReport{Version: fixture.assignment.Version, LogsKept: logsKept}}}); err != nil {
			t.Fatal(err)
		}
	}
	await("timed out", stream, true, true)

	// The same session learns that the instance is no longer needed, even though
	// it did not report anything yet.
	op, _, err := fixture.store.Accept(ctx, state.Submission{Scope: fixture.project.ID, IdempotencyKey: "next", Kind: "restart", Intent: []byte("{}")})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := fixture.store.Update(ctx, state.OperationUpdate{Scope: fixture.project.ID, OperationID: op.ID, IdempotencyKey: "start",
		ExpectedVersion: op.Version, Status: state.OperationRunning}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := fixture.store.AdmitGeneration(ctx, state.GenerationRequest{Scope: fixture.project.ID, SlotID: "web/0", ID: "second",
		OperationID: op.ID, IdempotencyKey: "second", ExpectedVersion: 1, Intent: []byte("intent")}); err != nil {
		t.Fatal(err)
	}
	await("given up", stream, true, false)
	send(stream, true)
	await("report of kept logs came too late", fixture.open(t), true, false)
	stream = fixture.open(t)
	await("new session", stream, true, false)
	send(stream, false)
	await("removed", stream, false, false)
}

// The node was out of contact when the deploy ran out of time. Its report comes
// too late to change that, but it tells where the logs are.
func TestLateReportOfAnUnreadyDeployKeepsItsLogsReadable(t *testing.T) {
	fixture := newReportFixture(t)
	ctx := context.Background()
	if _, _, err := fixture.store.FailUnreadyDeploy(ctx, state.UnreadyDeploy{SpaceID: fixture.project.SpaceID, Selection: fixture.accepted.Selection,
		OperationVersion: fixture.operation(t).Version, IdempotencyKey: "timeout"}); err != nil {
		t.Fatal(err)
	}
	if report(t, fixture.open(t), fixture.observed(true)) {
		t.Fatal("late readiness was recorded")
	}
	process, err := fixture.store.GetProjectLogProcess(ctx, fixture.project.SpaceID, fixture.project.ID, "")
	if err != nil || process.GenerationID != "first" || process.EverReady {
		t.Fatalf("process with the logs: %+v, %v", process, err)
	}
	if operation := fixture.operation(t); operation.Status != state.OperationFailed {
		t.Fatalf("the late report changed the deploy to %s", operation.Status)
	}
	retired, err := fixture.store.ListNodeRetirements(ctx, fixture.assignment.NodeID)
	if err != nil || len(retired) != 1 || !retired[0].KeepLogs {
		t.Fatalf("the version does not stop: %+v, %v", retired, err)
	}
}
