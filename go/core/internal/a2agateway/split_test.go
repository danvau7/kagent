package a2agateway

import (
	"context"
	"fmt"
	"iter"
	"net"
	"sync/atomic"
	"testing"
	"time"

	a2a "github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2aclient"
	a2apb "github.com/a2aproject/a2a-go/v2/a2apb/v1"
	"github.com/a2aproject/a2a-go/v2/a2apb/v1/pbconv"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	apia2a "github.com/kagent-dev/kagent/go/api/a2a"
	apiv1 "github.com/kagent-dev/kagent/go/api/gen/kagent/api/v1"
	runtimev1 "github.com/kagent-dev/kagent/go/api/gen/kagent/runtime/v1"
	"github.com/kagent-dev/kagent/go/core/internal/database"
	"github.com/kagent-dev/kagent/go/core/internal/dbtest"
	"github.com/kagent-dev/kagent/go/core/internal/grpcserver"
	"github.com/kagent-dev/kagent/go/core/internal/jwttest"
	"github.com/kagent-dev/kagent/go/core/internal/runtimeauth"
	sessionsvc "github.com/kagent-dev/kagent/go/core/internal/service/session"
	systemsvc "github.com/kagent-dev/kagent/go/core/internal/service/system"
	"github.com/kagent-dev/kagent/go/core/internal/service/taskstore"
	"github.com/kagent-dev/kagent/go/core/internal/substrate"
	"github.com/kagent-dev/kagent/go/core/pkg/auth"
)

func TestSeparateGatewayPersistence(t *testing.T) {
	conn := dbtest.StartT(context.WithoutCancel(t.Context()), t)
	dbtest.MigrateT(t, conn, false)
	for _, protocol := range []a2a.TransportProtocol{a2a.TransportProtocolJSONRPC, a2a.TransportProtocolGRPC} {
		t.Run("Given separate gateway and TaskStore listeners, when a caller sends over "+string(protocol)+", assert that results persist and retries reuse the task", func(t *testing.T) {
			controlStore := splitStore(t, conn)
			gatewayStore := splitStore(t, conn)
			session := splitSession(t, controlStore)
			issuer := jwttest.New(t)
			verifier, err := substrate.NewActorJWTVerifier(t.Context(), issuer.URL, issuer.CAFile, substrate.RuntimeJWTAudience)
			require.NoError(t, err)
			actorToken := "Bearer " + issuer.Token(t, issuer.Claims("team-a", substrate.ActorName(session.Id), "actor-uid"))
			controlAuth := runtimeauth.NewProvider(httpTestAuthenticator{}, verifier, controlStore, issuer.URL)
			controlAddress := startSplitServer(t, grpcserver.Config{
				SystemService: systemsvc.NewService(nil, nil, nil, nil), Authenticator: controlAuth,
				TaskStoreService: taskstore.NewService(controlStore, nil, nil, false),
			})
			controlConnection := splitConnection(t, controlAddress)
			native := &splitRuntime{store: runtimev1.NewTaskStoreServiceClient(controlConnection), token: actorToken}
			policy := &splitAuthorizer{}
			authorizer := runtimeauth.NewAuthorizer(policy, gatewayStore)
			sessions := sessionsvc.NewService(gatewayStore, authorizer, nil)
			interactions := sessionsvc.NewInteractionService(gatewayStore, nil, sessions, nil, false, false)
			gateway := New(interactions, &gatewayTestDialer{client: gatewayTestClient(t, native)}, "")
			gatewayAuth := runtimeauth.NewProvider(httpTestAuthenticator{}, verifier, gatewayStore, issuer.URL)
			gatewayAddress := startSplitServer(t, grpcserver.Config{
				GatewayOnly: true, Authenticator: gatewayAuth, ShareStore: gatewayStore, A2AHandler: gateway,
				HTTPHandler: NewHTTPHandler(gateway, gatewayAuth, gatewayStore),
			})
			require.NotEqual(t, controlAddress, gatewayAddress)
			transport := newGatewayTestTransport(t, gatewayAddress, protocol)
			params := a2aclient.ServiceParams{a2a.SvcParamVersion: {string(a2a.Version)}, "authorization": {"Bearer valid"}}
			request := gatewayTestRequest()
			request.Message.ContextID = session.Id

			for _, token := range []string{"", "Bearer invalid"} {
				rejected := a2aclient.ServiceParams{a2a.SvcParamVersion: {string(a2a.Version)}, "authorization": {token}}
				_, err := transport.SendMessage(t.Context(), rejected, request)
				require.ErrorIs(t, err, a2a.ErrUnauthenticated)
			}
			require.Zero(t, native.executions.Load())
			policy.denySend.Store(true)
			_, err = transport.SendMessage(t.Context(), params, request)
			require.ErrorIs(t, err, a2a.ErrUnauthorized)
			require.Zero(t, native.executions.Load())
			policy.denySend.Store(false)

			first, err := transport.SendMessage(t.Context(), params, request)
			require.NoError(t, err)
			task, ok := first.(*a2a.Task)
			require.True(t, ok)
			require.Equal(t, a2a.TaskStateCompleted, task.Status.State)
			second, err := transport.SendMessage(t.Context(), params, request)
			require.NoError(t, err)
			require.Equal(t, task.ID, second.(*a2a.Task).ID)
			require.EqualValues(t, 1, native.executions.Load(), "a retried message must not run again")
			saved, err := controlStore.GetSessionTask(t.Context(), session.Id, string(task.ID), nil)
			require.NoError(t, err)
			require.Equal(t, a2a.TaskStateCompleted, saved.Status.State)

			actorParams := a2aclient.ServiceParams{a2a.SvcParamVersion: {string(a2a.Version)}, "authorization": {actorToken}}
			observed, err := transport.GetTask(t.Context(), actorParams, &a2a.GetTaskRequest{Tenant: gatewayTestAgent, ID: task.ID})
			require.NoError(t, err)
			require.Equal(t, task.ID, observed.ID)
			canceled, err := transport.CancelTask(t.Context(), params, &a2a.CancelTaskRequest{Tenant: gatewayTestAgent, ID: task.ID})
			require.NoError(t, err)
			require.Equal(t, task.ID, canceled.ID)
			listed, err := transport.ListTasks(t.Context(), params, &a2a.ListTasksRequest{Tenant: gatewayTestAgent, ContextID: session.Id})
			require.NoError(t, err)
			require.Len(t, listed.Tasks, 1)

			streamRequest := gatewayTestRequest()
			streamRequest.Message.ContextID = session.Id
			events := 0
			for event, err := range transport.SendStreamingMessage(t.Context(), params, streamRequest) {
				require.NoError(t, err)
				require.NotNil(t, event)
				events++
			}
			require.Positive(t, events)
			require.EqualValues(t, 2, native.executions.Load())

			gatewayConnection := splitConnection(t, gatewayAddress)
			userContext := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("authorization", "Bearer valid"))
			_, err = apiv1.NewAgentServiceClient(gatewayConnection).GetAgent(userContext, &apiv1.GetAgentRequest{})
			require.Equal(t, codes.Unimplemented, status.Code(err))
			_, err = runtimev1.NewTaskStoreServiceClient(gatewayConnection).GetTask(userContext, &runtimev1.TaskStoreServiceGetTaskRequest{})
			require.Equal(t, codes.Unimplemented, status.Code(err))
			_, err = native.store.GetTask(userContext, &runtimev1.TaskStoreServiceGetTaskRequest{SessionId: session.Id, TaskId: string(task.ID)})
			require.Equal(t, codes.PermissionDenied, status.Code(err), "a user credential cannot replace runtime identity at TaskStore")
		})
	}
}

// The runtime is deterministic; its persistence calls cross the actual
// control-plane gRPC listener and use a verified actor JWT.
type splitRuntime struct {
	a2aclient.Transport
	store      runtimev1.TaskStoreServiceClient
	token      string
	executions atomic.Int32
}

func (r *splitRuntime) SendMessage(ctx context.Context, params a2aclient.ServiceParams, request *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	r.executions.Add(1)
	dispatch := params[apia2a.DispatchHeader]
	if len(dispatch) != 1 {
		return nil, fmt.Errorf("runtime received no dispatch fence")
	}
	ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", r.token))
	task := a2a.NewSubmittedTask(request.Message, request.Message)
	task.Status.State = a2a.TaskStateWorking
	wire, err := pbconv.ToProtoTask(task)
	if err != nil {
		return nil, err
	}
	created, err := r.store.CreateTask(ctx, &runtimev1.TaskStoreServiceCreateTaskRequest{SessionId: request.Message.ContextID, Task: wire, DispatchId: &dispatch[0]})
	if err != nil {
		return nil, err
	}
	task.Status.State = a2a.TaskStateCompleted
	task.Status.Message = a2a.NewMessage(a2a.MessageRoleAgent, a2a.NewTextPart("done"))
	wire, err = pbconv.ToProtoTask(task)
	if err != nil {
		return nil, err
	}
	updated, err := r.store.UpdateTask(ctx, &runtimev1.TaskStoreServiceUpdateTaskRequest{SessionId: request.Message.ContextID, Task: wire, ExpectedVersion: created.Version})
	if err != nil {
		return nil, err
	}
	_, err = r.store.SettleTask(ctx, &runtimev1.TaskStoreServiceSettleTaskRequest{SessionId: request.Message.ContextID, TaskId: string(task.ID), Version: updated.Version})
	return task, err
}

func (r *splitRuntime) SendStreamingMessage(ctx context.Context, params a2aclient.ServiceParams, request *a2a.SendMessageRequest) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		result, err := r.SendMessage(ctx, params, request)
		if err != nil {
			yield(nil, err)
			return
		}
		yield(result.(*a2a.Task), nil)
	}
}
func (*splitRuntime) Destroy() error { return nil }

type splitAuthorizer struct {
	auth.NoopAuthorizer
	denySend atomic.Bool
}

func (a *splitAuthorizer) Check(_ context.Context, _ auth.Principal, verb auth.Verb, resource auth.Resource) error {
	if a.denySend.Load() && resource.Type == "Session" && verb == auth.VerbCreate {
		return fmt.Errorf("send denied")
	}
	return nil
}

func splitStore(t *testing.T, conn string) *database.Client {
	t.Helper()
	pool, err := pgxpool.NewWithConfig(t.Context(), dbtest.PoolConfig(conn))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return database.NewClient(pool, "public")
}

func splitSession(t *testing.T, store *database.Client) *apiv1.Session {
	t.Helper()
	revision := database.RuntimeRevision{Revision: "split-revision", Namespace: "team-a", AgentName: "assistant", AgentUID: "template-uid", SourceSnapshot: []byte("{}"), AgentCard: &a2apb.AgentCard{Name: "assistant"}, ActorTemplateAtespace: "team-a", ActorTemplateName: "assistant-revision", ActorTemplateUID: "template-uid"}
	require.NoError(t, store.UpsertAgentDefinition(t.Context(), database.AgentDefinition{Namespace: "team-a", AgentName: "assistant", AgentUID: "template-uid", DesiredRevision: revision.Revision}))
	_, err := store.RecordRuntimeRevision(t.Context(), revision, database.RecordRevisionOptions{Ready: true})
	require.NoError(t, err)
	session, _, err := store.CreateSession(t.Context(), &apiv1.Session{Id: uuid.NewString(), Creator: "alice", Agent: &apiv1.AgentProvenance{Ref: &apiv1.ResourceReference{Namespace: "team-a", Name: "assistant"}}}, uuid.NewString())
	require.NoError(t, err)
	operation, err := store.BeginSessionOperation(t.Context(), session.Id, apiv1.RuntimeOperation_RUNTIME_OPERATION_CREATE, false)
	require.NoError(t, err)
	executor := uuid.New()
	claimed, err := store.ClaimSessionOperation(t.Context(), session.Id, operation.ID, executor)
	require.NoError(t, err)
	require.True(t, claimed)
	session, err = store.FinishSessionOperation(t.Context(), session.Id, operation.ID, executor, substrate.ActorHost("team-a", substrate.ActorName(session.Id), ""), "actor-uid", "")
	require.NoError(t, err)
	return session
}

func startSplitServer(t *testing.T, config grpcserver.Config) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	config.Listener = listener
	server, err := grpcserver.New(config)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan error, 1)
	go func() { done <- server.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Error("split test server did not stop")
		}
	})
	return listener.Addr().String()
}

func splitConnection(t *testing.T, address string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return conn
}
